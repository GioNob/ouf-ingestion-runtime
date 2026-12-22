package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import static it.comune.trieste.ouf.ingestion.CodelistRecovery.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.stereotype.Component;

@Component
final class CodelistRecoveryRepository {
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final int limit;
  CodelistRecoveryRepository(JdbcTemplate db,TransactionTemplate tx,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.codelist-capacity:10000}") int limit){
    this.db=db;
    this.tx=tx;
    this.limit=limit;
  }
  record Claim(String tenant,String source,String key,long fence,JsonNode request,JsonNode checkpoint,
               JsonNode prepared,CodelistRecovery window,Target target){
    boolean probing(){return window.state()==State.PROBING;}
    long attempts(){return window.attempts();}
    @Override public String toString(){return "Codelist claim "+fence;}
  }
  static boolean admits(long retained,long incoming,long limit){
    return incoming>0 && retained>=0 && retained<=limit-incoming;
  }
  boolean enqueue(String kind,String key,String dependency,JsonNode request){
    String tenant=str(request,"tenant"),source=str(request,"sourceId");
    return Boolean.TRUE.equals(tx.execute(status->{
      db.queryForList("select pg_advisory_xact_lock(hashtextextended(?,0))",h(arr().add(tenant).add(source).add(kind)));
      var existing=db.query("""
          select request from ouf_ingestion.codelist_work where tenant=? and source_id=? and work_key=?
          """,(r,n)->parse(r.getBytes(1)),tenant,source,key);
      if(!existing.isEmpty()){
        var previous=existing.getFirst();
        if("RECOVERY".equals(kind)){
          var prior=without(previous,"eventId");
          var repeated=without(request,"eventId");
          for(String k:List.of("operationId","createdAt")){
            prior.remove(k);
            repeated.remove(k);
          }
          require(prior.equals(repeated));
        }else require(previous.equals(request));
        return true;
      }
      long count=db.queryForObject("""
          select count(*) from ouf_ingestion.codelist_work where tenant=? and source_id=? and kind=? and finished_at is null
          """,Long.class,tenant,source,kind);
      if(!admits(count,1,limit))return false;
      db.update("""
          insert into ouf_ingestion.codelist_work(tenant,source_id,work_key,kind,operation_id,dependency,request)
          values(?,?,?,?,?,?,?)
          """,tenant,source,key,kind,UUID.fromString(str(request,"operationId")),dependency,canonical(request));
      return true;
    }));
  }
  private static JsonNode optional(byte[] bytes){return bytes==null?null:parse(bytes);}
  Optional<JsonNode> result(JsonNode request){
    return db.query("""
        select result from ouf_ingestion.codelist_work where tenant=? and source_id=? and work_key=?
          and kind='RECOVERY' and operation_id=? and finished_at is not null and result is not null
        """,(r,n)->parse(r.getBytes(1)),str(request,"tenant"),str(request,"sourceId"),
        CodelistRecoveryWorker.key(request),UUID.fromString(str(request,"operationId"))).stream().findFirst();
  }
  private static Instant instant(Timestamp value){return value==null?null:value.toInstant();}
  private Instant now(){return db.queryForObject("select clock_timestamp()",Timestamp.class).toInstant();}

  Optional<Claim> claim(String kind){
    return tx.execute(status->{
      var candidates=db.query("""
          select tenant,source_id,work_key,fence,request,checkpoint,prepared,state,attempts,started_at,due,
            failed_dependency,failed_operation,probe_pin
          from ouf_ingestion.codelist_work
          where kind=? and finished_at is null and (lease_until is null or lease_until<=clock_timestamp())
            and (due<=clock_timestamp() or (state in ('WAITING','RUNNING')
              and started_at<=clock_timestamp()-interval '24 hours'))
          order by due,tenant,source_id,work_key limit 1 for update skip locked
          """,(r,n)->{
            var window=new CodelistRecovery(State.valueOf(r.getString(8)),r.getLong(9),
                instant(r.getTimestamp(10)),instant(r.getTimestamp(11)));
            Target target=null;
            if(r.getString(13)!=null){
              var operation=Operation.valueOf(r.getString(13));
              require(operation.dependency.name().equals(r.getString(12)));
              target=new Target(operation,parse(r.getBytes(14)));
            }
            return new Claim(r.getString(1),r.getString(2),r.getString(3),r.getLong(4),parse(r.getBytes(5)),
                optional(r.getBytes(6)),optional(r.getBytes(7)),window,target);
          },kind);
      if(candidates.isEmpty())return Optional.empty();
      var c=candidates.getFirst();
      var next=c.window.reserve(now());
      if(next==c.window)return Optional.empty();
      boolean attempt=next.state()==State.RUNNING,probe=next.state()==State.PROBING;
      // Keep the last proven cause until the worker actually starts its next route.
      var target=c.target;
      if(target==null)target=Target.of("FIRST_LOT".equals(kind)?Operation.MANDATE:
          c.prepared==null?Operation.STATUS:Operation.RECONCILE);
      int changed=db.update("""
          update ouf_ingestion.codelist_work set state=?,fence=fence+1,
            lease_until=case when ? then clock_timestamp()+interval '90 seconds' end,
            started_at=?,due=?,attempts=?,cumulative=cumulative+?,probes=probes+?,
            incident_open=incident_open or ?,failed_dependency=?,failed_operation=?,probe_pin=?
          where tenant=? and source_id=? and work_key=? and fence=?
          """,next.state().name(),attempt||probe,Timestamp.from(next.started()),Timestamp.from(next.due()),
          next.attempts(),attempt?1:0,probe?1:0,!attempt,target.operation().dependency.name(),
          target.operation().name(),canonical(target.pin()),c.tenant,c.source,c.key,c.fence);
      if(changed!=1)throw new IllegalStateException("ING_CODELIST_FENCE_LOST");
      if(!attempt && !probe)return Optional.empty();
      return Optional.of(new Claim(c.tenant,c.source,c.key,c.fence+1,c.request,c.checkpoint,c.prepared,next,target));
    });
  }
  private static final String LIVE="""
       where tenant=? and source_id=? and work_key=? and fence=? and lease_until>clock_timestamp() and state=?
      """;
  private void update(Claim c,String sql,Object... values){
    var args=new ArrayList<>(Arrays.asList(values));
    Collections.addAll(args,c.tenant,c.source,c.key,c.fence,c.window.state().name());
    if(db.update("update ouf_ingestion.codelist_work set "+sql+" "+LIVE,args.toArray())!=1)
      throw new IllegalStateException("ING_CODELIST_FENCE_LOST");
  }
  // Persist the exact in-flight route before I/O, including the last allowed attempt.
  void route(Claim c,Target target){
    require(!c.probing());
    if(db.update("update ouf_ingestion.codelist_work set failed_dependency=?,failed_operation=?,probe_pin=? "
        +LIVE+" and started_at+interval '24 hours'>clock_timestamp()",
        target.operation().dependency.name(),target.operation().name(),canonical(target.pin()),
        c.tenant,c.source,c.key,c.fence,State.RUNNING.name())!=1)throw new LotRuntime.Transient(null);
  }
  void prepare(Claim c,JsonNode completion){
    require(!c.probing());
    update(c,"prepared=?",canonical(completion));
  }
  void finish(Claim c,JsonNode result){
    update(c,"state='DONE',finished_at=clock_timestamp(),lease_until=null,result=?,reason=null,incident_open=false",
        canonical(result));
  }
  private void archive(Claim c,String outcome){
    int saved=db.update("""
        insert into ouf_ingestion.codelist_history(tenant,source_id,work_key,session_no,started_at,attempts,
          cumulative,probes,outcome,failed_dependency,failed_operation,probe_pin,reason)
        select tenant,source_id,work_key,session_no,started_at,attempts,cumulative,probes,?,
          failed_dependency,failed_operation,probe_pin,reason from ouf_ingestion.codelist_work
        """+LIVE,outcome,c.tenant,c.source,c.key,c.fence,c.window.state().name());
    if(saved!=1)throw new IllegalStateException("ING_CODELIST_FENCE_LOST");
  }
  void page(Claim c,JsonNode page,JsonNode checkpoint,boolean last){
    require(!c.probing());
    tx.executeWithoutResult(status->{
      if(c.attempts()>1)archive(c,"PAGE");
      update(c,"""
          checkpoint=?,lease_until=null,due=clock_timestamp(),reason=null,incident_open=false,
          session_no=session_no+case when attempts>1 then 1 else 0 end,
          attempts=0,started_at=null,retry_after=null,failed_dependency=null,failed_operation=null,probe_pin=null,
          state=?,finished_at=case when ? then clock_timestamp() end
          """,canonical(checkpoint),last?"DONE":"READY",last);
      db.update("""
          insert into ouf_ingestion.codelist_first_page(tenant,source_id,work_key,ordinal,evidence_ref,expires_at,digest,content)
          values(?,?,?,?,?,?::timestamptz,?,?)
          """,c.tenant,c.source,c.key,checkpoint.required("pages").longValue(),str(c.request,"evidenceRef"),
          str(c.request,"expiresAt"),h(page),canonical(page));
    });
  }
  void pause(Claim c,RuntimeException failure){
    var reason=LotFailure.of(failure);
    var at=now();
    var after=at.plusSeconds(RetryPolicy.afterProgress(reason.after()));
    var next=c.window.failed(at,after);
    update(c,"""
        lease_until=null,reason=case when state='PROBING' then reason else ? end,
        incident_open=incident_open or ?,state=?,retry_after=?,due=?
        """,reason.reason().name(),next.state()==State.EXHAUSTED,next.state().name(),
        Timestamp.from(after),Timestamp.from(next.due()));
  }
  void resume(Claim c,Target evidence){
    tx.executeWithoutResult(status->{
      var fresh=c.window.renewed(now(),c.target,evidence);
      archive(c,"PROBE_OK");
      update(c,"""
          session_no=session_no+1,attempts=?,started_at=null,state=?,lease_until=null,
          due=greatest(?,retry_after)
          """,fresh.attempts(),fresh.state().name(),Timestamp.from(fresh.due()));
    });
  }
}
