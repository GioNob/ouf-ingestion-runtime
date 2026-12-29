package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
               JsonNode prepared,boolean spent,long attempts){
    @Override public String toString(){return "Codelist claim "+fence;}
  }
  static boolean admits(long retained,long incoming,long limit){
    return incoming>0 && retained>=0 && retained<=limit-incoming;
  }
  // V36 keyed a single field by H([lotRef,generation]). Keep the physical
  // key, UUID, history and page FKs. Compare the full intent before aliasing it.
  private record Stored(String key,JsonNode request){}
  private Stored locate(String key,JsonNode request){
    if(request.has("lotRef") && request.has("generation") && request.has("proposal")){
      String previous=CodelistExchange.legacyKey(request);
      var saved=db.query("""
          select request from ouf_ingestion.codelist_work
          where tenant=? and source_id=? and work_key=? and kind='FIRST_LOT'
          """,(r,n)->parse(r.getBytes(1)),str(request,"tenant"),str(request,"sourceId"),previous);
      if(!saved.isEmpty()){
        var original=saved.getFirst();
        var normalized=CodelistExchange.upgrade(original);
        if(key.equals(str(normalized,"operationId"))){
          if(!normalized.equals(request))throw new CodelistExchange.Refusal(409);
          return new Stored(previous,original);
        }
      }
    }
    return new Stored(key,request);
  }
  boolean enqueue(String kind,String key,String dependency,JsonNode request){
    String tenant=str(request,"tenant"),source=str(request,"sourceId");
    return Boolean.TRUE.equals(tx.execute(status->{
      db.queryForList("select pg_advisory_xact_lock(hashtextextended(?,0))",h(arr().add(tenant).add(source).add(kind)));
      if("FIRST_LOT".equals(kind) && !locate(key,request).key.equals(key))return true;
      var existing=db.query("""
          select request from ouf_ingestion.codelist_work where tenant=? and source_id=? and work_key=?
          """,(r,n)->parse(r.getBytes(1)),tenant,source,key);
      if(!existing.isEmpty()){
        if(!existing.getFirst().equals(request))throw new CodelistExchange.Refusal(409);
        return true;
      }
      long count=db.queryForObject("""
          select count(*) from ouf_ingestion.codelist_work where tenant=? and source_id=? and kind=? and finished_at is null
          """,Long.class,tenant,source,kind);
      if(!admits(count,1,limit))return false;
      var id="FIRST_LOT".equals(kind)?UUID.nameUUIDFromBytes(canonical(request.required("operationId")))
          :UUID.fromString(str(request,"operationId"));
      if(Boolean.TRUE.equals(db.queryForObject("""
          select exists(select 1 from ouf_ingestion.codelist_work where tenant=? and source_id=? and operation_id=?)
          """,Boolean.class,tenant,source,id)))throw new CodelistExchange.Refusal(409);
      db.update("""
          insert into ouf_ingestion.codelist_work(tenant,source_id,work_key,kind,operation_id,dependency,request,mandate_expires_at)
          values(?,?,?,?,?,?,?,?::timestamptz)
          """,tenant,source,key,kind,id,dependency,canonical(request),"FIRST_LOT".equals(kind)?request.path("expiresAt").textValue():null);
      return true;
    }));
  }
  private static JsonNode optional(byte[] bytes){return bytes==null?null:parse(bytes);}
  Optional<JsonNode> result(JsonNode request){
    String key=request.has("target")?CodelistRecoveryWorker.key(request):str(request,"operationId");
    var stored=locate(key,request);
    return db.query("""
        select result,reason from ouf_ingestion.codelist_work where tenant=? and source_id=? and work_key=?
          and request=? and finished_at is not null and result is not null
        """,(r,n)->{
          var result=parse(r.getBytes(1));
          if(result.has("refused")){
            int status=result.path("refused").intValue();
            String reason=r.getString(2);
            if("MANDATE_REVOKED".equals(reason) || "MANDATE_EXPIRED".equals(reason))
              throw new CodelistExchange.Refusal(status,"ING_CODELIST_"+reason);
            throw new CodelistExchange.Refusal(status);
          }
          return result;
        },str(request,"tenant"),str(request,"sourceId"),stored.key,canonical(stored.request))
        .stream().findFirst();
  }
  // Reserve the repeatable release check before I/O. If the process disappears,
  // the normal worker resumes from the completed checkpoint after lease expiry.
  Optional<Claim> release(JsonNode mandate,JsonNode expected){
    var stored=locate(str(mandate,"operationId"),mandate);
    return db.query("""
        update ouf_ingestion.codelist_work set finished_at=null,probe_operation='MANDATE',
          fence=fence+1,lease_until=clock_timestamp()+interval '90 seconds',
          started_at=clock_timestamp(),attempts=1,cumulative=cumulative+1
        where tenant=? and source_id=? and work_key=? and kind='FIRST_LOT'
          and request=? and finished_at is not null and result=? and checkpoint is not null
        returning tenant,source_id,work_key,fence,request,checkpoint,prepared,spent,attempts
        """,(r,n)->new Claim(r.getString(1),r.getString(2),r.getString(3),r.getLong(4),parse(r.getBytes(5)),
            optional(r.getBytes(6)),optional(r.getBytes(7)),r.getBoolean(8),r.getLong(9)),
        str(mandate,"tenant"),str(mandate,"sourceId"),stored.key,canonical(stored.request),canonical(expected)).stream().findFirst();
  }
  void released(Claim claim){
    update(claim,"finished_at=clock_timestamp(),lease_until=null,reason=null,incident_open=false,started_at=null,attempts=0");
  }
  boolean capacity(String tenant,String source,String kind){
    return db.queryForObject("""
        select count(*)<? from ouf_ingestion.codelist_work
        where tenant=? and source_id=? and kind=? and finished_at is null
        """,Boolean.class,limit,tenant,source,kind);
  }
  long epoch(){return db.queryForObject("select nextval('ouf_ingestion.codelist_ready_epoch')",Long.class);}
  void reading(Claim claim,String operation){
    update(claim,"""
        lease_until=clock_timestamp()+interval '90 seconds',
        probe_operation=?,mandate_expires_at=coalesce(mandate_expires_at,?::timestamptz),
        mandate_due=case when ?='SNAPSHOT' then clock_timestamp()+interval '900 seconds' end
        """,operation,str(claim.request,"expiresAt"),operation);
  }

  // Local time never advances a remote deadline, consumes an attempt or acquires a remote lease.
  void checkDeadlines(){
    db.update("""
        with pending as (
          select tenant,source_id,work_key,coalesce(mandate_expires_at<=statement_timestamp(),false) as expired
          from ouf_ingestion.codelist_work
          where kind='FIRST_LOT' and finished_at is null
            and (lease_until is null or lease_until<=statement_timestamp())
            and (mandate_expires_at<=statement_timestamp()
                 or (not spent and started_at<=statement_timestamp()-interval '24 hours'))
          order by least(mandate_expires_at,started_at+interval '24 hours'),tenant,source_id,work_key
          limit 100 for update skip locked
        )
        update ouf_ingestion.codelist_work w set
          incident_open=not p.expired,spent=w.spent or not p.expired,
          finished_at=case when p.expired then statement_timestamp() end,
          reason=case when p.expired then 'MANDATE_EXPIRED' else w.reason end,
          result=case when p.expired then convert_to('{"refused":410}','UTF8') else w.result end,
          lease_until=null
        from pending p where (w.tenant,w.source_id,w.work_key)=(p.tenant,p.source_id,p.work_key)
        """);
  }

  // During a long SOURCE delay only Onboarding is eligible. Share the work fence
  // but leave the source's due time, budget, checkpoint and incident untouched.
  Optional<Claim> claimMandate(){
    return decode(db.query("""
        with candidate as (
          select tenant,source_id,work_key from ouf_ingestion.codelist_work
          where kind='FIRST_LOT' and finished_at is null and probe_operation='SNAPSHOT'
            and mandate_due<=statement_timestamp() and due>statement_timestamp()
            and mandate_expires_at>statement_timestamp()
            and (lease_until is null or lease_until<=statement_timestamp())
          order by mandate_due,tenant,source_id,work_key limit 1 for update skip locked
        )
        update ouf_ingestion.codelist_work w set fence=fence+1,lease_until=clock_timestamp()+interval '90 seconds',
          mandate_due=clock_timestamp()+interval '900 seconds'
        from candidate c where (w.tenant,w.source_id,w.work_key)=(c.tenant,c.source_id,c.work_key)
        returning w.tenant,w.source_id,w.work_key,w.fence,w.request,null::bytea,null::bytea,w.spent,w.attempts
        """,CodelistRecoveryRepository::encoded).stream().findFirst());
  }
  void checkedMandate(Claim claim,Duration after){
    if(after==null)update(claim,"lease_until=null");
    else update(claim,"""
        lease_until=null,mandate_due=greatest(mandate_due,statement_timestamp()+?*interval '1 second'),
        due=greatest(due,statement_timestamp()+?*interval '1 second')
        """,RetryPolicy.seconds(after),RetryPolicy.seconds(after));
  }
  String operation(Claim claim){
    return db.queryForObject("select coalesce(probe_operation,'MANDATE') from ouf_ingestion.codelist_work "+LIVE,
        String.class,claim.tenant,claim.source,claim.key,claim.fence);
  }
  private record Encoded(String tenant,String source,String key,long fence,byte[] request,byte[] checkpoint,
                         byte[] prepared,boolean spent,long attempts){
    Claim decode(){
      return new Claim(tenant,source,key,fence,parse(request),optional(checkpoint),optional(prepared),spent,attempts);
    }
  }
  private static Encoded encoded(java.sql.ResultSet r,int row)throws java.sql.SQLException{
    return new Encoded(r.getString(1),r.getString(2),r.getString(3),r.getLong(4),r.getBytes(5),
        r.getBytes(6),r.getBytes(7),r.getBoolean(8),r.getLong(9));
  }
  Optional<Claim> claim(String kind){
    var claimed=db.query("""
        with candidate as (
          select tenant,source_id,work_key from ouf_ingestion.codelist_work
          where kind=? and finished_at is null and due<=clock_timestamp()
            and (lease_until is null or lease_until<=clock_timestamp())
          order by due,tenant,source_id,work_key limit 1 for update skip locked
        )
        update ouf_ingestion.codelist_work w set fence=fence+1,lease_until=clock_timestamp()+interval '90 seconds',
          mandate_due=null,
          due=case when spent or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours'
            then clock_timestamp()+interval '900 seconds' else due end,
          incident_open=incident_open or attempts>=128 or coalesce(started_at<=clock_timestamp()-interval '24 hours',false),
          started_at=coalesce(started_at,clock_timestamp()),attempts=attempts+1,cumulative=cumulative+1,
          spent=spent or attempts>=128 or coalesce(started_at<=clock_timestamp()-interval '24 hours',false)
        from candidate c where (w.tenant,w.source_id,w.work_key)=(c.tenant,c.source_id,c.work_key)
        returning w.tenant,w.source_id,w.work_key,w.fence,w.request,w.checkpoint,w.prepared,w.spent,w.attempts
        """,CodelistRecoveryRepository::encoded,kind).stream().findFirst();
    return decode(claimed);
  }
  private Optional<Claim> decode(Optional<Encoded> claimed){
    if(claimed.isEmpty())return Optional.empty();
    var row=claimed.get();
    try{return Optional.of(row.decode());}
    catch(IllegalArgumentException damaged){
      // A broken local copy cannot prove refusal. Preserve the bytes and let other sources through.
      if(db.update("""
          update ouf_ingestion.codelist_work set incident_open=true,reason='ING_CODELIST_STORED_UNREADABLE',
            lease_until=null,due=greatest(due,retry_after,clock_timestamp()+interval '900 seconds')
          """+LIVE,row.tenant,row.source,row.key,row.fence)!=1)
        throw new IllegalStateException("ING_CODELIST_FENCE_LOST");
      return Optional.empty();
    }
  }
  private static final String LIVE="""
       where tenant=? and source_id=? and work_key=? and fence=? and lease_until>clock_timestamp() and finished_at is null
      """;
  private void update(Claim c,String sql,Object... values){
    var args=new ArrayList<>(Arrays.asList(values));
    Collections.addAll(args,c.tenant,c.source,c.key,c.fence);
    if(db.update("update ouf_ingestion.codelist_work set "+sql+" "+LIVE,args.toArray())!=1)
      throw new IllegalStateException("ING_CODELIST_FENCE_LOST");
  }
  void prepare(Claim c,JsonNode completion){
    update(c,"prepared=?",canonical(completion));
  }
  void finish(Claim c,JsonNode result){
    String outcome=result.path("result").asText("");
    finish(c,result,CodelistExchange.TERMINAL_STATES.contains(outcome)?outcome:null);
  }
  private void finish(Claim c,JsonNode result,String reason){
    update(c,"finished_at=clock_timestamp(),lease_until=null,result=?,reason=?,incident_open=false",canonical(result),reason);
  }
  // Rehydrate the V36 chain from immutable local pages, never by refetching a cursor.
  JsonNode restorePages(Claim c,JsonNode mandate){
    var prior=c.checkpoint;
    if(prior==null || prior.has("pin"))return prior;
    return tx.execute(status->{
      var pages=db.query("""
          select ordinal,digest,content from ouf_ingestion.codelist_first_page
          where tenant=? and source_id=? and work_key=? order by ordinal for update
          """,(r,n)->{
            var page=parse(r.getBytes(3));
            require(n+1==r.getLong(1) && h(page).equals(r.getString(2)));
            return page;
          },c.tenant,c.source,c.key);
      require(!pages.isEmpty() && pages.size()==prior.required("pages").longValue());
      JsonNode restored=null,chain=null;
      for(var page:pages){
        restored=CodelistPrepublicationReader.checkpoint(mandate,page,restored);
        chain=JSON.valueToTree(h(arr().add(chain).add(h(page))));
        if(page.hasNonNull("next"))db.update("""
            update ouf_ingestion.codelist_first_page set successor_hash=?
            where tenant=? and source_id=? and work_key=? and ordinal=?
            """,h(page.required("next")),c.tenant,c.source,c.key,restored.required("pages").longValue());
      }
      require(chain.equals(prior.required("chain")) && restored.required("next").equals(prior.required("next")));
      CodelistExchange.same(prior,restored.required("pin"),"snapshotId","snapshotAt");
      update(c,"checkpoint=?",canonical(restored));
      return restored;
    });
  }
  void page(Claim c,JsonNode page,JsonNode checkpoint,boolean last){
    tx.executeWithoutResult(status->{
      if(checkpoint.has("pin")){
        var pin=canonical(checkpoint.required("pin"));
        String lot=str(c.request,"lotRef");
        db.update("""
            insert into ouf_ingestion.codelist_snapshot values(?,?,?,?) on conflict do nothing
            """,c.tenant,c.source,lot,pin);
        require(Arrays.equals(pin,db.queryForObject("""
            select pin from ouf_ingestion.codelist_snapshot where tenant=? and source_id=? and lot_ref=?
            """,byte[].class,c.tenant,c.source,lot)));
      }
      if(c.attempts>1 || c.spent){
        db.update("""
            insert into ouf_ingestion.codelist_history(tenant,source_id,work_key,session_no,started_at,attempts,cumulative,change_ref)
            select tenant,source_id,work_key,session_no,started_at,attempts-1,cumulative-1,?
            from ouf_ingestion.codelist_work
            """+LIVE,"page:"+checkpoint.required("pages").longValue(),c.tenant,c.source,c.key,c.fence);
      }
      update(c,"""
          checkpoint=?,result=?,probe_operation=null,mandate_due=null,lease_until=null,due=clock_timestamp(),reason=null,incident_open=false,
          session_no=session_no+case when attempts>1 or spent then 1 else 0 end,
          attempts=0,started_at=null,spent=false,retry_after=null,finished_at=case when ? then clock_timestamp() end
          """,
          canonical(checkpoint),last?canonical(checkpoint.required("result")):null,last);
      require(db.update("""
          insert into ouf_ingestion.codelist_first_page(tenant,source_id,work_key,ordinal,evidence_ref,expires_at,digest,content,successor_hash)
          values(?,?,?,?,?,?::timestamptz,?,?,?) on conflict do nothing
          """,c.tenant,c.source,c.key,checkpoint.required("pages").longValue(),str(c.request,"evidenceRef"),
          str(c.request,"expiresAt"),h(page),canonical(page),page.hasNonNull("next")?h(page.required("next")):null)==1);
    });
  }
  void pause(Claim c,RuntimeException failure){
    var reason=LotFailure.of(failure);
    if(failure instanceof CodelistExchange.Refusal refused){
      String outcome=switch(refused.getMessage()){
        case "ING_CODELIST_MANDATE_REVOKED" -> "MANDATE_REVOKED";
        case "ING_CODELIST_MANDATE_EXPIRED" -> "MANDATE_EXPIRED";
        case null,default -> null;
      };
      finish(c,obj().put("refused",refused.status),outcome);
      return;
    }
    if(reason.definitive()){
      finish(c,obj().put("refused",422));
      return;
    }
    long after=reason.after()==null?0:RetryPolicy.seconds(reason.after());
    long delay=LotRetry.delay((int)Math.min(5,c.attempts),null);
    update(c,"""
        lease_until=null,reason=?,incident_open=incident_open or spent or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours',
        spent=spent or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours',
        retry_after=clock_timestamp()+?*interval '1 second',
        due=clock_timestamp()+greatest(?,case when spent or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours'
          then ? else ? end)*interval '1 second'
        """,reason.reason().name(),after,after,CodelistExchange.PROBE_SECONDS,delay);
  }
  // The owner supplies a new, stable condition identity only after a healthy probe or a governed change.
  boolean resume(Claim c,String change){
    return Boolean.TRUE.equals(tx.execute(status->{
      int inserted=db.update("""
          insert into ouf_ingestion.codelist_history(tenant,source_id,work_key,session_no,started_at,attempts,cumulative,change_ref)
          select tenant,source_id,work_key,session_no,started_at,attempts,cumulative,?
          from ouf_ingestion.codelist_work
          """+LIVE+" and spent on conflict do nothing",change,c.tenant,c.source,c.key,c.fence);
      if(inserted==0)return false;
      update(c,"session_no=session_no+1,mandate_due=null,attempts=0,started_at=null,spent=false,lease_until=null,due=greatest(clock_timestamp(),retry_after)");
      return true;
    }));
  }
}
