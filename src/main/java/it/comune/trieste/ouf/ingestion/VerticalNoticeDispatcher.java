package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * One bounded, versioned delivery. The claim commits before the Gateway request.
 * The notice is retried until delivered. Only a proved refusal or a different owner notice stops it.
 */
@Component
@ConditionalOnProperty(name="ouf.ingestion.vertical.enabled",havingValue="true")
public class VerticalNoticeDispatcher {
  private final JdbcClient db;
  private final ExecutionGatewayClient gateway;
  private final ObjectMapper json;
  public VerticalNoticeDispatcher(JdbcClient db,ExecutionGatewayClient gateway,ObjectMapper json){
    this.db=db;this.gateway=gateway;this.json=json;
  }
  private record Claim(UUID id,long version,long delivered,int attempt,String source,String payload,boolean v4,UUID fence){}
  @Scheduled(fixedDelayString="${ouf.ingestion.execution.poll-delay-ms:1000}")
  public void dispatch(){
    try{dispatchOne();}
    catch(RuntimeException unavailable){org.slf4j.LoggerFactory.getLogger(getClass()).warn("ING_SCHEMA_NOTICE_QUEUE_UNAVAILABLE");}
  }
  private void dispatchOne(){
    db.sql("""
      update ouf_ingestion.api_schema_notice set stopped=false
      where stopped and started_at is not null and refusal_code is null
      """).update();
    db.sql("""
      insert into ouf_ingestion.runtime_issue(issue_id,run_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
      select md5(case when n.stopped then 'schema-notice-delivery:' else 'schema-notice-delay:' end||n.notice_id)::uuid,r.run_id,r.source_id,'COLLECTION',
        case when n.stopped then 'ERROR' else 'WARNING' end,
        case when n.stopped then 'ING_SCHEMA_NOTICE_DELIVERY_STOPPED' else 'ING_SCHEMA_NOTICE_DELIVERY_DELAYED' end,
        'api-notice:'||n.notice_id,r.correlation_id from ouf_ingestion.api_schema_notice n
      join ouf_ingestion.ing_run r on r.run_id=n.producer_run where (n.stopped or n.delivered_version<n.version
        and (n.attempts>=128 or n.started_at+interval '24 hours'<=clock_timestamp()+interval '12 seconds')) and not exists(
        select 1 from ouf_ingestion.runtime_issue i
          where i.issue_id=md5(case when n.stopped then 'schema-notice-delivery:' else 'schema-notice-delay:' end||n.notice_id)::uuid)
      order by n.notice_id limit 1 on conflict(issue_id) do nothing
      """).update();
    var notice=db.sql("""
      with candidate as (
        select n.notice_id,c.source_id from ouf_ingestion.api_schema_notice n join ouf_ingestion.api_cursor c using(scope_id)
        where not n.stopped and n.delivered_version<n.version and (n.retry_at is null or n.retry_at<=clock_timestamp())
          and exists(select 1 from ouf_ingestion.ing_schedule s where s.source_id=c.source_id and s.tenant_id=c.tenant_id
            and s.publication_enabled and s.discovery_verified_at+interval '5 minutes'>clock_timestamp())
        order by n.retry_at nulls first,n.notice_id for update of n skip locked limit 1
      )
      update ouf_ingestion.api_schema_notice n set
        started_at=coalesce(n.started_at,clock_timestamp()),attempts=n.attempts+1,
        dispatch_until=clock_timestamp()+interval '30 seconds',dispatch_fence=:fence,
        retry_at=clock_timestamp()+case when n.attempts>=127 or n.started_at<=clock_timestamp()-interval '24 hours'
          then interval '900 seconds' else interval '30 seconds' end,
        dispatch_version=case when dispatch_version>delivered_version then dispatch_version
          when delivered_version=0 then 1 else version end,
        dispatch_payload=case when dispatch_version>delivered_version then dispatch_payload
          when delivered_version=0 then open_payload else payload end
      from candidate c where n.notice_id=c.notice_id
      returning n.notice_id,n.dispatch_version,n.delivered_version,n.attempts,c.source_id,n.dispatch_payload::text,
        n.suspended_mode is not null,n.dispatch_fence
      """).param("fence",UUID.randomUUID()).query((rs,n)->new Claim(rs.getObject(1,UUID.class),rs.getLong(2),rs.getLong(3),rs.getInt(4),
          rs.getString(5),rs.getString(6),rs.getBoolean(7),rs.getObject(8,UUID.class))).optional();
    if(notice.isEmpty())return;
    var c=notice.get();
    try{
      Map<String,Object> body=json.readValue(c.payload,new TypeReference<>(){});
      if(c.delivered==0){
        body.put("state","OPEN");body.remove("reason");
      }
      String ownerNoticeId=null;
      if(c.v4)ownerNoticeId=gateway.schemaNoticeV4(c.source,body);
      else gateway.schemaNotice(c.source,body);
      db.sql("""
        update ouf_ingestion.api_schema_notice set
          stopped=owner_notice_id is not null and owner_notice_id is distinct from :owner,
          owner_notice_id=coalesce(owner_notice_id,:owner),
          delivered_version=case when owner_notice_id is null or owner_notice_id=:owner then :v else delivered_version end,
          attempts=0,started_at=null,retry_at=null,dispatch_version=null,dispatch_payload=null,dispatch_fence=null,dispatch_until=null
        where notice_id=:id and dispatch_fence=:fence and delivered_version=:prior and not stopped
          and dispatch_until>clock_timestamp()
        """).param("v",c.version).param("id",c.id).param("owner",ownerNoticeId).param("fence",c.fence).param("prior",c.delivered).update();
      db.sql("""
        update ouf_ingestion.runtime_issue i set status='RESOLVED',resolution_reason='DURABLE_DOWNSTREAM_ACK',resolved_at=clock_timestamp()
        from ouf_ingestion.api_schema_notice n where n.notice_id=:id and not n.stopped and n.delivered_version>=:v and i.status='OPEN'
          and i.issue_id in (md5('schema-notice-delivery:'||n.notice_id)::uuid,md5('schema-notice-delay:'||n.notice_id)::uuid)
        """).param("id",c.id).param("v",c.version).update();
    }catch(Exception failure){
      var result=failure instanceof RuntimeException error?RunCoordinator.classify(error):
          new RunCoordinator.Failure("ING_STORED_JSON_INVALID",AdapterSpi.ErrorClass.DATA,null);
      boolean refused=result.errorClass()!=AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
      // Older dispatchers reopen every stop with an active window. Close the window
      // on a proved refusal just as on an owner identity conflict.
      db.sql("""
        update ouf_ingestion.api_schema_notice set dispatch_until=null,dispatch_fence=null,
          stopped=:stop,refusal_code=case when :stop then :code end,
          started_at=case when not :stop then started_at end,
          retry_at=clock_timestamp()+greatest(:d,case when attempts>=128 or started_at<=clock_timestamp()-interval '24 hours'
            then 900 else 0 end)*interval '1 second'
        where notice_id=:id and dispatch_fence=:fence and delivered_version=:prior and not stopped
          and dispatch_until>clock_timestamp()
        """).param("d",RetryPolicy.delay(c.attempt,0,result.retryAfter())).param("stop",refused)
          .param("code",result.code()).param("id",c.id).param("fence",c.fence).param("prior",c.delivered).update();
    }
  }
}
