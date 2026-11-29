package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** One bounded, versioned delivery. The claim commits before the Gateway request. */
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
    db.sql("""
      update ouf_ingestion.api_schema_notice set stopped=true where not stopped and delivered_version<version
       and (attempts>=128 or started_at+interval '24 hours'<=clock_timestamp()+interval '12 seconds')
       and retry_at<=clock_timestamp()
      """).update();
    db.sql("""
      insert into ouf_ingestion.runtime_issue(issue_id,run_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
      select md5('schema-notice-delivery:'||n.notice_id)::uuid,r.run_id,r.source_id,'COLLECTION','ERROR','ING_SCHEMA_NOTICE_DELIVERY_STOPPED',
        'api-notice:'||n.notice_id,r.correlation_id from ouf_ingestion.api_schema_notice n
      join ouf_ingestion.ing_run r on r.run_id=n.producer_run where n.stopped and not exists(
        select 1 from ouf_ingestion.runtime_issue i where i.issue_id=md5('schema-notice-delivery:'||n.notice_id)::uuid)
      order by n.notice_id limit 1 on conflict(issue_id) do nothing
      """).update();
    var notice=db.sql("""
      with candidate as (
        select n.notice_id,c.source_id from ouf_ingestion.api_schema_notice n join ouf_ingestion.api_cursor c using(scope_id)
        where not n.stopped and n.delivered_version<n.version and (n.retry_at is null or n.retry_at<=clock_timestamp())
          and n.attempts<128 and (n.started_at is null or n.started_at+interval '24 hours'>clock_timestamp()+interval '12 seconds')
          and exists(select 1 from ouf_ingestion.ing_schedule s where s.source_id=c.source_id and s.tenant_id=c.tenant_id
            and s.publication_enabled and s.discovery_verified_at+interval '5 minutes'>clock_timestamp())
        order by n.retry_at nulls first,n.notice_id for update of n skip locked limit 1
      )
      update ouf_ingestion.api_schema_notice n set started_at=coalesce(n.started_at,clock_timestamp()),
        attempts=n.attempts+1,retry_at=clock_timestamp()+interval '30 seconds',dispatch_fence=:fence,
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
          attempts=0,started_at=null,retry_at=null,dispatch_version=null,dispatch_payload=null,dispatch_fence=null
        where notice_id=:id and dispatch_fence=:fence and delivered_version=:prior and not stopped
          and retry_at>clock_timestamp() and started_at+interval '24 hours'>clock_timestamp()
        """).param("v",c.version).param("id",c.id).param("owner",ownerNoticeId).param("fence",c.fence).param("prior",c.delivered).update();
    }catch(Exception failure){
      boolean retry=failure instanceof RuntimePorts.GatewayFailure f && f.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
      Duration wait=failure instanceof RuntimePorts.GatewayFailure f?f.retryAfter().orElse(null):null;
      long delay=Math.min(86401,RetryPolicy.delay(c.attempt,0,wait));
      db.sql("""
        update ouf_ingestion.api_schema_notice set retry_at=clock_timestamp()+:d*interval '1 second',
          stopped=not :retry or attempts>=128 or clock_timestamp()+:d*interval '1 second'>=started_at+interval '24 hours'
        where notice_id=:id and dispatch_fence=:fence and delivered_version=:prior and not stopped
        """).param("d",delay).param("retry",retry).param("id",c.id).param("fence",c.fence).param("prior",c.delivered).update();
    }
  }
}
