package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** V23 dispatchers cannot claim this outbox. A retry always reads the immutable first admission. */
@Component
@ConditionalOnProperty(name="ouf.ingestion.vertical.enabled",havingValue="true")
public class VerticalDeliveryDispatcher {
  private final JdbcClient db;
  private final ObjectMapper json;
  private final RuntimePorts.DurableHandoffPort transport;
  private final RuntimePorts.UdpOutcomePort outcomes;
  public VerticalDeliveryDispatcher(JdbcClient db,ObjectMapper json,RuntimePorts.DurableHandoffPort transport,
      RuntimePorts.UdpOutcomePort outcomes){
    this.db=db;this.json=json;this.transport=transport;this.outcomes=outcomes;
  }
  record Delivery(String wire,UUID local,UUID run,String tenant,String source,String envelope,int attempt,UUID fence){}
  @Scheduled(fixedDelayString="${ouf.ingestion.execution.poll-delay-ms:1000}")
  public void dispatch(){
    try{dispatchOne();}
    catch(RuntimeException unavailable){org.slf4j.LoggerFactory.getLogger(getClass()).warn("ING_VERTICAL_DISPATCH_UNAVAILABLE");}
  }
  private void pauseStopped(){
    db.sql("""
      with stopped as (
        select r.run_id,d.delivery_session_id,d.stop_code from ouf_ingestion.ing_run r
        join ouf_ingestion.api_delivery d on d.owner_run=r.run_id
        where r.state in ('RUNNING','DRAINING','VERTICAL_DRAINING') and d.receipt_ref is null and d.stop_code is not null
        order by d.sequence_no,d.handoff_id limit 1 for update of r,d skip locked
      ), exhausted as (
        update ouf_ingestion.run_recovery_session g set state='EXHAUSTED' from stopped s
        where g.session_id=s.delivery_session_id and g.state='ACTIVE' and s.stop_code='ING_HANDOFF_BUDGET_EXHAUSTED'
      )
      select ouf_ingestion.block_handoff(run_id) from stopped
      """).query().listOfRows();
  }
  boolean dispatchOne(){
    pauseStopped(); // Recover a terminal write even after a dispatcher restart.
    UUID lease=UUID.randomUUID();
    var row=db.sql("""
      with candidate as (
        select d.handoff_id,r.tenant_id,r.source_id,e.first_envelope,d.delivery_session_id,
          coalesce(g.deadline_at,coalesce(d.started_at,clock_timestamp())+interval '24 hours') deadline from ouf_ingestion.api_delivery d
        join ouf_ingestion.api_event e using(handoff_id) join ouf_ingestion.ing_run r on r.run_id=d.owner_run
        join ouf_ingestion.ing_schedule s on s.schedule_id=r.schedule_id
        left join ouf_ingestion.run_recovery_session g on g.session_id=d.delivery_session_id
        where d.receipt_ref is null and d.stop_code is null and (d.retry_at<=clock_timestamp()
          or g.deadline_at<=clock_timestamp() or (g.session_id is null and d.started_at+interval '24 hours'<=clock_timestamp()))
          -- Schema observation drains its admitted run. A HUMAN pause or abort revokes dispatch.
          and r.state in ('RUNNING','DRAINING','VERTICAL_DRAINING') and s.publication_enabled
          and r.publication_id=s.publication_id and r.tenant_id=s.tenant_id
          and s.discovery_verified_at+interval '5 minutes'>clock_timestamp()
          and not exists(select 1 from ouf_ingestion.api_delivery prior join ouf_ingestion.api_event pe using(handoff_id)
            where pe.scope_id=e.scope_id and prior.sequence_no<d.sequence_no and prior.receipt_ref is null)
          and not exists(select 1 from ouf_ingestion.api_cursor c join ouf_ingestion.api_schema_notice n on n.notice_id=c.notice_id
            join ouf_ingestion.api_occurrence o on o.scope_id=c.scope_id and o.page_no=n.resume_page and o.item_index=0
            join ouf_ingestion.api_event head on head.handoff_id=o.original_handoff
            where c.scope_id=e.scope_id and d.sequence_no>=n.resume_page*1024 and d.handoff_id<>head.handoff_id
              and (head.outcome is null or head.outcome='CONFLICT'))
        order by d.retry_at,d.sequence_no for update of r,d skip locked limit 1
      ), debit as (
        update ouf_ingestion.run_recovery_session g set attempts=attempts+1 from candidate c
        where g.session_id=c.delivery_session_id and g.state='ACTIVE' and g.deadline_at>clock_timestamp() and g.attempts<g.max_attempts
        returning g.session_id
      ), budget as (
        select c.*,case when c.delivery_session_id is null then d.attempts<128 and c.deadline>clock_timestamp()
          else exists(select 1 from debit) end allowed from candidate c join ouf_ingestion.api_delivery d using(handoff_id)
      )
      update ouf_ingestion.api_delivery d set started_at=coalesce(started_at,clock_timestamp()),
        attempts=attempts+case when c.allowed then 1 else 0 end,
        stop_code=case when not c.allowed then 'ING_HANDOFF_BUDGET_EXHAUSTED' end,
        lease_id=case when c.allowed then cast(:f as uuid) end,
        retry_at=case when c.allowed then least(c.deadline,clock_timestamp()+interval '30 seconds') else d.retry_at end
        from budget c where c.handoff_id=d.handoff_id
      returning d.handoff_id,d.local_id,d.run_id,c.tenant_id,c.source_id,c.first_envelope::text,d.attempts,d.stop_code
      """).param("f",lease).query((rs,n)->new Delivery(rs.getString(1),rs.getObject(2,UUID.class),rs.getObject(3,UUID.class),
        rs.getString(4),rs.getString(5),rs.getString(6),rs.getInt(7),rs.getString(8)==null?lease:null)).optional();
    if(row.isEmpty())return false;
    var d=row.get();
    if(d.fence==null){pauseStopped();return true;}
    try{
      Map<String,Object> envelope=json.readerFor(new TypeReference<Map<String,Object>>(){})
          .with(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readValue(d.envelope);
      String receipt;
      if(d.attempt>1 && known(d)){
        receipt="udp://handoffs/"+d.wire;
      }else{
        if(!authorized(d))return true;
        var ack=transport.deliver(d.local,envelope,d.wire);
        if(!ack.durable() || ack.reference()==null || ack.reference().isBlank())
          throw new IllegalStateException("ING_ACK_NOT_DURABLE");
        receipt=ack.reference();
      }
      db.sql("""
        update ouf_ingestion.api_delivery set receipt_ref=:rr,lease_id=null
        where handoff_id=:h and lease_id=:f and retry_at>clock_timestamp() and stop_code is null
        """).param("rr",receipt).param("h",d.wire).param("f",lease).update();
    }catch(Exception error){
      var cause=error instanceof RuntimeException re?RunCoordinator.classify(re):
        new RunCoordinator.Failure("ING_STORED_JSON_INVALID",AdapterSpi.ErrorClass.CONFIGURATION,null);
      long delay=RetryPolicy.delay(d.attempt,0,cause.retryAfter());
      db.sql("""
        update ouf_ingestion.api_delivery set lease_id=null,retry_at=clock_timestamp()+:d*interval '1 second',
          stop_code=case when :terminal then :code when :d>=extract(epoch from coalesce(
            (select g.deadline_at from ouf_ingestion.run_recovery_session g where g.session_id=delivery_session_id),
            started_at+interval '24 hours')-clock_timestamp())
            or (delivery_session_id is null and attempts>=128) or exists(select 1 from ouf_ingestion.run_recovery_session g
              where g.session_id=delivery_session_id and (g.attempts>=g.max_attempts or %s)) then 'ING_HANDOFF_BUDGET_EXHAUSTED' end
        where handoff_id=:h and lease_id=:f and retry_at>clock_timestamp()
        """.formatted(RunRecoveryBudget.UNPROVEN_PROBE)).param("h",d.wire).param("f",lease).param("d",delay).param("code",cause.code())
        .param("terminal",cause.errorClass()!=AdapterSpi.ErrorClass.TRANSIENT_SOURCE).update();
      pauseStopped();
    }
    return true;
  }
  private boolean authorized(Delivery d){
    return db.sql("""
      select exists(select 1 from ouf_ingestion.api_delivery d join ouf_ingestion.ing_run r on r.run_id=d.owner_run
        join ouf_ingestion.ing_schedule s on s.schedule_id=r.schedule_id
        where d.handoff_id=:h and d.lease_id=:f and d.retry_at>clock_timestamp()
          and d.stop_code is null and (d.delivery_session_id is null or exists(
            select 1 from ouf_ingestion.run_recovery_session g where g.session_id=d.delivery_session_id and g.state='ACTIVE'
              and g.deadline_at>clock_timestamp()))
          and r.state in ('RUNNING','DRAINING','VERTICAL_DRAINING') and s.publication_enabled
          and r.publication_id=s.publication_id and r.tenant_id=s.tenant_id
          and s.discovery_verified_at+interval '5 minutes'>clock_timestamp())
      """).param("h",d.wire).param("f",d.fence).query(Boolean.class).single();
  }
  /** A matching UDP row proves intake even while the application outcome is pending (§14). */
  private boolean known(Delivery d){
    try{outcomes.read(d.tenant,d.source,d.run,d.wire);return true;}
    catch(RuntimePorts.UdpOutcomePort.UnknownHandoff unknown){return false;}
  }
}
