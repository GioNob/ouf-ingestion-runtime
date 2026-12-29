package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class OnboardingReviewRepository {
  private final JdbcClient sql;
  public OnboardingReviewRepository(JdbcClient sql){this.sql=sql;}

  public record Claim(UUID requestId,UUID issueId,String sourceId,String evidenceRef,String correlationId,
                      String idempotencyKey,String worker,int attempt,UUID run){}

  @Transactional public Optional<Claim> claim(String worker,Duration lease){
    return sql.sql("""
        with candidate as (
          select o.request_id from ouf_ingestion.onboarding_review_outbox o
          join ouf_ingestion.runtime_issue i using(issue_id)
          where i.status='OPEN' and o.state in ('READY','FAILED_RETRYABLE','DELIVERING')
            and o.next_attempt_at<=clock_timestamp() and (o.lease_until is null or o.lease_until<=clock_timestamp())
          order by o.next_attempt_at,o.created_at,o.request_id for update of o skip locked limit 1
        )
        update ouf_ingestion.onboarding_review_outbox o set state='DELIVERING',attempts=attempts+1,
          next_attempt_at=clock_timestamp()+case when attempts>=127 or o.created_at<=clock_timestamp()-interval '24 hours'
            then interval '900 seconds' else interval '0 seconds' end,
          lease_owner=:w,lease_until=clock_timestamp()+:m*interval '1 millisecond'
        from candidate c,ouf_ingestion.runtime_issue i where o.request_id=c.request_id and i.issue_id=o.issue_id
        returning o.request_id,o.issue_id,i.source_id,i.evidence_ref,o.correlation_id,o.idempotency_key,o.attempts,i.run_id
        """).param("w",worker).param("m",lease.toMillis())
        .query((r,n)->new Claim(r.getObject(1,UUID.class),r.getObject(2,UUID.class),r.getString(3),
            r.getString(4),r.getString(5),r.getString(6),worker,r.getInt(7),r.getObject(8,UUID.class))).optional();
  }

  private static final String LIVE="""
       where request_id=:r and state='DELIVERING' and lease_owner=:w and attempts=:n and lease_until>clock_timestamp()
      """;

  @Transactional public void acknowledge(Claim c,String reviewRef){
    int n=sql.sql("""
        update ouf_ingestion.onboarding_review_outbox set state='ACKED',onboarding_review_ref=:x,
          lease_owner=null,lease_until=null,last_error_code=null
        """+LIVE).param("x",reviewRef).param("r",c.requestId()).param("w",c.worker()).param("n",c.attempt()).update();
    if(n!=1)throw new IllegalStateException("ING_ONBOARDING_REVIEW_LEASE_LOST");
    sql.sql("""
        update ouf_ingestion.runtime_issue set onboarding_review_ref=:x,lock_version=lock_version+1
        where issue_id=:i and status='OPEN'
        """).param("x",reviewRef).param("i",c.issueId()).update();
    QueueIncident.resolve(sql,c.requestId(),"DURABLE_DOWNSTREAM_ACK");
  }

  @Transactional public void fail(Claim c,String code,boolean terminal,Duration after){
    boolean spent=sql.sql("""
        update ouf_ingestion.onboarding_review_outbox set state=:s,last_error_code=:c,
          next_attempt_at=clock_timestamp()+greatest(:seconds,case when attempts>=128
            or created_at<=clock_timestamp()-interval '24 hours' then 900 else 0 end)*interval '1 second',
          lease_owner=null,lease_until=null
        """+LIVE+" returning attempts>=128 or created_at<=clock_timestamp()-interval '24 hours'")
        .param("s",terminal?"FAILED_TERMINAL":"FAILED_RETRYABLE").param("c",code)
        .param("seconds",RetryPolicy.delay(c.attempt(),0,after)).param("r",c.requestId())
        .param("w",c.worker()).param("n",c.attempt()).query(Boolean.class).optional()
        .orElseThrow(()->new IllegalStateException("ING_ONBOARDING_REVIEW_LEASE_LOST"));
    if(terminal)QueueIncident.resolve(sql,c.requestId(),"REVIEW_REFUSED");
    else if(spent && c.run()!=null)QueueIncident.open(sql,c.requestId(),c.run(),"ING_ONBOARDING_REVIEW_DELAYED");
  }
}
