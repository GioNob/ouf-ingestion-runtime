package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** One read at a time for the configured dependency. A lost claim keeps its debit. */
@Repository
class DiscoveryRetry {
  private final JdbcClient db;
  DiscoveryRetry(JdbcClient db){this.db=db;}

  record Claim(String operation,String checkpoint,long generation,int attempts){}

  Optional<Claim> claim(String operation){
    return db.sql("""
        insert into ouf_ingestion.discovery_retry as d(operation,due,lease_until)
        values(:op,clock_timestamp(),clock_timestamp()+interval '90 seconds')
        on conflict(operation) do update set generation=d.generation+1,attempts=d.attempts+1,
          started_at=coalesce(d.started_at,clock_timestamp()),lease_until=clock_timestamp()+interval '90 seconds',
          incident_open=d.incident_open or d.attempts>=127 or coalesce(d.started_at<=clock_timestamp()-interval '24 hours',false),
          due=case when d.attempts>=127 or d.started_at<=clock_timestamp()-interval '24 hours'
            then clock_timestamp()+interval '900 seconds' else d.due end
        where d.due<=clock_timestamp() and (d.lease_until is null or d.lease_until<=clock_timestamp())
        returning checkpoint,generation,attempts
        """).param("op",operation).query((rs,n)->new Claim(operation,rs.getString(1),rs.getLong(2),rs.getInt(3))).optional();
  }

  private static final String LIVE="""
       where operation=:op and generation=:g and lease_until>clock_timestamp()
      """;

  boolean success(Claim claim,String checkpoint){
    return db.sql("""
        update ouf_ingestion.discovery_retry set checkpoint=:cursor,attempts=0,started_at=null,
          lease_until=null,due=clock_timestamp(),incident_open=false
        """+LIVE).param("cursor",checkpoint).param("op",claim.operation()).param("g",claim.generation()).update()==1;
  }

  void failed(Claim claim,Duration after){
    db.sql("""
        update ouf_ingestion.discovery_retry set lease_until=null,
          incident_open=incident_open or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours',
          due=clock_timestamp()+greatest(:seconds,case when incident_open or attempts>=128
            or started_at<=clock_timestamp()-interval '24 hours' then 900 else 0 end)*interval '1 second'
        """+LIVE).param("seconds",RetryPolicy.delay(claim.attempts(),0,after))
        .param("op",claim.operation()).param("g",claim.generation()).update();
  }
}
