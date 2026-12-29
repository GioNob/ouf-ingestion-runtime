package it.comune.trieste.ouf.ingestion;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** One issue per delayed authorized request. Called inside the fenced transition. */
final class QueueIncident {
  private QueueIncident(){}
  static void open(JdbcClient db,UUID request,UUID run,String code){
    db.sql("""
        insert into ouf_ingestion.runtime_issue(issue_id,run_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
        select md5('queue:'||cast(:id as text))::uuid,run_id,source_id,'RECOVERY','WARNING',:code,
          'queue:'||cast(:id as text),correlation_id from ouf_ingestion.ing_run where run_id=:run
        on conflict(issue_id) do nothing
        """).param("id",request).param("run",run).param("code",code).update();
  }
  static void resolve(JdbcClient db,UUID request,String reason){
    db.sql("""
        update ouf_ingestion.runtime_issue set status='RESOLVED',resolved_at=clock_timestamp(),
          resolution_reason=:reason,lock_version=lock_version+1
        where issue_id=md5('queue:'||cast(:id as text))::uuid and status='OPEN'
        """).param("id",request).param("reason",reason).update();
  }
}
