package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The reservation of one published index for one Ente. A CHECK opens it only when something is missing.
 * It is a row of codelist_read without a retry owner, so the background worker never resumes it.
 *
 * FREE      no row, or its deadline has passed (closed, or its process died).
 * RUNNING   deadline ahead. The fence names the only reader.
 * LOST      the reader's fence is no longer in the row, or its deadline has passed.
 *
 * FREE    -> RUNNING  open: new fence, new deadline, progress forgotten.
 * RUNNING -> RUNNING  pages, arrived: the reader saves its progress and moves the deadline.
 * RUNNING -> FREE     close: complete or failed. Also by itself at the deadline.
 * RUNNING -> LOST     another reader opened it after the deadline. The old one stops and changes nothing.
 *
 * Another CHECK that finds RUNNING changes nothing and waits for the measured remainder.
 * What has arrived is in codelist_artifact, whatever the end: the next reader asks only what is missing.
 */
final class CodelistIndexReading implements AutoCloseable {
  // Every artifact and page renews this reservation before the next 40 s exchange.
  static final int LEASE_SECONDS=60;
  // Before the first page there is nothing to measure.
  private static final int UNKNOWN_SECONDS=2;
  private final JdbcTemplate db;
  private final String key;
  private Long fence;
  private int pages,missing;

  CodelistIndexReading(JdbcTemplate db,String tenant,String indexHash){
    this.db=db;
    key=h(arr().add(tenant).add("INDEX_I").add(indexHash));
  }

  /** Before any request to Semantic for this index. True only when this call reserved it. */
  boolean open(){
    if(fence!=null){
      save(false);
      return false;
    }
    fence=db.query("""
        insert into ouf_ingestion.codelist_read as r(read_key,fence,started_at,due)
        values(?,1,clock_timestamp(),clock_timestamp()+?*interval '1 second')
        on conflict(read_key) do update set fence=r.fence+1,started_at=clock_timestamp(),retry_v2=null,due=excluded.due
        where r.due<=clock_timestamp()
        returning fence
        """,(r,n)->r.getLong(1),key,LEASE_SECONDS).stream().findFirst().orElse(null);
    if(fence==null)throw new LotRuntime.Transient(remaining());
    return true;
  }

  /** The pages still to obtain are known: from here the pace is measured. */
  synchronized void pages(int count){
    pages=missing=count;
    save(true);
  }
  synchronized void arrived(){
    missing--;
    save(false);
  }
  private void save(boolean restart){
    if(db.update("""
        update ouf_ingestion.codelist_read set retry_v2=?,due=clock_timestamp()+?*interval '1 second',
          started_at=case when ? then clock_timestamp() else started_at end
        where read_key=? and fence=? and due>clock_timestamp()
        """,canonical(obj().put("pages",pages).put("missing",missing)),LEASE_SECONDS,restart,key,fence)!=1)
      throw new LotRuntime.Transient(null);
  }

  private record Progress(double elapsed,double lease,JsonNode count){}
  private Duration remaining(){
    var row=db.queryForObject("""
        select extract(epoch from clock_timestamp()-started_at),extract(epoch from due-clock_timestamp()),retry_v2
        from ouf_ingestion.codelist_read where read_key=?
        """,(r,n)->new Progress(r.getDouble(1),r.getDouble(2),r.getBytes(3)==null?null:parse(r.getBytes(3))),key);
    long wait=UNKNOWN_SECONDS;
    if(row.lease<=0)wait=1;
    else if(row.count!=null){
      int left=row.count.required("missing").intValue(),done=row.count.required("pages").intValue()-left;
      if(done>0)wait=(long)Math.ceil(row.elapsed*left/done);
    }
    // A reader that died frees the index within one lease: never promise more than that.
    return Duration.ofSeconds(Math.clamp(wait,1,LEASE_SECONDS));
  }

  @Override public void close(){
    if(fence==null)return;
    db.update("""
        update ouf_ingestion.codelist_read set retry_v2=null,started_at=null,due=clock_timestamp()
        where read_key=? and fence=?
        """,key,fence);
  }
}
