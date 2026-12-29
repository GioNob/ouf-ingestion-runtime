package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.function.*;
import org.slf4j.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The published indexes and proofs of one Ente: one content per digest, one reference per practice that may read it.
 * A practice is one bundle of one source. Every change of contents or references holds the lock of the Ente,
 * so a content is removed only when no reference is left and nobody is adding one.
 *
 * States of a practice, in codelist_practice:
 * ABSENT    no row, no reference.
 * HOLDING   the row has no wait. What it references cannot be removed while the practice is needed.
 * WAITING   waiting_since is set and yielding is true: the space is finished. What it has read so far may be given up.
 * RETRYING  waiting_since is set and yielding is false: a CHECK is trying again. The incident is still open.
 *
 * ABSENT, HOLDING -> HOLDING   open: a CHECK begins, the use is recorded.
 * WAITING         -> RETRYING  open.
 * HOLDING, RETRYING -> WAITING refused: active indexes fill the limit. The incident opens with its cause.
 * RETRYING        -> HOLDING   ready: everything is installed. The last one closes the incident.
 * any             -> ABSENT    release: the bundle is withdrawn, or nobody needs it and its reading never ended.
 * HOLDING unneeded -> ABSENT   evicted: another practice needs the space. It is read again by digest on the next CHECK.
 *
 * Each transition is one transaction. A process that dies between two of them leaves a state from which open starts again.
 */
final class CodelistStorage {
  static final String FULL="ING_CODELIST_STORAGE_FULL";
  private static final Logger LOG=LoggerFactory.getLogger(CodelistStorage.class);

  record Practice(String source,String name,JsonNode scope){
    static Practice of(JsonNode mapping){
      var scope=mapping.required("scope");
      return new Practice(str(scope,"sourceId"),PeriodicPreflight.name(scope),scope);
    }
  }
  /** Leaves the transaction that found no space. The caller records it with waiting. */
  static final class Full extends RuntimeException {
    final long bytes;
    Full(long bytes){super(FULL);this.bytes=bytes;}
  }

  // A practice is needed while its mandate is open, its publication is in force or some of its work is unfinished.
  // Without a reservation nothing names the bundle: its last CHECK counts for the longest life of a mandate,
  // and the whole source is looked at. Rows of the previous version are always in this case.
  private static final String UNNEEDED="""
       not exists(select 1 from ouf_ingestion.periodic_reservation r
        where r.tenant_id=p.tenant and r.source_id=p.source_id and (p.practice='' or r.preflight_name=p.practice)
          and r.conflict_hash is null and not r.observed_disabled
          and (coalesce(r.csv_renewal_until,r.expires_at)>clock_timestamp()
            or r.csv_activated_at is not null or r.observed_publication is not null))
      and (exists(select 1 from ouf_ingestion.periodic_reservation r where r.preflight_name=p.practice)
        or p.used_at<=clock_timestamp()-interval '24 hours'
          and not exists(select 1 from ouf_ingestion.ing_schedule s
            where s.tenant_id=p.tenant and s.source_id=p.source_id and s.publication_enabled and s.state<>'DISABLED'))
      and not exists(select 1 from ouf_ingestion.ing_run n where n.tenant_id=p.tenant and n.source_id=p.source_id
        and n.state not in ('SUCCEEDED','COMPLETED_WITH_WARNINGS','FAILED','ABORTED'))
      and not exists(select 1 from ouf_ingestion.codelist_work w
        where w.tenant=p.tenant and w.source_id=p.source_id and w.finished_at is null)
      """;

  // Nothing complete to keep: the wait is still open, or every CHECK was refused.
  private static final String EMPTY="""
      (p.waiting_since is not null or not exists(select 1 from ouf_ingestion.codelist_reference r
        where r.tenant=p.tenant and r.source_id=p.source_id and r.practice=p.practice))
      """;

  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final String tenant;
  private final long limit;
  CodelistStorage(JdbcTemplate db,TransactionTemplate tx,String tenant,long limit){
    this.db=db;this.tx=tx;this.tenant=tenant;this.limit=limit;
  }
  private void lock(){
    db.queryForList("select pg_advisory_xact_lock(hashtextextended(?,0))",h(arr().add(tenant).add("artifact")));
  }

  void open(Practice p){
    db.update("""
        insert into ouf_ingestion.codelist_practice(tenant,source_id,practice,scope) values(?,?,?,cast(? as jsonb))
        on conflict(tenant,source_id,practice) do update set used_at=clock_timestamp(),yielding=false
        """,tenant,p.source,p.name,p.scope.toString());
  }
  void ready(Practice p){
    db.update("""
        update ouf_ingestion.codelist_practice set waiting_since=null,waiting_bytes=null,waiting_limit=null,attempts=0,yielding=false
        where tenant=? and source_id=? and practice=? and waiting_since is not null
        """,tenant,p.source,p.name);
  }

  /** What this source already obtained for another bundle is also of this one. Nothing comes from another source. */
  void hold(Practice p,Collection<String> digests){
    tx.executeWithoutResult(status->{
      lock();
      db.update("""
          insert into ouf_ingestion.codelist_reference(tenant,source_id,practice,digest,available,installed_at)
          select r.tenant,r.source_id,p.practice,r.digest,bool_and(r.available),min(r.installed_at)
          from ouf_ingestion.codelist_reference r
          join ouf_ingestion.codelist_practice p on p.tenant=r.tenant and p.source_id=r.source_id and p.practice=?
          where r.tenant=? and r.source_id=? and r.digest=any(string_to_array(?,','))
          group by r.tenant,r.source_id,p.practice,r.digest on conflict do nothing
          """,p.name,tenant,p.source,String.join(",",digests));
    });
  }
  /**
   * The contents named by a manifest that this source has obtained: what the Ente already has of them is also of this
   * practice. Returns those to ask for, missing or damaged. Here nobody reads a content: its digest is that of the
   * stored bytes and the database compares them. Who compiles an index checks everything else, once.
   */
  Set<String> adopt(Practice p,Collection<String> digests){
    String all=String.join(",",digests);
    tx.executeWithoutResult(status->{
      lock();
      enter(p);
      db.update("""
          insert into ouf_ingestion.codelist_reference(tenant,source_id,practice,digest,available,installed_at)
          select c.tenant,?,?,c.digest,coalesce(bool_and(r.available) filter(where r.source_id=?),true),
            coalesce(min(r.installed_at) filter(where r.source_id=?),clock_timestamp())
          from ouf_ingestion.codelist_content c
          join ouf_ingestion.codelist_reference r on r.tenant=c.tenant and r.digest=c.digest
          where c.tenant=? and c.digest=any(string_to_array(?,','))
          group by c.tenant,c.digest having bool_or(r.available or r.source_id=?) on conflict do nothing
          """,p.source,p.name,p.source,p.source,tenant,all,p.source);
    });
    var missing=new LinkedHashSet<>(digests);
    db.query("""
        select r.digest,r.available,r.digest='sha256:'||encode(sha256(c.content),'hex') from ouf_ingestion.codelist_reference r
        join ouf_ingestion.codelist_content c on c.tenant=r.tenant and c.digest=r.digest
        where r.tenant=? and r.source_id=? and r.practice=? and r.digest=any(string_to_array(?,','))
        """,rs->{
          if(!rs.getBoolean(2))throw new LotRuntime.Transient(null);
          if(rs.getBoolean(3))missing.remove(rs.getString(1));
        },tenant,p.source,p.name,all);
    return missing;
  }
  // The practice may have been released since its CHECK began.
  private void enter(Practice p){
    db.update("""
        insert into ouf_ingestion.codelist_practice(tenant,source_id,practice,scope) values(?,?,?,cast(? as jsonb))
        on conflict do nothing
        """,tenant,p.source,p.name,p.scope.toString());
  }
  Optional<JsonNode> cached(Practice p,String digest){
    return db.query("""
        select c.content,r.available from ouf_ingestion.codelist_reference r
        join ouf_ingestion.codelist_content c on c.tenant=r.tenant and c.digest=r.digest
        where r.tenant=? and r.source_id=? and r.practice=? and r.digest=?
        """,(rs,i)->{
          if(!rs.getBoolean(2))throw new LotRuntime.Transient(null);
          return intact(rs.getBytes(1),digest);
        },tenant,p.source,p.name,digest).stream().findFirst();
  }
  Optional<JsonNode> sound(Practice p,String digest){
    try{return cached(p,digest);}
    catch(IllegalArgumentException corrupt){return Optional.empty();}
  }
  private static JsonNode intact(byte[] bytes,String digest){
    var content=parse(bytes);
    require(digest.equals(h(content)));
    return content;
  }

  void install(Practice p,String digest,JsonNode content){
    try{tx.executeWithoutResult(status->put(p,digest,content,false));}
    catch(Full full){throw waiting(p,full);}
  }
  /** Inside the transaction of the caller, which must record Full after its rollback. */
  void put(Practice p,String digest,JsonNode content,boolean repair){
    require(digest.equals(h(content)));
    var bytes=canonical(content);
    lock();
    if(!repair && cached(p,digest).isPresent())return;
    var same=db.query("select content=? from ouf_ingestion.codelist_content where tenant=? and digest=?",
        (rs,i)->rs.getBoolean(1),bytes,tenant,digest);
    if(!same.contains(true)){
      room(p,digest,bytes.length);
      // Damaged bytes are replaced, for every source, only with the verified bytes of that same digest.
      db.update("""
          insert into ouf_ingestion.codelist_content(tenant,digest,content) values(?,?,?)
          on conflict(tenant,digest) do update set content=excluded.content
          """,tenant,digest,bytes);
    }
    enter(p);
    db.update("""
        insert into ouf_ingestion.codelist_reference(tenant,source_id,practice,digest,available) values(?,?,?,?,true)
        on conflict do nothing
        """,tenant,p.source,p.name,digest);
  }

  private record Unused(String digest,long bytes,OffsetDateTime used){}
  // Whole groups of the same last use, the oldest first: an index leaves together with its pages.
  private void room(Practice p,String digest,long bytes){
    long used=db.queryForObject("""
        select coalesce(sum(octet_length(content)),0) from ouf_ingestion.codelist_content where tenant=? and digest<>?
        """,Long.class,tenant,digest);
    if(CodelistRecoveryRepository.admits(used,bytes,limit))return;
    var unused=db.query("""
        with given as materialized (
          select p.source_id,p.practice,p.used_at from ouf_ingestion.codelist_practice p
          where p.tenant=? and not (p.source_id=? and p.practice=?) and (p.yielding or
        """+UNNEEDED+"""
          ))
        select r.digest,(select octet_length(c.content) from ouf_ingestion.codelist_content c
            where c.tenant=r.tenant and c.digest=r.digest),max(g.used_at)
        from ouf_ingestion.codelist_reference r left join given g on g.source_id=r.source_id and g.practice=r.practice
        where r.tenant=? and r.digest<>? group by r.tenant,r.digest having bool_and(g.practice is not null)
        order by 3,1
        """,(rs,i)->new Unused(rs.getString(1),rs.getLong(2),rs.getObject(3,OffsetDateTime.class)),
        tenant,p.source,p.name,tenant,digest);
    var leaving=new ArrayList<String>();
    OffsetDateTime last=null;
    for(var content:unused){
      if(CodelistRecoveryRepository.admits(used,bytes,limit) && !content.used.equals(last))break;
      leaving.add(content.digest);
      used-=content.bytes;
      last=content.used;
    }
    if(!CodelistRecoveryRepository.admits(used,bytes,limit))throw new Full(bytes);
    String digests=String.join(",",leaving);
    db.update("delete from ouf_ingestion.codelist_reference where tenant=? and digest=any(string_to_array(?,','))",tenant,digests);
    db.update("delete from ouf_ingestion.codelist_content where tenant=? and digest=any(string_to_array(?,','))",tenant,digests);
    // Who still waits keeps its row: the incident is not closed by losing what it had read.
    db.update("""
        delete from ouf_ingestion.codelist_practice p where p.tenant=? and p.waiting_since is null
          and not (p.source_id=? and p.practice=?) and not exists(select 1 from ouf_ingestion.codelist_reference r
            where r.tenant=p.tenant and r.source_id=p.source_id and r.practice=p.practice) and
        """+UNNEEDED,tenant,p.source,p.name);
    LOG.info("ING_CODELIST_STORAGE_EVICTED contents={}",leaving.size());
  }

  /** After the rollback of the refused installation. */
  LotRuntime.Transient waiting(Practice p,Full full){
    var state=db.queryForObject("""
        insert into ouf_ingestion.codelist_practice as p
          (tenant,source_id,practice,scope,waiting_since,waiting_bytes,waiting_limit,attempts,yielding)
        values(?,?,?,cast(? as jsonb),clock_timestamp(),?,?,1,true)
        on conflict(tenant,source_id,practice) do update set waiting_since=coalesce(p.waiting_since,clock_timestamp()),
          waiting_bytes=excluded.waiting_bytes,waiting_limit=excluded.waiting_limit,
          attempts=p.attempts+case when p.yielding then 0 else 1 end,yielding=true
        returning attempts
        """,Long.class,tenant,p.source,p.name,p.scope.toString(),full.bytes,limit);
    LOG.warn("{} attempt={} requestedBytes={} limitBytes={}",FULL,state,full.bytes,limit);
    return new LotRuntime.Transient(Duration.ofSeconds(LotRetry.delay((int)Math.min(state,RetryPolicy.ATTEMPTS),null)),full);
  }

  void release(Practice p){release(p.source,p.name,"");}
  private void release(String source,String name,String condition){
    tx.executeWithoutResult(status->{
      lock();
      // Only the references about to disappear can leave orphans. Avoid a tenant scan per withdrawal.
      String digests=db.queryForObject("""
          select string_agg(digest,',') from ouf_ingestion.codelist_reference
          where tenant=? and source_id=? and practice=?
          """,String.class,tenant,source,name);
      if(db.update("delete from ouf_ingestion.codelist_practice p where p.tenant=? and p.source_id=? and p.practice=?"+condition,
          tenant,source,name)==0 || digests==null)return;
      db.update("""
          delete from ouf_ingestion.codelist_content c where c.tenant=? and c.digest=any(string_to_array(?,',')) and not exists(
            select 1 from ouf_ingestion.codelist_reference r where r.tenant=c.tenant and r.digest=c.digest)
          """,tenant,digests);
    });
  }

  private record Held(String source,String name,String scope,boolean abandoned){}
  /** One snapshot of the vetoes for the whole sweep. Only one page of practices is resident. */
  void sweep(Predicate<JsonNode> withdrawn){
    String source="",name="";
    int deferred=0;
    while(true){
      var held=db.query("""
          select p.source_id,p.practice,p.scope::text,
          """+EMPTY+" and "+UNNEEDED+"""
          from ouf_ingestion.codelist_practice p where p.tenant=? and (p.source_id,p.practice)>(?,?)
          order by p.source_id,p.practice limit 1000
          """,(rs,i)->new Held(rs.getString(1),rs.getString(2),rs.getString(3),rs.getBoolean(4)),tenant,source,name);
      for(var one:held){
        source=one.source;
        name=one.name;
        try{
          boolean gone=name.isEmpty()?legacyWithdrawn(source,withdrawn)
              :withdrawn.test(parse(one.scope.getBytes(StandardCharsets.UTF_8)));
          if(gone)release(source,name,"");
          // A CHECK may have started again meanwhile. Recheck under the lock.
          else if(one.abandoned)release(source,name," and "+EMPTY+" and "+UNNEEDED);
        }catch(RuntimeException unavailable){
          // Keep this practice intact for the next sweep. Other practices have independent locks.
          deferred++;
        }
      }
      if(held.size()<1000){
        if(deferred>0)org.slf4j.LoggerFactory.getLogger(CodelistStorage.class)
            .warn("ING_CODELIST_PRACTICES_DEFERRED count={}",deferred);
        return;
      }
    }
  }

  // Old practices name only the source. Keep them until every reservation has a veto.
  private boolean legacyWithdrawn(String source,Predicate<JsonNode> withdrawn){
    String after="";
    while(true){
      var rows=db.query("""
          select preflight_name,(preflight_json->'scope')::text from ouf_ingestion.periodic_reservation
          where tenant_id=? and source_id=? and preflight_name>? order by preflight_name limit 1000
          """,(rs,i)->new Held(source,rs.getString(1),rs.getString(2),false),tenant,source,after);
      for(var row:rows){
        if(row.scope==null || !withdrawn.test(parse(row.scope.getBytes(StandardCharsets.UTF_8))))return false;
        after=row.name;
      }
      if(rows.size()<1000)return !after.isEmpty();
    }
  }
}
