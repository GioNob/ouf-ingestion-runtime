package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.JSON;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import org.slf4j.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The local copy of a vertical source (D-154): the source is read once, in full and at once, then the checks work here.
 *
 * States of a copy, in api_copy:
 * DOWNLOADING  the pages arrive one after the other. Every page is checked against the approved contract before it is saved,
 *              without the fields not approved. After a stop the next page is the one after the last saved.
 * COMPLETE     the last page has arrived and the whole copy is consistent. Only now the checks begin, on these pages.
 * APPLIED      the last page has been handed to the checks. The copy is kept until it expires.
 * ABANDONED    the copy is of no use any more: its pages are deleted in the same transaction.
 *
 * none        -> DOWNLOADING  start: nothing of the previous copy is still being checked, and there is space.
 * DOWNLOADING -> DOWNLOADING  save.
 * DOWNLOADING -> COMPLETE     save, of the last page.
 * COMPLETE    -> APPLIED      applied.
 * APPLIED     -> COMPLETE     rewind: an interrupted reading by date starts again, from the copy.
 * DOWNLOADING, COMPLETE -> ABANDONED  abandon: the source no longer continues the same reading, the contract or the
 *              position are different, the authorization has been withdrawn. The next reading starts another copy.
 * DOWNLOADING -> ABANDONED    INCONSISTENT, SPACE or TOO_LARGE: discard in the save transaction, before retry.
 * SPACE       -> new download once the observed minimum fits. No pages or active reservation while waiting.
 * TOO_LARGE   -> new download for a new publication/position or sufficient capacity. Only check locally until then.
 * APPLIED     -> purged       expire, room: expired, or the space is needed. The row stays as evidence for as long again.
 *
 * The caller holds the lease of the scope. The position of the source is not here and a copy never moves it.
 */
final class VerticalCopy {
  private static final Logger LOG=LoggerFactory.getLogger(VerticalCopy.class);
  record Settings(boolean enabled,long maxBytes,long reserveBytes,Duration retention){}
  record Copy(UUID id,boolean complete,String mode,String contract,String start,Instant since,int limit,
      String snapshotId,String snapshotAt,String next,int pages,long stored,long reserved){}
  enum Saved { MORE, COMPLETE, INCONSISTENT, NO_SPACE, TOO_LARGE }

  // Pages still being checked need their body. An open schema notice compares the next reading with the previous one.
  private static final String REMOVABLE="""
      x.purged_at is null and x.state='APPLIED'
        and not exists(select 1 from ouf_ingestion.api_page p where p.copy_id=x.copy_id and not p.cancelled and p.confirmed_at is null)
        and not exists(select 1 from ouf_ingestion.api_cursor c where c.scope_id=x.scope_id and c.notice_id is not null)
      """;
  // Closed by its owner. A publication whose check is only late keeps its state, and its copy.
  private static final String WITHDRAWN="""
      exists(select 1 from ouf_ingestion.ing_schedule s
        where s.tenant_id=c.tenant_id and s.source_id=c.source_id and s.state='DISABLED' and not s.publication_enabled)
      """;
  private final JdbcClient db;
  private final ObjectMapper json;
  VerticalCopy(JdbcClient db,ObjectMapper json){this.db=db;this.json=json;}

  Optional<Copy> open(UUID scope){
    return db.sql("""
        select copy_id,state,mode,contract_sha256,start_cursor,changed_since,page_limit,snapshot_id,snapshot_at,next_cursor,
          page_count,stored_bytes,reserved_bytes
        from ouf_ingestion.api_copy where scope_id=:s and state in ('DOWNLOADING','COMPLETE')
        """).param("s",scope).query((rs,n)->{
          var since=rs.getObject(6,OffsetDateTime.class);
          return new Copy(rs.getObject(1,UUID.class),"COMPLETE".equals(rs.getString(2)),rs.getString(3),rs.getString(4),
              rs.getString(5),since==null?null:since.toInstant(),rs.getInt(7),rs.getString(8),rs.getString(9),rs.getString(10),
              rs.getInt(11),rs.getLong(12),rs.getLong(13));
        }).optional();
  }

  // A new run or a restart is not a new reading. Do not fetch a known impossible prefix again.
  boolean tooLarge(UUID scope,UUID run,String publication,String contract,String mode,String from,Instant since,int limit,long max){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.api_copy x
          join ouf_ingestion.ing_run prior_run on prior_run.run_id=x.started_run
          join ouf_ingestion.ing_run current_run on current_run.run_id=:run
          where x.scope_id=:s and x.reason='TOO_LARGE'
          and prior_run.publication_id is not distinct from current_run.publication_id
          and x.publication_ref=:pub and x.contract_sha256=:contract and x.mode=:m and x.page_limit=:limit
          and x.start_cursor is not distinct from cast(:from as text)
          and x.changed_since is not distinct from cast(:since as timestamptz) and x.reserved_bytes>:max)
        """).param("s",scope).param("run",run).param("pub",publication).param("contract",contract).param("m",mode)
        .param("limit",limit).param("from",from).param("since",since==null?null:since.toString()).param("max",max)
        .query(Boolean.class).single();
  }

  /** Size of the previous reading is a hint. A competing download must first fit its entire known prefix. */
  boolean start(UUID scope,UUID run,String publication,String contract,Set<String> fields,String mode,String from,
      Instant since,int limit,Settings settings){
    long previous=db.sql("""
        select coalesce((select case when reason in ('SPACE','TOO_LARGE') then reserved_bytes else stored_bytes end
          from ouf_ingestion.api_copy where scope_id=:s and mode=:m
            and (completed_at is not null or reason in ('SPACE','TOO_LARGE') and publication_ref=:pub and contract_sha256=:contract)
          order by started_at desc limit 1),0)
        """).param("s",scope).param("m",mode).param("pub",publication).param("contract",contract).query(Long.class).single();
    long expected=Math.max(settings.reserveBytes,previous>settings.maxBytes?0:previous);
    if(!room(null,expected,settings))return false;
    // Retire the capacity veto only with admission of the replacement, under the same scope fence.
    db.sql("update ouf_ingestion.api_copy set reason='TOO_LARGE_REPLACED' where scope_id=:s and mode=:m and reason='TOO_LARGE'")
        .param("s",scope).param("m",mode).update();
    db.sql("""
        insert into ouf_ingestion.api_copy(copy_id,scope_id,started_run,publication_ref,state,contract_sha256,approved_fields,mode,
          start_cursor,changed_since,page_limit,next_cursor,reserved_bytes)
        values(:id,:s,:r,:pub,'DOWNLOADING',:contract,cast(:fields as jsonb),:m,:from,cast(:since as timestamptz),:limit,:from,:reserved)
        """).param("id",UUID.randomUUID()).param("s",scope).param("r",run).param("pub",publication).param("contract",contract)
        .param("fields",fields==null?null:text(fields)).param("m",mode).param("from",from)
        .param("since",since==null?null:since.toString()).param("limit",limit).param("reserved",expected).update();
    return true;
  }

  // A lower limit may already rule out the prefix saved by another instance.
  void oversized(Copy copy){
    discard(copy,"TOO_LARGE",copy.stored,Saved.TOO_LARGE);
  }

  /** The page has already been checked. Next is null only at the end of a reading that has no position to continue from. */
  Saved save(Copy copy,VerticalSourceAdapter.Page page,String next,Settings settings){
    var body=page.body();
    boolean more=body.path("hasMore").booleanValue();
    String id=null,at=null;
    if("SNAPSHOT".equals(copy.mode)){
      id=VerticalSourceAdapter.required(body,"snapshotId");
      at=VerticalSourceAdapter.required(body,"snapshotAt");
      if(copy.pages>0 && (!id.equals(copy.snapshotId) || !at.equals(copy.snapshotAt)))return Saved.INCONSISTENT;
    }
    // A position already read would bring back the same pages without end.
    if(more && db.sql("select exists(select 1 from ouf_ingestion.api_copy_page where copy_id=:c and from_cursor=:next)")
        .param("c",copy.id).param("next",next).query(Boolean.class).single())return Saved.INCONSISTENT;
    byte[] content=bytes(body),proofs=bytes(page.copied().proofs());
    long stored=copy.stored+content.length+proofs.length;
    if(stored>settings.maxBytes)return discard(copy,"TOO_LARGE",stored,Saved.TOO_LARGE);
    if(stored>copy.reserved && !room(copy.id,stored,settings)){
      // Still under the allocation lock. Yield only this unchecked download. Its neighbour can now
      // grow, and the next attempt must reserve at least the prefix that would have fitted this page.
      return discard(copy,"SPACE",stored,Saved.NO_SPACE);
    }
    db.sql("""
        insert into ouf_ingestion.api_copy_page(copy_id,copy_page,from_cursor,body,proofs,rendered_schema,fields_sha256,
          schema_fields,schema_geometry)
        values(:c,:n,:from,:body,cast(:proofs as jsonb),:version,:fields,cast(:schema as jsonb),cast(:geometry as jsonb))
        """).param("c",copy.id).param("n",copy.pages+1).param("from",copy.next).param("body",content)
        .param("proofs",new String(proofs,StandardCharsets.UTF_8)).param("version",page.version()).param("fields",page.fields())
        .param("schema",text(page.schema()==null?null:page.schema().fields()))
        .param("geometry",text(page.schema()==null?null:page.schema().geometry())).update();
    if(!more && "SNAPSHOT".equals(copy.mode) && repeatedObject(copy.id))
      return discard(copy,"INCONSISTENT",stored,Saved.INCONSISTENT);
    int changed=db.sql("""
        update ouf_ingestion.api_copy set next_cursor=:next,page_count=page_count+1,item_count=item_count+:items,stored_bytes=:stored,
          reserved_bytes=greatest(reserved_bytes,:stored),snapshot_id=:id,snapshot_at=:at,changed_at=clock_timestamp()
        where copy_id=:c and state='DOWNLOADING' and page_count=:pages
        """).param("next",next).param("items",page.copied().proofs().size()).param("stored",stored).param("id",id).param("at",at)
        .param("c",copy.id).param("pages",copy.pages).update();
    if(changed!=1)throw new IllegalStateException("ING_PARTITION_LEASE_LOST");
    if(more)return Saved.MORE;
    db.sql("update ouf_ingestion.api_copy set state='COMPLETE',completed_at=clock_timestamp(),changed_at=clock_timestamp() where copy_id=:c")
        .param("c",copy.id).update();
    LOG.atInfo().addKeyValue("event","VERTICAL_COPY_COMPLETE").addKeyValue("copyId",copy.id).addKeyValue("pages",copy.pages+1)
        .addKeyValue("bytes",stored).log("Copia della fonte completa. La fonte è libera");
    return Saved.COMPLETE;
  }
  // reserved_bytes on a purged row is evidence of the required capacity. It never counts as space in use.
  private Saved discard(Copy copy,String reason,long required,Saved result){
    if(db.sql("""
        update ouf_ingestion.api_copy set state='ABANDONED',reason=:reason,reserved_bytes=:required,
          changed_at=clock_timestamp(),purged_at=clock_timestamp()
        where copy_id=:id and state='DOWNLOADING' and page_count=:pages
        """).param("id",copy.id).param("reason",reason).param("required",required)
        .param("pages",copy.pages).update()!=1)
      throw new IllegalStateException("ING_PARTITION_LEASE_LOST");
    deletePages(copy.id);
    return result;
  }

  // A snapshot has every object once, over all its pages.
  private boolean repeatedObject(UUID copy){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.api_copy_page p cross join lateral jsonb_array_elements(p.proofs) item
          where p.copy_id=:c and item->>'id' is not null group by item->>'id' having count(*)>1)
        """).param("c",copy).query(Boolean.class).single();
  }

  /** The page that begins at this position, or empty when the copy does not have it. */
  Optional<VerticalSourceAdapter.Page> page(Copy copy,String epoch,String from){
    return db.sql("""
        select p.copy_page,p.body,p.proofs::text,p.rendered_schema,p.fields_sha256,p.schema_fields::text,p.schema_geometry::text,
          x.approved_fields::text
        from ouf_ingestion.api_copy_page p join ouf_ingestion.api_copy x using(copy_id)
        where p.copy_id=:c and p.from_cursor is not distinct from cast(:from as text)
        """).param("c",copy.id).param("from",from).query((rs,n)->new VerticalSourceAdapter.Page(tree(rs.getBytes(2)),
            rs.getString(4),rs.getString(5),epoch,new VerticalSourceAdapter.Schema(tree(rs.getString(6)),tree(rs.getString(7))),null,
            copied(copy.id,rs.getInt(1),rs.getString(8),rs.getString(3),copy.limit))).optional();
  }
  static VerticalSourceAdapter.Copied copied(UUID copy,int number,String fields,String proofs,int limit){
    try{
      return new VerticalSourceAdapter.Copied(copy,number,
          fields==null?null:JSON.readValue(fields,new TypeReference<TreeSet<String>>(){}),
          proofs==null?null:JSON.readValue(proofs,new TypeReference<List<VerticalSourceAdapter.Proof>>(){}),limit);
    }catch(IOException invalid){throw VerticalSourceAdapter.badPage();}
  }

  void applied(UUID scope){
    db.sql("update ouf_ingestion.api_copy set state='APPLIED',changed_at=clock_timestamp() where scope_id=:s and state='COMPLETE'")
        .param("s",scope).update();
  }
  void rewind(UUID copy){
    db.sql("""
        update ouf_ingestion.api_copy set state='COMPLETE',changed_at=clock_timestamp()
        where copy_id=:c and state='APPLIED' and purged_at is null
        """).param("c",copy).update();
  }
  void abandon(UUID scope,String reason){
    var closed=db.sql("""
        update ouf_ingestion.api_copy set state='ABANDONED',reason=:reason,changed_at=clock_timestamp(),purged_at=clock_timestamp()
        where scope_id=:s and state in ('DOWNLOADING','COMPLETE') returning copy_id
        """).param("s",scope).param("reason",reason).query(UUID.class).list();
    for(var copy:closed){
      deletePages(copy);
      LOG.atInfo().addKeyValue("event","VERTICAL_COPY_ABANDONED").addKeyValue("copyId",copy).addKeyValue("reason",reason)
          .log("Copia della fonte cancellata");
    }
  }
  /** How many times in a row the source did not let a copy reach its end. */
  int restarts(UUID scope){
    return db.sql("""
        select count(*) from ouf_ingestion.api_copy x where x.scope_id=:s and x.state='ABANDONED'
          and x.reason in ('CURSOR_EXPIRED','INCONSISTENT') and x.started_at>coalesce(
            (select max(completed_at) from ouf_ingestion.api_copy where scope_id=:s and state='APPLIED'),'-infinity')
        """).param("s",scope).query(Integer.class).single();
  }

  /** The scopes with a copy of a source whose authorization has been withdrawn. */
  List<UUID> withdrawn(){
    return db.sql("select distinct x.scope_id from ouf_ingestion.api_copy x join ouf_ingestion.api_cursor c using(scope_id) where x.purged_at is null and "+WITHDRAWN)
        .query(UUID.class).list();
  }
  /** Without an authorization nothing of the source stays here, whatever the state of its copies. */
  void withdraw(UUID scope){
    // First the scope, as the reader does. Its publication may have been restored in the meantime.
    if(db.sql("select 1 from ouf_ingestion.api_cursor c where c.scope_id=:s and "+WITHDRAWN+" for update")
        .param("s",scope).query(Integer.class).optional().isEmpty())return;
    abandon(scope,"WITHDRAWN");
    for(var copy:db.sql("update ouf_ingestion.api_copy set purged_at=clock_timestamp() where scope_id=:s and purged_at is null returning copy_id")
        .param("s",scope).query(UUID.class).list())deletePages(copy);
  }
  int expire(Settings settings){
    int removed=0;
    for(var copy:db.sql("select x.copy_id from ouf_ingestion.api_copy x where x.changed_at+:d*interval '1 second'<=clock_timestamp() and "+REMOVABLE)
        .param("d",settings.retention.toSeconds()).query(UUID.class).list())removed+=remove(copy);
    db.sql("""
        delete from ouf_ingestion.api_copy where greatest(purged_at,changed_at)+:d*interval '1 second'<=clock_timestamp()
          and purged_at is not null and reason is distinct from 'TOO_LARGE'
        """)
        .param("d",settings.retention.toSeconds()).update();
    return removed;
  }

  // One decision at a time about the space, over all the sources. Copies already used leave it to the new ones, oldest first.
  private boolean room(UUID copy,long wanted,Settings settings){
    lock();
    if(wanted>settings.maxBytes)return false;
    if(used(copy)<=settings.maxBytes-wanted)return true;
    for(var old:db.sql("select x.copy_id from ouf_ingestion.api_copy x where "+REMOVABLE+" order by x.changed_at")
        .query(UUID.class).list()){
      if(remove(old)>0 && used(copy)<=settings.maxBytes-wanted)return true;
    }
    return false;
  }
  private void lock(){
    db.sql("select pg_advisory_xact_lock(hashtextextended('ouf_ingestion.api_copy',0))").query().listOfRows();
  }
  private long used(UUID except){
    return db.sql("""
        select coalesce(sum(case when state='DOWNLOADING' then greatest(stored_bytes,reserved_bytes) else stored_bytes end),0)
        from ouf_ingestion.api_copy where purged_at is null and copy_id is distinct from cast(:c as uuid)
        """).param("c",except).query(Long.class).single();
  }
  private int remove(UUID copy){
    int marked=db.sql("update ouf_ingestion.api_copy x set purged_at=clock_timestamp() where x.copy_id=:c and "+REMOVABLE)
        .param("c",copy).update();
    if(marked==1)deletePages(copy);
    return marked;
  }
  private void deletePages(UUID copy){
    db.sql("delete from ouf_ingestion.api_copy_page where copy_id=:c").param("c",copy).update();
  }
  private byte[] bytes(Object value){
    try{return json.writeValueAsBytes(value);}
    catch(IOException invalid){throw VerticalSourceAdapter.badPage();}
  }
  private String text(Object value){return value==null?null:new String(bytes(value),StandardCharsets.UTF_8);}
  private JsonNode tree(byte[] value){
    try{return LotSource.tree(value);}
    catch(IllegalArgumentException invalid){throw VerticalSourceAdapter.badPage();}
  }
  private JsonNode tree(String value){return value==null?null:tree(value.getBytes(StandardCharsets.UTF_8));}
}
