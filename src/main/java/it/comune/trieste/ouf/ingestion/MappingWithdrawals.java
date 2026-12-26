package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.function.Function;
import org.slf4j.*;

/**
 * Recipient inbox. An ACK proves durable reception, never permission to use a stream.
 *
 * <pre>
 * An event that this version cannot read, whatever wrote it, is never a yes and never a no:
 * found --> CLOSES its source --> the owner sends a readable positive decision --> no longer closes
 * found, but nothing says which source it concerns --> recorded only: the others go on
 * either one --> the same event arrives readable, or this version learns to read it --> forgotten
 * </pre>
 *
 * Every reader goes through Inbox, so that one event never decides for the other sources.
 */
final class MappingWithdrawals {
  static final class Collision extends IllegalArgumentException {}
  /** The source waits for a decision that can be read. It resumes by itself. */
  static final class Unreadable extends RuntimeException {
    Unreadable(){super("ING_DECISION_UNREADABLE",null,false,false);}
  }
  private static final Logger LOG=LoggerFactory.getLogger(MappingWithdrawals.class);
  private static final List<String> OWNERS=List.of("ONBOARDING","AUTHORIZATION");
  private final LotJournal store;
  private final Clock clock;
  private static final String ROLE="INGESTION_RUNTIME";
  private final String tenant;

  MappingWithdrawals(LotJournal store,Clock clock,String tenant,String reader,String udp){
    require(!tenant.isBlank() && !reader.isBlank() && !udp.isBlank() && !reader.equals(udp));
    this.store=store;this.clock=clock;this.tenant=tenant;
  }
  private static String source(JsonNode e){
    return h(arr().add(str(e,"tenant")).add(str(e,"sourceId")));
  }
  private boolean legacyBlocked(JsonNode root,JsonNode scope){
    return root.path("legacyBlocked").has(h(arr().add("V61").add(tenant).add(str(scope,"sourceId"))).substring(7));
  }
  private static String uuid(JsonNode e,String field){
    String id=str(e,field);
    require(UUID.fromString(id).toString().equals(id));
    return id;
  }
  private static String roleOf(JsonNode e){
    String scope=str(e,"scope"),bundle=str(e,"bundleRef");
    if("ONBOARDING".equals(str(e,"producer"))){
      require("PUBLISH".equals(str(e,"operation")) && scope.equals("PUBLISH:"+bundle));
      return ROLE;
    }
    var parts=parse(scope.getBytes(StandardCharsets.UTF_8));
    require("AUTHORIZATION".equals(str(e,"producer")) && "MAPPING_READ".equals(str(e,"operation"))
        && parts.isArray() && parts.size()==3 && parts.get(0).equals(e.required("operation"))
        && parts.get(1).equals(e.required("bundleRef")) && Set.of(ROLE,"UDP").contains(parts.get(2).asText())
        && parts.get(2).isTextual());
    return parts.get(2).textValue();
  }
  // Sequence identity is independent of the wire spelling. Keep the received bytes in the hash.
  private static String stream(JsonNode event){
    return event.has("producer")?stream(str(event,"producer"),str(event,"bundleRef"),roleOf(event)):"V61";
  }
  private static String stream(String producer,String bundle,String role){
    return arr().add(producer).add(bundle).add(role).toString();
  }
  private static void validate(JsonNode e,String owner,boolean decision){
    require(e.isObject() && e.size()==(decision?16:7) && LotFeed.position(e.required("sequence"))>0);
    uuid(e,"version");
    str(e,"bundleRef");
    Instant at=Instant.parse(str(e,"effectiveAt"));
    if(!decision){require("ONBOARDING".equals(owner));return;}
    require(owner.equals(str(e,"producer")) && e.path("allowed").isBoolean()
        && LotFeed.position(e.required("authorityVersion"))>0 && LotFeed.position(e.required("configRevision"))>0);
    LotFeed.position(e.required("withdrawalHead"));
    str(e,"decisionRef");
    roleOf(e);
    Instant until=Instant.parse(str(e,"freshUntil"));
    if(e.path("allowed").booleanValue())require(until.isAfter(at) && !until.isAfter(at.plusSeconds(86400)));
  }
  private static boolean readable(String tenant,String owner,String id,JsonNode e){
    try{
      require(id.equals(uuid(e,"eventId")) && tenant.equals(str(e,"tenant")));
      str(e,"sourceId");
      validate(e,owner,e.has("producer"));
      return true;
    }catch(RuntimeException other){return false;}
  }

  /** One reading of the inbox, under its lock. The events are only those that can be read. */
  private static final class Inbox {
    /** An event that cannot be read. Its fields say at most whom it concerns, never what was decided. */
    private record Unknown(String owner,JsonNode event,ObjectNode mark){
      String text(String field){
        var value=event.path(field).textValue();
        return value==null || value.isBlank()?null:value;
      }
      /** A decision, not a withdrawal: those have their own count, carried by every decision. */
      boolean placed(){return event.has("producer") && sequence()>0;}
      long sequence(){
        var value=event.path("sequence");
        return value.isIntegralNumber() && value.canConvertToLong()?value.longValue():0;
      }
    }
    final ObjectNode root;
    private final String tenant;
    private final Map<String,List<JsonNode>> events=new HashMap<>();
    private final List<Unknown> unknown=new ArrayList<>();
    private final List<Unknown> fresh=new ArrayList<>();

    Inbox(ObjectNode root,String tenant,Instant now){
      this.root=root;
      this.tenant=tenant;
      for(String owner:OWNERS){
        var known=new ArrayList<JsonNode>();
        var marks=root.path("unreadable").path(owner);
        var left=new HashSet<String>();
        marks.fieldNames().forEachRemaining(left::add);
        for(var entry:root.path(owner).properties()){
          if(readable(tenant,owner,entry.getKey(),entry.getValue())){
            known.add(entry.getValue());
            continue;
          }
          boolean first=!left.remove(entry.getKey());
          var mark=root.withObject("/unreadable").withObject("/"+owner).withObject("/"+entry.getKey().replace("~","~0").replace("/","~1"));
          var found=new Unknown(owner,entry.getValue(),mark);
          unknown.add(found);
          if(!first)continue;
          mark.put("since",now.toString());
          fresh.add(found);
        }
        for(String id:left)((ObjectNode)marks).remove(id);
        events.put(owner,known);
      }
    }
    /** After the first sighting is saved: neither a restart nor another replica repeats the warning. */
    void report(){
      for(var found:fresh){
        String source=source(found);
        LOG.atError().addKeyValue("event",source==null?"ING_DECISION_SOURCE_UNKNOWN":"ING_DECISION_UNREADABLE")
            .addKeyValue("owner",found.owner).addKeyValue("eventId",found.event.path("eventId").asText()).addKeyValue("sourceId",source)
            .log(source==null?"A decision cannot be read and names no source: no source is closed"
                :"A decision cannot be read: its source waits for a readable one, the others go on");
      }
    }
    List<JsonNode> events(String owner){return events.get(owner);}
    JsonNode event(String owner,String id){
      var saved=root.path(owner).path(id);
      return readable(tenant,owner,id,saved)?saved:com.fasterxml.jackson.databind.node.MissingNode.getInstance();
    }
    /** Null when nobody can say it. An event without its tenant can only be for the one of this inbox. */
    private String source(Unknown found){
      String other=found.text("tenant");
      return other==null || other.equals(tenant)?found.text("sourceId"):null;
    }
    private boolean closes(Unknown found,JsonNode scope){
      if(!scope.path("tenant").asText().equals(tenant) || !scope.path("sourceId").asText().equals(source(found)))return false;
      String about=found.text("bundleRef"),bundle=scope.path("bundleRef").asText();
      if(about!=null && !about.equals(bundle))return !found.mark.path("followed").asBoolean();
      // Its place in the stream says which decision is missing: only the one that takes it can say what it was.
      if(about!=null && found.placed())return events(found.owner).stream().noneMatch(e->positive(e,scope)
          && e.path("bundleRef").asText().equals(bundle) && e.path("sequence").longValue()==found.sequence());
      return !found.mark.path("answered").has(bundle);
    }
    private static boolean positive(JsonNode e,JsonNode scope){
      return about(e,scope) && e.has("producer") && e.path("allowed").booleanValue() && ROLE.equals(roleOf(e));
    }
    boolean closed(JsonNode scope){return unknown.stream().anyMatch(found->closes(found,scope));}
    /** After every readable refusal has had its say: a withdrawal counts even beside an unreadable decision. */
    void open(JsonNode scope){if(closed(scope))throw new Unreadable();}
    /** The unreadable ones leave no gap in the other streams of their source. */
    void fill(Streams streams,JsonNode scope,String except){
      for(var found:unknown){
        String about=found.text("bundleRef");
        if(about==null || about.equals(except) || !found.placed() || !scope.path("sourceId").asText().equals(source(found)))continue;
        for(String role:List.of(ROLE,"UDP"))streams.occupied(stream(found.owner,about,role),found.sequence());
      }
    }
    /** Whether a decision for this scope may be among the unreadable ones. */
    boolean perhaps(JsonNode scope){
      return unknown.stream().anyMatch(found->closes(found,scope)
          && (found.text("bundleRef")==null || found.text("bundleRef").equals(scope.path("bundleRef").asText())));
    }
    /** What a decision just received, and readable, changes for the unreadable ones of its owner and source. */
    void received(String owner,JsonNode decision){
      if(!positive(decision,decision))return;
      for(var found:unknown){
        if(!found.owner.equals(owner) || !str(decision,"sourceId").equals(source(found)))continue;
        found.mark.put("followed",true);
        // Of an unknown scope or place, only a decision taken after it was found is surely a later one.
        if(Instant.parse(str(decision,"effectiveAt")).isAfter(Instant.parse(str(found.mark,"since"))))
          found.mark.withObject("/answered").put(str(decision,"bundleRef"),true);
      }
    }
  }
  /** The numbers seen in each stream. Without gaps they are as many as the last one. */
  private static final class Streams {
    private final Map<String,TreeSet<Long>> seen=new HashMap<>();
    void add(String stream,long sequence){seen.computeIfAbsent(stream,k->new TreeSet<>()).add(sequence);}
    void occupied(String stream,long sequence){
      var known=seen.get(stream);
      if(known!=null && sequence<known.last())known.add(sequence);
    }
    boolean complete(){return seen.values().stream().allMatch(known->known.last()==known.size());}
    int count(String stream){return seen.containsKey(stream)?seen.get(stream).size():0;}
  }
  private static boolean about(JsonNode event,JsonNode scope){
    return event.path("sourceId").equals(scope.path("sourceId")) && event.path("tenant").equals(scope.path("tenant"));
  }
  private <T> T read(Function<Inbox,T> action){
    var seen=new Inbox[1];
    try{
      T result=store.inbox(root->action.apply(seen[0]=new Inbox(root,tenant,clock.instant())));
      seen[0].report();
      return result;
    }catch(RuntimeException refused){
      // A refusal saves nothing, but what was found stays recorded.
      if(seen[0]!=null && !seen[0].fresh.isEmpty()){
        try{store.inbox(root->new Inbox(root,tenant,clock.instant())).report();}
        catch(RuntimeException later){refused.addSuppressed(later);} // The next reading finds it again.
      }
      throw refused;
    }
  }
  /** For who reads the evidence of a source on its own. */
  void open(JsonNode scope){
    read(inbox->{
      inbox.open(scope);
      return null;
    });
  }

  JsonNode receive(JsonNode event,String key){return exchange("ONBOARDING",false,false,event,key);}
  JsonNode saved(String owner,JsonNode body){
    return read(inbox->inbox.event(owner,uuid(body,"eventId")).deepCopy());
  }
  JsonNode exchange(String owner,boolean decision,boolean lookup,JsonNode body,String key){
    return exchange(owner,decision,lookup,body,key,null);
  }
  JsonNode exchange(String owner,boolean decision,boolean lookup,JsonNode body,String key,JsonNode observed){
    return exchange(owner,decision,lookup,body,key,observed,()->{});
  }
  JsonNode exchange(String owner,boolean decision,boolean lookup,JsonNode body,String key,JsonNode observed,Runnable authorize){
    String id=uuid(body,"eventId"),src=source(body);
    require(id.equals(key) && tenant.equals(str(body,"tenant")) && Set.of("ONBOARDING","AUTHORIZATION").contains(owner));
    if(lookup)require(body.isObject() && body.size()==4 && str(body,"bodyHash").matches("sha256:[0-9a-f]{64}"));
    else validate(body,owner,decision);
    String hash=lookup?str(body,"bodyHash"):h(body);
    JsonNode reply=read(inbox->{
      var root=inbox.root;
      authorize.run();
      var events=root.withObject("/"+owner);
      var conflicts=root.withObject("/conflicts");
      // Resolve SQL ownership outside the inbox lock, then compare under it.
      if(observed!=null && !observed.equals(inbox.event(owner,id)))throw new LotRuntime.Transient(null);
      var unread=inbox.event(owner,id).isMissingNode()?events.get(id):null;
      if(unread!=null){
        // The same event in a form that can be read takes its place. It cannot move to another source.
        String known=unread.path("sourceId").textValue();
        if(known!=null && !known.equals(str(body,"sourceId")))throw new Collision();
        if(hash.equals(h(unread)))return receipt(id,hash,true);
        if(lookup){
          authorize.run();
          return absent(id,hash);
        }
      }
      var saved=unread==null?events.get(id):null;
      if(saved!=null && (!hash.equals(h(saved)) || !source(saved).equals(src) || decision!=saved.has("producer"))){
        conflicts.put(src,hash).put(source(saved),h(saved));
        root.withObject("/collisions").set(hash,body.deepCopy());
        return null;
      }
      if(lookup && (conflicts.has(src) || legacyBlocked(root,body)))return null;
      if(saved==null && lookup){
        // A missing event in an incomplete stream is not evidence of absence.
        var streams=new Streams();
        long withdrawalHead=0;
        for(String producer:OWNERS){
          for(var prior:inbox.events(producer)){
            if(!source(prior).equals(src))continue;
            streams.add(stream(prior),LotFeed.position(prior.required("sequence")));
            withdrawalHead=Math.max(withdrawalHead,prior.path("withdrawalHead").asLong());
          }
        }
        inbox.fill(streams,body,null);
        require(streams.complete() && streams.count("V61")>=withdrawalHead);
        authorize.run();
        return absent(id,hash);
      }
      if(saved==null){
        String target=stream(body);
        for(var prior:inbox.events(owner)){
          if(!source(prior).equals(src) || !target.equals(stream(prior)))continue;
          int order=Long.compare(body.path("sequence").longValue(),prior.path("sequence").longValue());
          if(order==0 || decision && (order!=Long.compare(body.path("authorityVersion").longValue(),
              prior.path("authorityVersion").longValue()) || order*Long.compare(body.path("withdrawalHead").longValue(),
              prior.path("withdrawalHead").longValue())<0)){
            authorize.run();
            conflicts.put(src,hash);
            root.withObject("/collisions").set(hash,body.deepCopy());
            return null;
          }
        }
        authorize.run();
        if(unread!=null){
          root.withObject("/superseded").set(h(unread),unread);
          root.withObject("/unreadable").withObject("/"+owner).remove(id);
          inbox.unknown.removeIf(found->found.event==unread);
        }
        events.set(id,body.deepCopy());
        if(decision)inbox.received(owner,body);
      }
      if(conflicts.has(src) || legacyBlocked(root,body))return null;
      return receipt(id,hash,saved!=null);
    });
    if(reply==null)throw new Collision();
    return reply;
  }
  private static JsonNode absent(String id,String hash){
    return obj().put("status","ABSENT").put("eventId",id).put("bodyHash",hash);
  }
  private static JsonNode receipt(String id,String hash,boolean duplicate){
    return obj().put("eventId",id).put("bodyHash",hash).put("receiptRef","ingestion:"+hash.substring(7))
        .put("duplicate",duplicate);
  }
  void check(JsonNode scope,long expected){check(scope,expected,null);}
  /**
   * Those with a decision for this reader, with one reading of the inbox. publication() then judges each of them.
   * One that may have a decision nobody can read is among them: its admission waits, and says why.
   */
  Set<JsonNode> decided(Collection<JsonNode> scopes){
    return read(inbox->{
      var known=new HashSet<JsonNode>();
      for(String owner:OWNERS)for(var event:inbox.events(owner))
        if(event.has("producer") && ROLE.equals(roleOf(event)))known.add(bundle(event));
      var found=new HashSet<JsonNode>();
      for(var scope:scopes)if(known.contains(bundle(scope)) || inbox.perhaps(scope))found.add(scope);
      return found;
    });
  }
  private static JsonNode bundle(JsonNode e){
    return arr().add(e.path("tenant")).add(e.path("sourceId")).add(e.path("bundleRef"));
  }
  // The first PUBLISH triggers preparation. Reader consent is required at projection.
  Optional<UUID> publication(CsvPublication csv){
    var scope=csv.proof().scope();
    return read(inbox->{
      UUID publication=null;
      for(String owner:OWNERS){
        for(var event:inbox.events(owner)){
          if(!event.has("producer") || !about(event,scope)
              || !event.required("bundleRef").equals(scope.required("bundleRef"))
              || !ROLE.equals(roleOf(event)))continue;
          require(event.path("allowed").booleanValue()
              && event.required("configRevision").equals(csv.binding().required("configRevision"))
              && event.required("version").equals(csv.binding().at("/fileProof/onboardingVersionId")));
          if(event.required("sequence").asLong()!=1)continue;
          if("ONBOARDING".equals(owner))publication=PeriodicAssent.id(event,"eventId");
        }
      }
      inbox.open(scope);
      return Optional.ofNullable(publication);
    });
  }
  enum Evidence { HISTORY, LIVE }
  // HISTORY is restricted to late periodic replies. It has no publication callback.
  void check(JsonNode scope,long expected,JsonNode grant,Evidence evidence){
    if(evidence==Evidence.HISTORY)
      require(grant.has("dueAt") && grant.has("base") && !grant.has("fileProof")
          && !clock.instant().isBefore(Instant.parse(str(grant,"expiresAt"))));
    check(scope,expected,grant,grant!=null && grant.has("base"),evidence,()->{});
  }
  void check(JsonNode scope,long expected,JsonNode grant){
    check(scope,expected,grant,Evidence.LIVE);
  }
  void fencedPreflight(JsonNode scope,long expected,Runnable submit){
    check(scope,expected,null,true,Evidence.LIVE,submit);
  }
  void fenced(JsonNode grant,Runnable commit){
    check(grant.required("scope"),LotFeed.position(grant.required("withdrawalSequence")),grant,grant.has("base"),Evidence.LIVE,commit);
  }
  private void check(JsonNode scope,long expected,JsonNode grant,boolean exactHead,Evidence evidence,Runnable commit){
    String src=source(scope),bundle=str(scope,"bundleRef");
    require(tenant.equals(str(scope,"tenant")));
    read(inbox->{
      var root=inbox.root;
      require(!root.path("conflicts").has(src) && !legacyBlocked(root,scope));
      long head=expected;
      var withdrawals=new TreeMap<Long,JsonNode>();
      var streams=new HashMap<String,TreeMap<Long,JsonNode>>();
      var decisions=new Streams();
      for(String owner:OWNERS){
        for(var e:inbox.events(owner)){
          if(!about(e,scope))continue;
          long seq=LotFeed.position(e.required("sequence"));
          if(withdrawn(e,bundle))throw invalid();
          if(!e.has("producer")){
            withdrawals.put(seq,e);
            continue;
          }
          if(owner.equals("ONBOARDING"))head=Math.max(head,LotFeed.position(e.required("withdrawalHead")));
          if(!ROLE.equals(roleOf(e)))continue;
          decisions.add(stream(e),seq);
          if(!str(e,"bundleRef").equals(bundle))continue;
          head=Math.max(head,LotFeed.position(e.required("withdrawalHead")));
          var stream=streams.computeIfAbsent(owner,k->new TreeMap<>());
          stream.put(seq,e);
        }
      }
      inbox.open(scope);
      inbox.fill(decisions,scope,bundle);
      complete(decisions.complete());
      complete(withdrawals.size()>=head && (withdrawals.isEmpty() || withdrawals.lastKey()==withdrawals.size()));
      for(var stream:streams.values())complete(stream.lastKey()==stream.size());
      if(exactHead)require(withdrawals.size()==expected);
      if(grant!=null){
        if(grant.has("base") && grant.has("fileProof") && !streams.containsKey("AUTHORIZATION"))
          throw new LotRuntime.Transient(null);
        project(grant,streams,evidence);
      }
      commit.run();
      return null;
    });
  }
  // Events arrive one by one and out of order. A gap is filled by the producer, not a refusal.
  private static void complete(boolean stream){if(!stream)throw new LotRuntime.Transient(null);}
  // A withdrawal of the bundle, or a decision that denies it to this reader.
  private boolean withdrawn(JsonNode event,String bundle){
    return str(event,"bundleRef").equals(bundle) && (!event.has("producer")
        || ROLE.equals(roleOf(event)) && !event.path("allowed").booleanValue());
  }
  boolean withdrawn(JsonNode scope){
    return read(inbox->{
      for(String owner:OWNERS)for(var event:inbox.events(owner))
        if(about(event,scope) && withdrawn(event,str(scope,"bundleRef")))return true;
      return false;
    });
  }
  /** The withdrawn ones among many scopes, with one reading of the inbox. A withdrawal is never undone. */
  Set<JsonNode> withdrawn(Collection<JsonNode> scopes){
    return read(inbox->{
      var found=new HashSet<JsonNode>();
      for(String owner:OWNERS)for(var event:inbox.events(owner))for(var scope:scopes)
        if(about(event,scope) && withdrawn(event,str(scope,"bundleRef")))found.add(scope);
      return found;
    });
  }
  private void project(JsonNode grant,Map<String,TreeMap<Long,JsonNode>> streams,Evidence evidence){
    boolean historical=evidence==Evidence.HISTORY || grant.has("dueAt") && grant instanceof MappingAuthority.Reissued;
    JsonNode revision=null,version=null;
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      var events=grant.required("events").required(owner);
      var stream=streams.get(owner);
      complete(stream!=null && stream.size()>=events.size());
      // Renewals can reach the inbox before the original reply. Check every later event as well,
      // but compare the immutable grant to the prefix actually attested by its owners.
      require(events.isArray() && !events.isEmpty()
          && (historical || grant.has("base") && grant.has("fileProof") || events.size()==stream.size()));
      long head=0;
      for(int i=0;i<stream.size();i++){
        var wire=stream.get(i+1L);
        require(owner.equals(str(wire,"producer")) && ROLE.equals(roleOf(wire)) && wire.path("allowed").booleanValue()
            && LotFeed.position(wire.required("withdrawalHead"))>=head);
        if(i<events.size()){
          var event=events.get(i);
          require(grant.required("scope").equals(event.required("scope")));
          for(String k:List.of("eventId","sequence","tenant","sourceId","effectiveAt"))
            require(wire.required(k).equals(event.required(k)));
          require(wire.required("authorityVersion").equals(event.required("version"))
              && !event.path("revoked").asBoolean(true));
        }
        head=LotFeed.position(wire.required("withdrawalHead"));
        if(revision==null){revision=wire.required("configRevision");version=wire.required("version");}
        require(revision.equals(wire.required("configRevision")) && version.equals(wire.required("version")));
      }
      var last=stream.lastEntry().getValue();
      var original=historical?stream.get((long)events.size()):last;
      var until=Instant.parse(str(original,"freshUntil"));
      // Live decisions replace freshness only. Keep the history and withdrawal fence.
      if(grant instanceof MappingAuthority.Reissued proof && !clock.instant().isBefore(proof.until))
        throw new LotRuntime.Transient(null);
      require(!clock.instant().isBefore(Instant.parse(str(last,"effectiveAt")))
          && !Instant.parse(str(grant,"expiresAt")).isAfter(until)
          && LotFeed.position(grant.required("withdrawalSequence"))>=head);
      if(evidence==Evidence.LIVE && !(grant instanceof MappingAuthority.Reissued) && !clock.instant().isBefore(until))
        throw new LotRuntime.Transient(null);
    }
  }
  void binding(JsonNode scope,JsonNode doc){
    read(inbox->{
      for(var e:inbox.events("ONBOARDING")){
        if(e.has("producer") && about(e,scope) && e.required("bundleRef").equals(scope.required("bundleRef")))
          require(e.required("configRevision").equals(doc.required("configRevision"))
              && e.required("version").equals(doc.required("onboardingVersionId")));
      }
      return null;
    });
  }
}
