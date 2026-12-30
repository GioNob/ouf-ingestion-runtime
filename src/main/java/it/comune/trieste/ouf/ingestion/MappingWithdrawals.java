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
 * Every reader goes through Inbox, so that one event never decides for the other sources.
 */
final class MappingWithdrawals {
  static final String HEAD_CHANGED="ING_WITHDRAWAL_HEAD_CHANGED";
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
  private static String validate(JsonNode e,String owner,boolean decision){
    require(e.isObject() && e.size()==(decision?16:7) && LotFeed.position(e.required("sequence"))>0);
    uuid(e,"version");
    str(e,"bundleRef");
    Instant at=Instant.parse(str(e,"effectiveAt"));
    if(!decision){require("ONBOARDING".equals(owner));return null;}
    require(owner.equals(str(e,"producer")) && e.path("allowed").isBoolean()
        && LotFeed.position(e.required("authorityVersion"))>0 && LotFeed.position(e.required("configRevision"))>0);
    LotFeed.position(e.required("withdrawalHead"));
    str(e,"decisionRef");
    Instant until=Instant.parse(str(e,"freshUntil"));
    if(e.path("allowed").booleanValue())require(until.isAfter(at) && !until.isAfter(at.plusSeconds(86400)));
    return roleOf(e);
  }
  /** One snapshot under the journal lock. Only a matching readable delivery ends WAITING.
   * A readable veto takes precedence over every outstanding wait on its source. */
  private static final class Inbox {
    enum State { ABSENT, WAITING, READABLE, REFUSED }
    final ObjectNode root;
    private final String tenant;
    private final Instant now;
    private final Map<String,List<JsonNode>> events=new HashMap<>();
    private final Set<JsonNode> refused=new HashSet<>();
    private final Set<String> waiting=new HashSet<>(), unspecified=new HashSet<>();
    private final Set<JsonNode> pendingBundles=new HashSet<>();
    private final List<Runnable> warnings=new ArrayList<>();

    static State state(String tenant,String owner,String id,JsonNode event,boolean decision){
      if(event.isMissingNode())return State.ABSENT;
      try{
        require(id.equals(uuid(event,"eventId")) && tenant.equals(str(event,"tenant")));
        str(event,"sourceId");
        String role=validate(event,owner,decision);
        return !decision || ROLE.equals(role) && !event.path("allowed").booleanValue()
            ?State.REFUSED:State.READABLE;
      }catch(RuntimeException malformed){return State.WAITING;}
    }

    // Before the route was recorded, only Onboarding could send a withdrawal.
    private static boolean decision(String owner,JsonNode event,JsonNode mark){
      if(mark.path("decision").isBoolean())return mark.get("decision").booleanValue();
      return !"ONBOARDING".equals(owner) || event.has("producer") || event.has("operation")
          || event.has("allowed") || event.has("decisionRef") || event.has("authorityVersion");
    }
    private static String text(JsonNode event,String field){
      var value=event.path(field).textValue();
      return value==null || value.isBlank()?null:value;
    }
    // Even when another field is missing, a recognizable scope still binds its bundle and reader.
    private static JsonNode address(JsonNode event){
      String scope=text(event,"scope");
      if(scope!=null){
        if(scope.startsWith("PUBLISH:"))return arr().add("PUBLISH").add(scope.substring(8)).add(ROLE);
        try{
          var parts=parse(scope.getBytes(StandardCharsets.UTF_8));
          if(parts.isArray() && parts.size()==3 && "MAPPING_READ".equals(parts.path(0).textValue()))
            return parts;
        }catch(IllegalArgumentException unknown){ /* The other fields still bind the event. */ }
      }
      return arr();
    }
    private static String role(JsonNode event){
      String role=address(event).path(2).textValue();
      return ROLE.equals(role) || "UDP".equals(role)?role:null;
    }
    private static void compatible(JsonNode prior,JsonNode next,boolean wasDecision,boolean isDecision){
      if(wasDecision!=isDecision)throw new Collision();
      for(String field:List.of("tenant","sourceId","eventId","bundleRef")){
        String known=text(prior,field);
        if(known!=null && !known.equals(text(next,field)))throw new Collision();
      }
      var number=prior.path("sequence");
      if(number.isIntegralNumber() && number.canConvertToLong() && number.longValue()>0
          && number.longValue()!=next.path("sequence").longValue())throw new Collision();
      var target=address(prior);
      if(target.has(0) && !target.path(0).equals(next.path("operation")))throw new Collision();
      if(target.path(1).isTextual() && !target.path(1).asText().isBlank()
          && !target.path(1).equals(next.path("bundleRef")))throw new Collision();
      String reader=role(prior);
      if(reader!=null && !reader.equals(role(next)))throw new Collision();
    }

    Inbox(ObjectNode root,String tenant,Instant now){
      this.root=root;
      this.tenant=tenant;
      this.now=now;
      for(String owner:OWNERS){
        var known=new ArrayList<JsonNode>();
        var marks=root.path("unreadable").path(owner);
        for(var entry:root.path(owner).properties()){
          String id=entry.getKey();
          JsonNode event=entry.getValue();
          boolean decision=decision(owner,event,marks.path(id));
          var state=state(tenant,owner,id,event,decision);
          switch(state){
            case WAITING -> waitFor(owner,id,event,decision);
            case READABLE,REFUSED -> {
              if(state==State.REFUSED)refused.add(bundle(event));
              known.add(event);
              if(marks.has(id))((ObjectNode)marks).remove(id);
            }
            case ABSENT -> throw invalid();
          }
        }
        events.put(owner,known);
      }
    }

    private void waitFor(String owner,String id,JsonNode event,boolean decision){
      var marks=root.withObject("/unreadable").withObject("/"+owner);
      var mark=marks.has(id)?(ObjectNode)marks.get(id):marks.putObject(id).put("since",now.toString());
      mark.put("decision",decision);
      String other=text(event,"tenant");
      String source=other==null || tenant.equals(other)?text(event,"sourceId"):null;
      if(source!=null){
        waiting.add(source);
        String bundle=text(event,"bundleRef");
        if(bundle==null)unspecified.add(source);
        else pendingBundles.add(arr().add(tenant).add(source).add(bundle));
      }
      if(!mark.path("reported").asBoolean())warnings.add(()->{
        try{
          LOG.atError().addKeyValue("event",source==null?"ING_DECISION_SOURCE_UNKNOWN":"ING_DECISION_UNREADABLE")
              .addKeyValue("owner",owner).addKeyValue("eventId",id).addKeyValue("sourceId",source)
              .log("Cannot read an owner event");
          mark.put("reported",true);
        }catch(RuntimeException unavailable){ /* Leave the marker pending for the next read. */ }
      });
    }
    // Report before the atomic replacement. A crash may repeat a warning, never acknowledge it early.
    void report(){warnings.forEach(Runnable::run);}
    List<JsonNode> events(String owner){return events.get(owner);}
    JsonNode event(String owner,String id){
      return root.path("unreadable").path(owner).has(id)
          ?com.fasterxml.jackson.databind.node.MissingNode.getInstance():root.path(owner).path(id);
    }
    /** The numbers held by what is waiting for its correction: they are known, and leave no gap. */
    void pending(JsonNode question,Streams streams){
      for(String owner:OWNERS)for(var entry:root.path("unreadable").path(owner).properties()){
        var event=root.path(owner).path(entry.getKey());
        var mark=entry.getValue();
        String other=text(event,"tenant");
        if(other!=null && !tenant.equals(other) || !str(question,"sourceId").equals(text(event,"sourceId")))continue;
        if(mark.has("previous")){
          var previous=root.required("superseded").required(str(mark,"previous"));
          streams.add(stream(previous),LotFeed.position(previous.required("sequence")));
          continue;
        }
        boolean decision=decision(owner,event,mark);
        String bundle=text(event,"bundleRef"),role="ONBOARDING".equals(owner)?ROLE:role(event);
        var number=event.path("sequence");
        // Its place is unknown: the question is answered after the correction.
        if(decision && (bundle==null || role==null) || !number.canConvertToLong() || number.longValue()<=0)throw new Unreadable();
        streams.add(decision?stream(owner,bundle,role):"V61",number.longValue());
      }
    }
    boolean perhaps(JsonNode scope){
      return pendingBundles.contains(bundle(scope)) || tenant.equals(scope.path("tenant").textValue())
          && unspecified.contains(scope.path("sourceId").textValue());
    }
    void open(JsonNode scope){
      if(refused.contains(bundle(scope)))throw invalid();
      if(tenant.equals(scope.path("tenant").textValue()) && waiting.contains(scope.path("sourceId").textValue()))
        throw new Unreadable();
    }

    /** Return ABSENT for a lookup of either spelling, or replace only the exact pending event. */
    JsonNode transition(String owner,String id,boolean decision,boolean lookup,JsonNode body,String hash,Runnable authorize){
      var records=root.withObject("/"+owner);
      var prior=records.path(id);
      var marks=root.path("unreadable").path(owner);
      boolean pending=marks.has(id);
      if(pending){
        String source=text(prior,"sourceId");
        if(source!=null && !source.equals(str(body,"sourceId")))throw new Collision();
        if(lookup)return absent(id,hash);
      }
      if(lookup){
        var old=root.path("superseded").path(hash);
        if(id.equals(text(old,"eventId")) && about(prior,body) && !hash.equals(h(prior)))return absent(id,hash);
        return null;
      }
      if(state(tenant,owner,id,body,decision)==State.WAITING){
        if(pending && !prior.equals(body))throw new Collision();
        if(!pending && !prior.isMissingNode()){
          // A previous yes cannot answer a later unreadable delivery. A veto remains final.
          if(!prior.path("allowed").booleanValue() || root.path("superseded").has(hash))throw new Collision();
          compatible(body,prior,decision,prior.has("producer"));
        }
        authorize.run();
        if(!pending){
          records.set(id,body.deepCopy());
          waitFor(owner,id,body,decision);
          if(!prior.isMissingNode()){
            String previous=h(prior);
            root.withObject("/superseded").set(previous,prior);
            root.withObject("/unreadable/"+owner+"/"+id).put("previous",previous);
          }
        }
        return com.fasterxml.jackson.databind.node.MissingNode.getInstance();
      }
      if(pending){
        var mark=marks.get(id);
        compatible(prior,body,decision(owner,prior,mark),decision);
        // Missing fields cannot erase a known identity from an earlier delivery.
        if(mark.has("previous"))compatible(root.required("superseded").required(str(mark,"previous")),body,true,decision);
      }else if(!prior.isMissingNode())return null;
      if(!pending && decision && body.path("allowed").booleanValue() && waiting.contains(str(body,"sourceId"))){
        // A different ID must not take the missing number and make the real correction collide.
        for(var entry:marks.properties()){
          var old=records.path(entry.getKey());
          if(decision(owner,old,entry.getValue()) && bundle(old).equals(bundle(body))
              && old.path("sequence").longValue()==body.path("sequence").longValue()
              && (role(old)==null || role(old).equals(roleOf(body))))throw new Collision();
        }
      }
      return null;
    }
    void accept(String owner,String id,JsonNode body){
      var records=root.withObject("/"+owner);
      if(records.has(id)){
        var prior=records.get(id);
        root.withObject("/superseded").set(h(prior),prior);
        ((ObjectNode)root.path("unreadable").path(owner)).remove(id);
      }
      records.set(id,body.deepCopy());
    }
  }

  static boolean positive(String owner,boolean decision,JsonNode event){
    return decision && Inbox.state(str(event,"tenant"),owner,str(event,"eventId"),event,true)==Inbox.State.READABLE
        && event.path("allowed").booleanValue();
  }
  /** The numbers seen in each stream. Without gaps they are as many as the last one. */
  private static final class Streams {
    private final Map<String,TreeSet<Long>> seen=new HashMap<>();
    void add(String stream,long sequence){seen.computeIfAbsent(stream,k->new TreeSet<>()).add(sequence);}
    boolean complete(){return seen.values().stream().allMatch(known->known.last()==known.size());}
    int count(String stream){return seen.containsKey(stream)?seen.get(stream).size():0;}
  }
  private static boolean about(JsonNode event,JsonNode scope){
    return event.path("sourceId").equals(scope.path("sourceId")) && event.path("tenant").equals(scope.path("tenant"));
  }
  private <T> T read(Function<Inbox,T> action){
    var seen=new Inbox[1];
    try{
      return store.inbox(root->{
        var inbox=seen[0]=new Inbox(root,tenant,clock.instant());
        T result=action.apply(inbox);
        inbox.report();
        return result;
      });
    }catch(RuntimeException refused){
      // A refusal saves nothing, but what was found stays recorded.
      if(!(refused instanceof SecurityException) && seen[0]!=null && !seen[0].warnings.isEmpty()){
        try{store.inbox(root->{new Inbox(root,tenant,clock.instant()).report();return null;});}
        catch(RuntimeException later){refused.addSuppressed(later);} // The next reading finds it again.
      }
      throw refused;
    }
  }
  void open(JsonNode scope){open(scope,root->null);}
  /** Check the source and use its evidence in the same journal snapshot. */
  <T> T open(JsonNode scope,Function<JsonNode,T> action){
    return read(inbox->{
      inbox.open(scope);
      return action.apply(inbox.root);
    });
  }

  JsonNode receive(JsonNode event,String key){return exchange("ONBOARDING",false,false,event,key);}
  JsonNode saved(String owner,JsonNode body){
    // Ownership is still being checked. Observe only, without marking or reporting anything.
    String id=uuid(body,"eventId");
    return store.inbox(root->{
      JsonNode event=root.path(owner).path(id);
      var mark=root.path("unreadable").path(owner).path(id);
      if(Inbox.state(tenant,owner,id,event,Inbox.decision(owner,event,mark))==Inbox.State.WAITING)
        event=com.fasterxml.jackson.databind.node.MissingNode.getInstance();
      return event.<JsonNode>deepCopy();
    });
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
    require(decision || "ONBOARDING".equals(owner));
    if(lookup)require(body.isObject() && body.size()==4 && str(body,"bodyHash").matches("sha256:[0-9a-f]{64}"));
    else if(body.has("producer"))require(decision && owner.equals(str(body,"producer")));
    String hash=lookup?str(body,"bodyHash"):h(body);
    JsonNode reply=read(inbox->{
      var root=inbox.root;
      authorize.run();
      var conflicts=root.withObject("/conflicts");
      // Resolve SQL ownership outside the inbox lock, then compare under it.
      if(observed!=null && !observed.equals(inbox.event(owner,id)))throw new LotRuntime.Transient(null);
      var response=inbox.transition(owner,id,decision,lookup,body,hash,authorize);
      if(response!=null)return response;
      var saved=inbox.event(owner,id);
      if(!saved.isMissingNode() && (!hash.equals(h(saved)) || !source(saved).equals(src) || decision!=saved.has("producer"))){
        conflicts.put(src,hash).put(source(saved),h(saved));
        root.withObject("/collisions").set(hash,body.deepCopy());
        return null;
      }
      if(lookup && (conflicts.has(src) || legacyBlocked(root,body)))return null;
      if(saved.isMissingNode() && lookup){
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
        inbox.pending(body,streams);
        require(streams.complete() && streams.count("V61")>=withdrawalHead);
        authorize.run();
        return absent(id,hash);
      }
      if(saved.isMissingNode()){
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
        inbox.accept(owner,id,body);
      }
      if(conflicts.has(src) || legacyBlocked(root,body))return null;
      return receipt(id,hash,!saved.isMissingNode());
    });
    if(reply==null)throw new Collision();
    if(reply.isMissingNode())throw new Unreadable();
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
      inbox.open(scope);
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
      inbox.open(scope);
      long head=expected;
      var withdrawals=new TreeMap<Long,JsonNode>();
      var streams=new HashMap<String,TreeMap<Long,JsonNode>>();
      var decisions=new Streams();
      for(String owner:OWNERS){
        for(var e:inbox.events(owner)){
          if(!about(e,scope))continue;
          long seq=LotFeed.position(e.required("sequence"));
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
      complete(decisions.complete());
      complete(withdrawals.size()>=head && (withdrawals.isEmpty() || withdrawals.lastKey()==withdrawals.size()));
      for(var stream:streams.values())complete(stream.lastKey()==stream.size());
      // A complete, newer source withdrawal invalidates the mandate even if it named the previous bundle.
      if(exactHead && withdrawals.size()!=expected)throw new IllegalArgumentException(HEAD_CHANGED);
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
  boolean withdrawn(JsonNode scope){
    return read(inbox->inbox.refused.contains(bundle(scope)));
  }
  /** One snapshot of the vetoes. Comparing practices never holds the inbox lock. */
  java.util.function.Predicate<JsonNode> withdrawalSnapshot(){
    var refused=read(inbox->inbox.refused);
    return scope->refused.contains(bundle(scope));
  }
  Set<JsonNode> withdrawn(Collection<JsonNode> scopes){
    var withdrawn=withdrawalSnapshot();
    var found=new HashSet<JsonNode>();
    for(var scope:scopes)if(withdrawn.test(scope))found.add(scope);
    return found;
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
