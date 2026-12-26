package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

/** Recipient inbox. An ACK proves durable reception, never permission to use a stream. */
final class MappingWithdrawals {
  static final class Collision extends IllegalArgumentException {}
  private final LotJournal store;
  private final Clock clock;
  private static final String ROLE="INGESTION_RUNTIME";
  private final String tenant;

  MappingWithdrawals(LotJournal store,Clock clock,String tenant,String reader,String udp){
    require(!tenant.isBlank() && !reader.isBlank() && !udp.isBlank() && !reader.equals(udp));
    this.store=store;this.clock=clock;this.tenant=tenant;
  }
  private String source(JsonNode e){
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
    return event.has("producer")
        ?arr().add(str(event,"producer")).add(str(event,"bundleRef")).add(roleOf(event)).toString():"V61";
  }
  private void validate(JsonNode e,String owner,boolean decision){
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
  JsonNode receive(JsonNode event,String key){return exchange("ONBOARDING",false,false,event,key);}
  JsonNode saved(String owner,JsonNode body){
    return store.inbox(root->root.path(owner).path(uuid(body,"eventId")).deepCopy());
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
    JsonNode reply=store.inbox(root->{
      authorize.run();
      var events=root.withObject("/"+owner);
      var conflicts=root.withObject("/conflicts");
      // Resolve SQL ownership outside the inbox lock, then compare under it.
      if(observed!=null && !observed.equals(events.path(id)))throw new LotRuntime.Transient(null);
      var saved=events.get(id);
      if(saved!=null && (!hash.equals(h(saved)) || !source(saved).equals(src) || decision!=saved.has("producer"))){
        conflicts.put(src,hash).put(source(saved),h(saved));
        root.withObject("/collisions").set(hash,body.deepCopy());
        return null;
      }
      if(lookup && (conflicts.has(src) || legacyBlocked(root,body)))return null;
      if(saved==null && lookup){
        // A missing event in an incomplete stream is not evidence of absence.
        var counts=new HashMap<String,Long>();
        var heads=new HashMap<String,Long>();
        long withdrawalHead=0;
        for(String producer:List.of("ONBOARDING","AUTHORIZATION")){
          for(var prior:root.path(producer)){
            if(!source(prior).equals(src))continue;
            String stream=stream(prior);
            counts.merge(stream,1L,Long::sum);
            heads.merge(stream,LotFeed.position(prior.required("sequence")),Math::max);
            withdrawalHead=Math.max(withdrawalHead,prior.path("withdrawalHead").asLong());
          }
        }
        require(counts.equals(heads) && counts.getOrDefault("V61",0L)>=withdrawalHead);
        authorize.run();
        return obj().put("status","ABSENT").put("eventId",id).put("bodyHash",hash);
      }
      if(saved==null){
        String target=stream(body);
        for(var prior:events){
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
        events.set(id,body.deepCopy());
      }
      if(conflicts.has(src) || legacyBlocked(root,body))return null;
      return obj().put("eventId",id).put("bodyHash",hash).put("receiptRef","ingestion:"+hash.substring(7))
          .put("duplicate",saved!=null);
    });
    if(reply==null)throw new Collision();
    return reply;
  }
  void check(JsonNode scope,long expected){check(scope,expected,null);}
  /** Those with a decision for this reader, with one reading of the inbox. publication() then judges each of them. */
  Set<JsonNode> decided(Collection<JsonNode> scopes){
    return store.inbox(root->{
      var known=new HashSet<JsonNode>();
      for(String owner:List.of("ONBOARDING","AUTHORIZATION"))for(var event:root.path(owner))
        if(event.has("producer") && ROLE.equals(roleOf(event)))known.add(bundle(event));
      var found=new HashSet<JsonNode>();
      for(var scope:scopes)if(known.contains(bundle(scope)))found.add(scope);
      return found;
    });
  }
  private static JsonNode bundle(JsonNode e){
    return arr().add(e.required("tenant")).add(e.required("sourceId")).add(e.required("bundleRef"));
  }
  // The first PUBLISH triggers preparation. Reader consent is required at projection.
  Optional<UUID> publication(CsvPublication csv){
    var scope=csv.proof().scope();
    return store.inbox(root->{
      UUID publication=null;
      for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
        for(var event:root.path(owner)){
          if(!event.has("producer") || !source(event).equals(source(scope))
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
    store.inbox(root->{
      require(!root.path("conflicts").has(src) && !legacyBlocked(root,scope));
      long head=expected;
      var withdrawals=new TreeMap<Long,JsonNode>();
      var streams=new HashMap<String,TreeMap<Long,JsonNode>>();
      var counts=new HashMap<String,Long>();
      var heads=new HashMap<String,Long>();
      for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
        for(var e:root.path(owner)){
          if(!source(e).equals(src))continue;
          long seq=LotFeed.position(e.required("sequence"));
          if(withdrawn(e,bundle))throw invalid();
          if(!e.has("producer")){
            withdrawals.put(seq,e);
            continue;
          }
          if(owner.equals("ONBOARDING"))head=Math.max(head,LotFeed.position(e.required("withdrawalHead")));
          if(!ROLE.equals(roleOf(e)))continue;
          String streamKey=stream(e);
          counts.merge(streamKey,1L,Long::sum);
          heads.merge(streamKey,seq,Math::max);
          if(!str(e,"bundleRef").equals(bundle))continue;
          head=Math.max(head,LotFeed.position(e.required("withdrawalHead")));
          var stream=streams.computeIfAbsent(owner,k->new TreeMap<>());
          stream.put(seq,e);
        }
      }
      complete(counts.equals(heads));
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
    return store.inbox(root->{
      for(String owner:List.of("ONBOARDING","AUTHORIZATION"))for(var event:root.path(owner))
        if(source(event).equals(source(scope)) && withdrawn(event,str(scope,"bundleRef")))return true;
      return false;
    });
  }
  /** The withdrawn ones among many scopes, with one reading of the inbox. A withdrawal is never undone. */
  Set<JsonNode> withdrawn(Collection<JsonNode> scopes){
    return store.inbox(root->{
      var found=new HashSet<JsonNode>();
      for(String owner:List.of("ONBOARDING","AUTHORIZATION"))for(var event:root.path(owner))for(var scope:scopes)
        if(source(event).equals(source(scope)) && withdrawn(event,str(scope,"bundleRef")))found.add(scope);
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
    store.inbox(root->{
      for(var e:root.path("ONBOARDING")){
        if(e.has("producer") && source(e).equals(source(scope)) && e.required("bundleRef").equals(scope.required("bundleRef")))
          require(e.required("configRevision").equals(doc.required("configRevision"))
              && e.required("version").equals(doc.required("onboardingVersionId")));
      }
      return null;
    });
  }
}
