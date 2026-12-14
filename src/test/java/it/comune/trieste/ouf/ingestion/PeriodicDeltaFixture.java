package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.time.*;
import java.util.*;

/** Only arrange() writes, exclusively to a disposable synthetic journal. */
final class PeriodicDeltaFixture implements Owner {
  static final String PERIODIC = "ouf.ingestion.mapping-bundle.periodic-enabled";
  static final String QUALIFICATION = "OUF_PERIODIC_V_QUALIFICATION";
  static final String DELTA = "ouf.ingestion.mapping-bundle.delta-proof-enabled";
  static final Clock NOW = Clock.fixed(Instant.parse("2026-01-15T09:05:00Z"),ZoneOffset.UTC);
  final Map<String,Boolean> switches = new HashMap<>(Map.of(PERIODIC,true,QUALIFICATION,true,DELTA,true));
  final MappingPlan plan = plan("attesa");
  final Profile profile = new Profile(switches,h(plan.source),"synthetic","synthetic",
      VerticalCanonicalJson.hash(arr()),"test.fetch",true,false);
  final JsonNode slots = vector("slot").required("slots");
  final JsonNode first = vector("assent").required("first");
  final JsonNode preflight = vector("preflight").required("P");
  final JsonNode c7 = vector("delta","c7");
  final Map<String,JsonNode> sent = new LinkedHashMap<>();
  final Path dir;
  final LotJournal journal;
  final ObjectNode proof = obj();
  final ObjectNode initial;
  final ObjectNode grant;
  JsonNode receipt;
  int effects;
  final String partition;

  private static JsonNode vector(String name) {
    return vector(name,"c8");
  }

  private static JsonNode vector(String name,String contract) {
    try (var in = PeriodicDeltaFixture.class.getResourceAsStream("/periodic-"+name+"-"+contract+".json")) {
      return parse(Objects.requireNonNull(in).readAllBytes());
    } catch (Exception e) { throw new AssertionError(e); }
  }

  PeriodicDeltaFixture(Path dir) {
    this.dir = dir;
    journal = new LotJournal(dir,2_000_000);
    for (var slot : slots) check(h(slot.required("request")).equals(str(slot,"requestHash")));
    check(h(first.required("grant")).equals("sha256:a8a58801fabf04e527e4dd01c837edcc9f800181dbc266d6fcf51f09d1ab8c28"));
    check(h(preflight).equals("sha256:e418a8c708b78c45011e6b1690e5c2b88110abcf4a082b143e95becde2c41b7b"));
    ObjectNode p = preflight.deepCopy();
    p.set("scope",plan.bundle.required("scope"));
    p.set("bundleHash",plan.bundle.required("bundleHash"));
    p.set("generation",plan.bundle.required("generation"));
    initial = first.required("grant").deepCopy();
    initial.setAll(p);
    initial.setAll(request(0,slots.at("/0/request/base")));
    for (var stream : initial.required("events")) {
      var event = (ObjectNode) stream.required(0);
      event.set("scope",p.required("scope"));
      for (String key : List.of("tenant","sourceId")) event.set(key,p.required("scope").required(key));
    }
    partition = LotJournal.partition(initial.required("lot"));
    arrange();
    var next = request(1,receipt.required("head"));
    grant = initial.deepCopy();
    grant.setAll(next);
    proof.put("current",true).put("profileHash",profile.profileHash()).put("baseExpiresAt","2026-01-15T09:30:00Z");
    proof.set("head",receipt.required("head").deepCopy());
    proof.set("checkpoint",receipt.deepCopy());
    proof.set("preflight",p);
    proof.set("request",next);
    var pair = proof.putObject("pair");
    pair.set("grant",grant);
    pair.putObject("command").set("lot",next.required("lot"));
    for (String key : List.of("A","O")) {
      ObjectNode answer = first.required(key).deepCopy();
      answer.set("scope",p.required("scope"));
      proof.set(str(answer,"producer"),answer.put("grantHash",h(grant)));
    }
  }

  private ObjectNode request(int index,JsonNode head) {
    ObjectNode request = slots.required(index).required("request").deepCopy();
    var lot = request.withObject("/lot");
    var scope = plan.bundle.required("scope");
    lot.set("scope",scope);
    lot.set("bundleHash",plan.bundle.required("bundleHash"));
    lot.set("revision",plan.bundle.at("/model/revision"));
    lot.set("baseVisibleHash",head.required("visibleHash"));
    request.set("base",head.deepCopy());
    request.withObject("/base").set("scope",scope);
    return request.put("commandHash",h(obj().set("lot",lot)));
  }

  private void arrange() {
    var runtime = new LotRuntime(journal,this,NOW,true,true);
    runtime.activatePeriodic(initial,() -> effects++);
    LotRecovery.drain(runtime,partition);
    check(journal.read(partition).path("finished").booleanValue() && receipt != null);
  }

  private ObjectNode position(JsonNode request,String snapshotId,String at) {
    var pos = MappingExchange.position(plan,request.required("lot")).put("acquiredAt",at);
    var snapshot = pos.withObject("/snapshot").put("scopeId",str(request,"scopeId"))
        .put("snapshotId",snapshotId).put("snapshotAt",at).put("fieldsSha256",profile.fieldsSha256())
        .put("revisionFromTime",false);
    snapshot.set("generation",request.required("snapshotGeneration"));
    pos.putObject("resume").put("snapshotAt",at);
    return pos;
  }

  static ObjectNode item(int id,int revision,String name) {
    var item = obj().put("id","synthetic-"+id).put("revision",revision)
        .put("changedAt",revision == 1 ? "2026-01-15T08:59:00Z" : "2026-01-15T09:01:00Z");
    if (name == null) return item.put("op","DELETE");
    item.put("op","UPSERT").putObject("properties").put("sigla","M0"+id).put("tono","B")
        .put("codice","E0"+id).put("nome",name);
    return item;
  }

  ObjectNode capture(Mode mode,JsonNode... items) {
    var doc = obj().put("mode",mode.name()).put("complete",true).put("grantHash",h(grant));
    var position = position(grant,mode.name(),"2026-01-15T09:02:00Z");
    doc.set("position",position);
    var entries = doc.putArray("rows");
    for (var item : items) {
      var raw = canonical(item);
      int ordinal = entries.size();
      var entry = entries.addObject().put("ordinal",ordinal).put("id",str(item,"id"))
          .put("revision",LotSource.revision(item,false)).put("raw",Base64.getEncoder().encodeToString(raw))
          .put("rawHash",digest(raw));
      var evidence = entry.putArray("evidence");
      // The fixture bundle has four lot-wide obligations, also for the explicit DELETE.
      entry.set("obligations",c7.at("/coverage/0/2").deepCopy());
      var row = new LotCells(plan,Map.of()).read(raw,true).put("ordinal",ordinal).put("page",0).put("offset",ordinal)
          .put("basePage",receipt.required("page").longValue());
      row.set("position",position);
      for (var c : row.path("contributions")) {
        var meta = MappingExchange.metadata(grant.required("lot"),row,c);
        evidence.addObject().put("lineageId",meta.lineageId().toString()).set("rawReceipt",meta.rawReceipt());
      }
    }
    return doc;
  }

  ObjectNode delta() {
    return capture(Mode.REBUILT,item(1,2,"Alfa aggiornata"),item(2,2,null));
  }

  ObjectNode snapshot() {
    return capture(Mode.FULL_SNAPSHOT,item(3,1,"Gamma"),item(2,2,null),item(1,2,"Alfa aggiornata"));
  }

  PeriodicDeltaBase reader(JsonNode input) {
    var pinned = proof.deepCopy().put("captureHash",h(input));
    return new PeriodicDeltaBase(profile,plan,new LotJournal(dir,2_000_000),mode -> pinned,NOW);
  }

  ObjectNode read(JsonNode input) {
    return reader(input).reconstruct(Mode.valueOf(str(input,"mode")),input);
  }

  public void authorize(JsonNode lot,String capability) { check(lot.equals(initial.required("lot"))); }
  public void verifyJournal(JsonNode s,PeriodicGeneration assigned) { assigned.bind(s,initial); }
  public MappingPlan verify(JsonNode lot) { return plan; }
  public Page read(JsonNode lot,MappingPlan plan,String cursor) {
    var inputs = List.of(item(1,1,"Alfa"),item(2,1,"Beta"),item(3,1,"Gamma")).stream()
        .map(row -> new Input(canonical(row),str(plan.source,"schemaHash"),true,Map.of())).toList();
    return new Page(inputs,null,true,position(initial,"initial","2026-01-15T09:00:00Z"));
  }
  public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution) {
    effects++;
    return MappingExchange.metadata(lot,row,contribution);
  }
  public LotQuality.Evidence evidence(JsonNode lot) {
    return new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
  }
  public JsonNode send(String route,JsonNode doc,String key,String file) {
    effects++;
    var ack = obj().put("receiptRef","ack:"+key).put("duplicate",false);
    if (HANDOFF.equals(route)) {
      check(sent.putIfAbsent(key,doc) == null);
      return ack.put("durable",true);
    }
    return ack.put("outcomeHash",key);
  }
  public JsonNode outcomes(JsonNode lot,String after) {
    var feed = obj().put("schema","ouf.udp-handoff-outcomes.v1").put("hasMore",false);
    var items = feed.putArray("items");
    sent.forEach((key,doc) -> items.addObject().put("handoffId",key).put("position",items.size())
        .put("outcome","APPLIED").put("sourceObjectId",str(doc.required("item"),"sourceObjectId"))
        .put("sourceRevision","1").put("urbanObjectId",str(initial,"scopeId")));
    return feed.put("nextAfter",items.size());
  }
  public JsonNode conclusions(JsonNode lot,String key) {
    var payload = sent.get(key).required("payload");
    var identity = payload.required("sourceIdentity");
    var result = obj().put("receipt_ref","ack:"+key).put("ingestion_id",str(payload,"ingestionId"))
        .put("content_hash",str(payload,"contentHash")).put("type_code",str(identity,"typeCode"))
        .put("source_object_id",str(identity,"sourceObjectId")).put("state","PROCESSED")
        .put("source_id",str(lot.required("scope"),"sourceId")).put("ingestion_run_id",str(lot,"ingestionRunId"))
        .put("handoff_id",key).putNull("failure_code").put("outcome","APPLIED");
    result.putArray("conclusions");
    return result;
  }
  public void checkpoint(JsonNode state,String proof) {
    effects++;
    receipt = PeriodicGeneration.saved(state).receipt(state,proof);
  }
}
