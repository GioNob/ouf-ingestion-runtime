package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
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
  final MappingPlan plan;
  final Profile profile;
  final JsonNode slots = vector("slot").required("slots");
  final JsonNode first = vector("assent").required("first");
  final JsonNode preflight = vector("preflight").required("P");
  final JsonNode c7 = vector("delta","c7");
  final Map<String,JsonNode> sent = new LinkedHashMap<>();
  final Path dir;
  final LotJournal journal;
  private final Api api;
  private final boolean splitBase;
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
    this(dir,plan("attesa"));
  }

  static MappingPlan groupedPlan() {
    ObjectNode model = fixture("casi-riferimento/attesa").required("model").deepCopy();
    ObjectNode bundle = fixture("esempi/bundle-attesa").deepCopy();
    var groups = model.withArray("/plan/groups");
    model.withObject("/plan/groups/0").putArray("when").addObject().put("field","/codice")
        .putArray("in").add("E01").add("E03");
    groups.addObject().put("id","skip").put("action","EXCLUDE").put("reason","out of scope")
        .putArray("when").addObject().put("field","/codice").putArray("in").add("E02");
    String basis = h(without(model,"result"));
    var binding = model.withObject("/result/binding").put("basisHash",basis).put("planHash",h(model.required("plan")));
    var approval = model.withObject("/result/approval").put("basisHash",basis).put("receiptRef","synthetic:groups");
    bundle.withObject("/model").set("binding",binding);
    bundle.withObject("/model").set("approval",approval);
    bundle.set("groups",groups);
    bundle.put("bundleHash",h(without(bundle,"bundleHash")));
    return new MappingPlan(bundle,archive(model,bundle));
  }

  PeriodicDeltaFixture(Path dir,MappingPlan plan) {
    this(dir,plan,false);
  }

  PeriodicDeltaFixture(Path dir,MappingPlan plan,boolean splitBase) {
    this.dir = dir;
    this.plan = plan;
    this.splitBase = splitBase;
    profile = new Profile(switches,h(plan.source),"synthetic","synthetic",
        VerticalCanonicalJson.hash(arr()),"test.fetch",true,false);
    api = new Api(dir);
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
    var pre = PeriodicPreflight.of(p);
    var origin = new PeriodicSlot.Checkpoint(PeriodicAssent.id(slots.at("/0/request"),"scopeId"),0,0,null,null,null);
    initial.setAll((ObjectNode)PeriodicPreflight.parseObject(canonical(request(pre,0,origin,origin.base(pre.scope())))));
    for (var stream : initial.required("events")) {
      var event = (ObjectNode) stream.required(0);
      event.set("scope",p.required("scope"));
      for (String key : List.of("tenant","sourceId")) event.set(key,p.required("scope").required(key));
    }
    partition = LotJournal.partition(initial.required("lot"));
    arrange();
    var head = receipt.required("head");
    var prior = new PeriodicSlot.Checkpoint(PeriodicAssent.id(receipt,"scopeId"),
        LotFeed.position(receipt.required("snapshotGeneration")),LotFeed.position(head.required("sequenceNo")),
        PeriodicAssent.id(head,"lotId"),PeriodicAssent.id(head,"ingestionRunId"),str(head,"outcomeHash"));
    var next = request(pre,1,prior,head);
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

  private ObjectNode request(PeriodicPreflight pre,int index,PeriodicSlot.Checkpoint prior,JsonNode head) {
    var slot = slots.required(index).required("request");
    var lot = slot.required("lot");
    return (ObjectNode)PeriodicSlot.request(pre,PeriodicAssent.id(slot,"publicationId"),
        PeriodicAssent.id(slot,"receiptId"),time(slot,"dueAt"),LotFeed.position(plan.bundle.at("/model/revision")),
        prior,head,PeriodicAssent.id(lot,"lotId"),PeriodicAssent.id(lot,"ingestionRunId"));
  }

  private void arrange() {
    var runtime = new LotRuntime(journal,this,NOW,true,true);
    runtime.activatePeriodic(initial,() -> effects++);
    LotRecovery.drain(runtime,partition);
    check(journal.read(partition).path("finished").booleanValue() && receipt != null);
  }

  // Only the remote source is synthetic. MappingInput owns the profile, page and item checks.
  private final class Api extends ExecutionGatewayClient {
    private final LotCredentials identity;
    private final ExecutionBundle execution;
    private RuntimePorts.SourcePage response;

    Api(Path directory) {
      super(JSON,null,"https://synthetic.invalid",directory.toString());
      identity = new LotCredentials(directory,str(preflight,"gatewayCertificateSha256"));
      var config = Map.<String,Object>ofEntries(
          Map.entry("adapterId",VerticalSourceAdapter.ID),Map.entry("adapterProfileRef","adapter://vertical-source/1"),
          Map.entry("identityFields",List.of("id")),Map.entry("changeRepresentationProfile",Map.of("mode","FULL_SNAPSHOT")),
          Map.entry("sourceSchemaRef",str(plan.bundle.required("source"),"sourceSchemaRef")),
          Map.entry("authorityPolicyRef",str(plan.bundle,"authorityPolicyRef")),
          Map.entry("semanticPublicationSetRef","synthetic:catalog"),
          Map.entry("dataAccessLabels",List.of(Map.of("labelId","OPEN"))),
          Map.entry("readParameters",Map.of("api",Map.of("collection",profile.collection(),"pageSize",10,
              "schemaVersion",str(plan.source,"schemaVersion"),"deltaMode","SNAPSHOT","fieldsSha256",profile.fieldsSha256()))),
          Map.entry("extractionProfile",Map.of("sync",Map.of("epoch",profile.epoch(),"mode","SNAPSHOT",
              "bootstrap","SNAPSHOT","deletions","EXPLICIT","retention","PT6H","maxLateness","PT1M",
              "pageSize",10,"deltaModes",List.of("SNAPSHOT")))),
          Map.entry("syncProfile",Map.of("bootstrap","FULL_SNAPSHOT","incremental","SNAPSHOT_DIFF",
              "pollInterval","PT1M","pageSize",10,"operationalPolicy",Map.of("sourceTimeoutSeconds",20))));
      var scope = plan.bundle.required("scope");
      execution = new ExecutionBundle(str(scope,"bundleRef").split(":")[0],str(scope,"bundleVersion"),
          PeriodicPreflight.checksum(scope),str(scope,"sourceId"),VerticalSourceAdapter.MODE,"gateway://sources/synthetic",config);
    }

    @Override RuntimePorts.SourcePage lotSnapshot(String binding,Map<String,Object> parameters,
        LotCredentials credentials,String capability) {
      check(identity.equals(credentials) && profile.fetchScope().equals(capability) && execution.bindingRef().equals(binding));
      var expected = new HashMap<String,Object>(Map.of("resource","ITEMS","collection",profile.collection(),"mode","SNAPSHOT",
          "limit",10,"fields",List.copyOf(plan.fields.keySet())));
      if (splitBase && parameters.containsKey("cursor")) expected.put("cursor","second");
      check(parameters.equals(expected));
      return Objects.requireNonNull(response);
    }

    Page page(JsonNode request,String snapshotId,String at,JsonNode... items) {
      return pagePart(request,snapshotId,at,null,null,items);
    }

    Page pagePart(JsonNode request,String snapshotId,String at,String cursor,String next,JsonNode... items) {
      String version = str(plan.source,"schemaVersion");
      var body = obj().put("mode","SNAPSHOT").put("collection",profile.collection()).put("epoch",profile.epoch())
          .put("schemaVersion",version).put("fieldsSha256",profile.fieldsSha256()).put("snapshotId",snapshotId)
          .put("snapshotAt",at).put("hasMore",next != null).put("snapshotComplete",next == null).put("next",next);
      if (next == null) body.putObject("resume").put("snapshotAt",at);
      body.putArray("items").addAll(Arrays.asList(items));
      // The independent API keeps insertion order. The base arrived in canonical order.
      byte[] bytes = request == initial ? canonical(body) : body.toString().getBytes(StandardCharsets.UTF_8);
      response = new RuntimePorts.SourcePage(bytes,version,profile.epoch());
      var page = MappingInput.page(request.required("lot"),plan,execution,request,cursor,this,identity);
      check(page.closed() == (next == null) && Objects.equals(page.next(),next) && page.records().size() == items.length
          && page.records().stream().allMatch(Input::baseVerified));
      // Use the C8 acquisition clock before creating any journal, receipt or witness evidence.
      ObjectNode position = page.position().deepCopy();
      return new Page(page.records(),page.next(),page.closed(),position.put("acquiredAt",at));
    }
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
    var page = api.page(grant,mode.name(),"2026-01-15T09:02:00Z",items);
    var position = page.position();
    doc.set("position",position);
    var entries = doc.putArray("rows");
    for (var input : page.records()) {
      var raw = input.original();
      var item = LotSource.tree(raw);
      int ordinal = entries.size();
      var entry = entries.addObject().put("ordinal",ordinal).put("id",str(item,"id"))
          .put("revision",LotSource.revision(item,false)).put("raw",Base64.getEncoder().encodeToString(raw))
          .put("rawHash",digest(raw));
      var evidence = entry.putArray("evidence");
      var row = new LotCells(plan,input.listChanges()).read(raw,true).put("ordinal",ordinal).put("page",0).put("offset",ordinal)
          .put("basePage",receipt.required("page").longValue());
      // Only represented items carry the four lot-wide obligations in this fixture.
      entry.set("obligations",row.has("excluded") ? arr() : c7.at("/coverage/0/2").deepCopy());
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

  public void authorize(JsonNode lot,String capability) {
    check(lot.equals(initial.required("lot")) && has(initial.required("capabilities"),JSON.valueToTree(capability)));
  }
  public void verifyJournal(JsonNode s,PeriodicGeneration assigned) { assigned.bind(s,initial); }
  public MappingPlan verify(JsonNode lot) { return plan; }
  public Page read(JsonNode lot,MappingPlan plan,String cursor) {
    check(lot.equals(initial.required("lot")) && plan == this.plan);
    if (splitBase) {
      String at = "2026-01-15T09:00:00Z";
      if (cursor == null) return api.pagePart(initial,"initial",at,null,"second",item(1,1,"Alfa"),item(2,1,"Beta"));
      check("second".equals(cursor));
      return api.pagePart(initial,"initial",at,cursor,null,item(3,1,"Gamma"));
    }
    check(cursor == null);
    return api.page(initial,"initial","2026-01-15T09:00:00Z",item(1,1,"Alfa"),item(2,1,"Beta"),item(3,1,"Gamma"));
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
