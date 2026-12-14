package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Clock;
import java.time.Instant;
import java.util.*;

/** Private, offline V qualification. No Spring binding, activation, transport or publication. */
final class PeriodicDeltaBase {
  enum Mode { REBUILT, FULL_SNAPSHOT }

  record Profile(Map<String,Boolean> switches, String profileHash, String collection, String epoch,
                 String fieldsSha256, String fetchScope, boolean explicitDeletes, boolean revisionFromTime) {
    void check() {
      for (String key : List.of("ouf.ingestion.mapping-bundle.periodic-enabled",
          "OUF_PERIODIC_V_QUALIFICATION", "ouf.ingestion.mapping-bundle.delta-proof-enabled"))
        require(switches != null && Boolean.TRUE.equals(switches.get(key)));
      require(profileHash != null && profileHash.matches("sha256:[0-9a-f]{64}")
          && collection != null && collection.matches("[a-z][a-z0-9_-]{0,62}")
          && epoch != null && !epoch.isBlank() && fieldsSha256 != null && fieldsSha256.matches("[0-9a-f]{64}")
          && fetchScope != null && !fetchScope.isBlank());
    }
  }

  /**
   * Trust boundary of the synthetic bench. Obtain the current authenticated Q, local cursor receipt,
   * preflight, C4 pair and both live answers independently of the capture. The owner pins the entire
   * ordered capture (including mode, grant, RAW and lineage), and verifies admission, retention,
   * assignment, installation and local vetoes on every read. No fallback to a cached positive.
   */
  interface Witness {
    JsonNode current(Mode mode);
  }

  static final class SnapshotRequired extends IllegalArgumentException {
    SnapshotRequired() { super("ING_DELTA_AUTHORIZED_SNAPSHOT_REQUIRED"); }
  }

  private final Profile profile;
  private final MappingPlan plan;
  private final LotJournal journal;
  private final Witness witness;
  private final Clock clock;

  PeriodicDeltaBase(Profile profile, MappingPlan plan, LotJournal journal, Witness witness, Clock clock) {
    this.profile = profile;
    this.plan = plan;
    this.journal = journal;
    this.witness = witness;
    this.clock = clock;
  }

  // A crash discards only this local projection. Replay from the same immutable checkpoint and
  // authenticated input, never a partial index or a second activation.
  ObjectNode reconstruct(Mode mode, JsonNode input) {
    profile.check();
    var capture = input.deepCopy();
    require(capture.isObject() && capture.size() == 5 && mode.name().equals(str(capture,"mode"))
        && capture.required("rows").isArray());
    if (!capture.path("complete").booleanValue()) throw new SnapshotRequired();
    var proof = witness.current(mode).deepCopy();
    var grant = authorize(proof, capture);
    String partition = LotJournal.partition(grant.required("lot"));
    // Only the current partition is eligible. evidence(lot) can fall back to a retired history file.
    var state = journal.read(partition);
    if (state.isEmpty() || LotFeed.position(state.at("/lot/sequenceNo")) != LotFeed.position(grant.at("/base/sequenceNo"))
        || LotFeed.position(state.required("snapshotGeneration"))+1 != LotFeed.position(grant.required("snapshotGeneration")))
      throw new SnapshotRequired();
    var assigned = PeriodicGeneration.next(grant,state);
    // next() has already recomputed and compared the native checkpoint proof.
    var checkpoint = PeriodicGeneration.saved(state).receipt(state,str(state.at("/jobs/checkpoint"),"receipt"));
    require(h(checkpoint).equals(h(proof.required("checkpoint")))
        && h(checkpoint.required("head")).equals(h(proof.required("head")))
        && plan.bundle.equals(state.required("bundle")));
    var position = capture.required("position");
    var snapshot = position.required("snapshot");
    assigned.header(snapshot);
    var base = state.at("/pages/0/position/snapshot");
    checkPosition(position);
    require(position.size() == 6 && !str(snapshot,"snapshotId").equals(str(base,"snapshotId"))
        && !time(snapshot,"snapshotAt").isBefore(time(base,"snapshotAt"))
        && !time(position,"acquiredAt").isBefore(time(grant,"dueAt"))
        && !time(position,"acquiredAt").isAfter(clock.instant())
        && str(snapshot,"snapshotAt").equals(str(position.required("resume"),"snapshotAt")));
    for (var page : state.required("pages")) {
      var prior = page.required("position");
      checkPosition(prior);
      require(prior.required("contractRefs").equals(position.required("contractRefs"))
          && prior.required("labels").equals(position.required("labels")));
    }

    var rows = new PeriodicDeltaRows(plan,profile,grant,() -> {
      profile.check();
      var now = clock.instant();
      require(now.isBefore(time(grant,"expiresAt")) && now.isBefore(time(proof,"baseExpiresAt"))
          && proof.equals(witness.current(mode)));
    });
    rows.load(state);
    rows.apply(mode,assigned,capture);
    var result = rows.export(mode,position,checkpoint,h(capture));
    // Fence late results even when all row digests still match.
    var fresh = witness.current(mode).deepCopy();
    require(h(proof).equals(h(fresh)));
    require(state.equals(journal.read(partition)));
    authorize(fresh,capture);
    return result;
  }

  private JsonNode authorize(JsonNode proof, JsonNode capture) {
    profile.check();
    var now = clock.instant();
    require(proof.isObject() && proof.size() == 11 && proof.path("current").booleanValue()
        && now.isBefore(time(proof,"baseExpiresAt"))
        && profile.profileHash().equals(str(proof,"profileHash"))
        && h(capture).equals(str(proof,"captureHash")));
    var preflight = PeriodicPreflight.of(proof.required("preflight"));
    var grant = PeriodicAssent.validate(preflight,proof.required("request"),proof.required("pair"),
        profile.fetchScope(),now);
    require(!plan.csv && "SCHEMA".equals(str(plan.source,"mode"))
        && "FULL_SNAPSHOT".equals(str(plan.bundle,"changeRepresentationProfile"))
        && h(without(plan.bundle,"bundleHash")).equals(str(grant,"bundleHash"))
        && h(plan.source).equals(str(plan.bundle.at("/model/binding"),"profileHash"))
        && str(plan.bundle,"generation").equals(str(grant,"generation"))
        && plan.bundle.required("scope").equals(grant.required("scope"))
        && LotFeed.position(plan.bundle.at("/model/revision")) == LotFeed.position(grant.at("/lot/revision"))
        && h(grant).equals(str(capture,"grantHash"))
        && h(grant.required("base")).equals(h(proof.required("head"))));
    for (String owner : List.of("ONBOARDING","AUTHORIZATION")) {
      var stream = grant.required("events").required(owner);
      var ids = new HashSet<String>();
      long sequence = 0, version = 0;
      for (var event : stream) {
        long next = LotFeed.position(event.required("version"));
        require(event.size() == 8 && ids.add(str(event,"eventId")) && event.required("revoked").isBoolean()
            && !event.path("revoked").booleanValue() && event.required("scope").equals(grant.required("scope"))
            && str(event,"tenant").equals(str(grant.required("scope"),"tenant"))
            && str(event,"sourceId").equals(str(grant.required("scope"),"sourceId"))
            && LotFeed.position(event.required("sequence")) == ++sequence && next > version);
        version = next;
      }
      var tip = stream.required(stream.size()-1);
      var expected = obj().put("producer",owner).put("recipient","INGESTION_RUNTIME")
          .put("allowed",true).put("grantHash",h(grant)).put("sequence",sequence).put("version",version)
          .put("effectiveAt",str(tip,"effectiveAt")).put("expiresAt",str(grant,"expiresAt"));
      expected.set("scope",grant.required("scope"));
      require(h(expected).equals(h(proof.required(owner))));
    }
    return grant;
  }

  private void checkPosition(JsonNode position) {
    var header = position.required("snapshot");
    require(header.size() == 9 && profile.collection().equals(str(header,"collection"))
        && profile.epoch().equals(str(header,"epoch"))
        && !time(header,"snapshotAt").isAfter(clock.instant())
        && profile.fieldsSha256().equals(str(header,"fieldsSha256"))
        && header.required("revisionFromTime").isBoolean()
        && profile.revisionFromTime() == header.path("revisionFromTime").booleanValue()
        && str(plan.source,"schemaVersion").equals(str(header,"schemaVersion"))
        && plan.source.required("unitProfileRef").equals(position.required("unitProfileRef")));
  }

  static Instant time(JsonNode node,String key) {
    String value = str(node,key);
    require(value.endsWith("Z"));
    var at = Instant.parse(value);
    require(at.getNano()%1000 == 0);
    return at;
  }
}
