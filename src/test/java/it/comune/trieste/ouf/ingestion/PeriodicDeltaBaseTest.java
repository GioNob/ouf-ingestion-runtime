package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.check;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.Mode.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaFixture.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PeriodicDeltaBaseTest {
  private static void rejects(Runnable operation) {
    try {
      operation.run();
      throw new AssertionError("Unexpected qualification");
    } catch (IllegalArgumentException expected) {
      // Other failures (e.g. a missing adapter) must fail this test.
    }
  }

  private static Map<Path,String> files(Path dir) throws Exception {
    var hashes = new TreeMap<Path,String>();
    try (var paths = Files.list(dir)) {
      for (var path : paths.toList()) hashes.put(path,digest(Files.readAllBytes(path)));
    }
    return hashes;
  }

  private static void needsSnapshot(Runnable operation) {
    try {
      operation.run();
      throw new AssertionError("Expected a new authorized snapshot");
    } catch (SnapshotRequired expected) {
      check("ING_DELTA_AUTHORIZED_SNAPSHOT_REQUIRED".equals(expected.getMessage()));
    }
  }

  private static void checkExcluded(JsonNode out,int id,long revision) {
    check(out.required("rows").size() == 2 && out.required("coverage").size() == 2
        && out.required("records").size() == 2 && out.required("tombstones").isEmpty());
    int i = 0;
    for (int n = 1; n <= 3; n++) if (n != id) {
      var key = "synthetic-"+n;
      check(key.equals(out.at("/rows/"+i+"/0").textValue())
          && key.equals(out.at("/coverage/"+i+"/0").textValue())
          && key.equals(out.at("/records/"+i+"/id").textValue()));
      check(out.at("/coverage/"+i+"/2").size() == 4);
      i++;
    }
    check(out.required("excluded").size() == 1);
    var excluded = out.at("/excluded/0");
    check(("synthetic-"+id).equals(str(excluded,"id")) && revision == excluded.required("revision").longValue());
    check("skip".equals(excluded.at("/mapped/group").textValue())
        && "out of scope".equals(excluded.at("/mapped/excluded").textValue()));
    check(!excluded.has("coverageProof") && !excluded.required("mapped").has("contributions")
        && excluded.required("provenance").required("lineage").isEmpty());
    var raw = Base64.getDecoder().decode(str(excluded.required("mapped"),"raw"));
    check(digest(raw).equals(excluded.at("/provenance/rawHash").textValue())
        && VerticalSourceAdapter.itemDigest(LotSource.tree(raw)).equals(excluded.at("/provenance/itemSha256").textValue()));
    for (String part : List.of("rows","coverage","tombstones"))
      check(h(out.required(part)).equals(str(out.required("index"),part+"Hash")));
  }

  @Test void excludedBaseRetainsEvidenceWithoutActiveCoverage(@TempDir Path dir) throws Exception {
    var f = new PeriodicDeltaFixture(dir,groupedPlan());
    var before = files(dir);
    int effects = f.effects;
    var state = f.journal.read(f.partition);
    check(state.at("/outcome/represented").asInt() == 2 && state.at("/outcome/excluded/0/count").asInt() == 1);
    var nativeProof = PeriodicGeneration.exclusion(state,state.at("/rows/1"));
    var rebuilt = f.read(f.capture(REBUILT));
    checkExcluded(rebuilt,2,1);
    for (String key : List.of("rawHash","page","offset"))
      check(h(nativeProof.required(key)).equals(h(rebuilt.at("/excluded/0/provenance/"+key))));
    for (String key : List.of("group","excluded"))
      check(nativeProof.required(key).equals(rebuilt.at("/excluded/0/mapped/"+key)));
    var snapshot = f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),item(2,1,"Beta"),item(1,1,"Alfa"));
    var full = f.read(snapshot);
    checkExcluded(full,2,1);
    check(full.at("/excluded/0/provenance/page").longValue() == f.receipt.required("page").longValue()+1);
    check(!full.at("/excluded/0/provenance/rawHash").equals(nativeProof.required("rawHash")));
    check(without(rebuilt.required("index"),"mode").equals(without(full.required("index"),"mode")));
    needsSnapshot(() -> f.read(f.capture(FULL_SNAPSHOT,item(1,1,"Alfa"),item(3,1,"Gamma"))));
    var claimed = snapshot.deepCopy();
    claimed.withObject("/rows/1").set("obligations",snapshot.at("/rows/0/obligations"));
    rejects(() -> f.read(claimed));
    var fake = snapshot.deepCopy();
    fake.withArray("/rows/1/evidence").add(snapshot.at("/rows/0/evidence/0"));
    rejects(() -> f.read(fake));
    var stale = snapshot.deepCopy();
    stale.withObject("/rows/1").set("rawHash",nativeProof.required("rawHash"));
    rejects(() -> f.read(stale));
    var changed = f.capture(REBUILT,item(2,1,"different"));
    rejects(() -> f.read(changed));
    check(before.equals(files(dir)) && effects == f.effects);
  }

  @Test void updatesMoveBothWaysAcrossGroupsAndResumeBetweenThem(@TempDir Path dir) throws Exception {
    var f = new PeriodicDeltaFixture(dir,groupedPlan());
    var leave = item(1,2,"Alfa");
    leave.withObject("/properties").put("codice","E02");
    var enter = item(2,2,"Beta");
    enter.withObject("/properties").put("codice","E01");
    var delta = f.capture(REBUILT,leave,enter);
    var before = files(dir);
    int effects = f.effects;
    var rebuilt = restartBetweenUpdates(f,delta);
    var full = f.read(f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),enter,leave));
    checkExcluded(rebuilt,1,2);
    checkExcluded(full,1,2);
    check(rebuilt.at("/excluded/0/provenance/offset").asInt(-1) == 0
        && full.at("/excluded/0/provenance/offset").asInt(-1) == 2);
    check(rebuilt.at("/rows/0/1").longValue() == 2 && rebuilt.at("/records/0/provenance/lineage").size() == 2);
    check(without(rebuilt.required("index"),"mode").equals(without(full.required("index"),"mode")));
    check(before.equals(files(dir)) && effects == f.effects);
  }

  @Test void equivalentApiBytesKeepIndependentRawAndRejectConflicts(@TempDir Path dir) throws Exception {
    var f = new PeriodicDeltaFixture(dir);
    var before = files(dir);
    var snapshot = f.snapshot();
    var rebuilt = f.read(f.delta());
    var base = rebuilt.at("/records/2/provenance");
    check(!base.required("rawHash").equals(snapshot.at("/rows/0/rawHash")));
    var full = f.read(snapshot);
    var current = full.at("/records/2/provenance");
    check(base.required("itemSha256").equals(current.required("itemSha256")));
    check(current.required("rawHash").equals(snapshot.at("/rows/0/rawHash")));
    for (var origin : List.of(base,current))
      check(origin.required("rawHash").equals(origin.at("/lineage/0/rawReceipt/contentHash")));
    check(without(rebuilt.required("index"),"mode").equals(without(full.required("index"),"mode")));
    var replay = f.read(f.capture(REBUILT,item(3,1,"Gamma")));
    check(base.equals(replay.at("/records/2/provenance")));
    var wrongRaw = snapshot.deepCopy();
    wrongRaw.withObject("/rows/0").set("rawHash",base.required("rawHash"));
    rejects(() -> f.read(wrongRaw));
    var wrongReceipt = snapshot.deepCopy();
    wrongReceipt.withObject("/rows/0/evidence/0/rawReceipt").set("contentHash",base.required("rawHash"));
    rejects(() -> f.read(wrongReceipt));
    for (var conflict : List.of(item(3,1,"different"),item(3,1,"Gamma").put("changedAt","2026-01-15T09:00:00Z"),
        item(3,1,null))) {
      var capture = f.capture(FULL_SNAPSHOT,conflict,item(2,2,null),item(1,2,"Alfa aggiornata"));
      rejects(() -> f.read(capture));
    }
    check(before.equals(files(dir)));
  }

  @Test void matchesIndependentSnapshotAndPinnedC7WithoutWrites(@TempDir Path dir) throws Exception {
    var f = new PeriodicDeltaFixture(dir);
    check(f.plan.bundle.at("/model/revision").isInt() && f.grant.at("/lot/revision").isLong());
    var before = files(dir);
    int effects = f.effects;
    var rebuilt = f.read(f.delta());
    var full = f.read(f.snapshot());
    check(!rebuilt.required("captureHash").equals(full.required("captureHash")));
    check(!rebuilt.required("snapshot").equals(full.required("snapshot")));
    check("REBUILT".equals(str(rebuilt.required("index"),"mode")));
    check("FULL_SNAPSHOT".equals(str(full.required("index"),"mode")));
    check(without(rebuilt.required("index"),"mode").equals(without(full.required("index"),"mode")));
    for (String key : List.of("rows","tombstones","coverage")) {
      check(rebuilt.required(key).equals(full.required(key)));
      check(h(rebuilt.required(key)).equals(h(f.c7.required(key))));
      check(h(f.c7.required(key)).equals(str(f.c7,key+"Hash")));
      check(h(rebuilt.required(key)).equals(str(rebuilt.required("index"),key+"Hash")));
    }
    for (int i = 0; i < 2; i++)
      check(h(f.c7.at("/normalized/"+i+"/2")).equals(rebuilt.at("/rows/"+i+"/2").textValue()));
    check(rebuilt.path("rows").size() == 2 && rebuilt.path("coverage").size() == 3);
    check(rebuilt.path("tombstones").equals(arr().add(arr().add("synthetic-2").add(2L))));
    check("Alfa aggiornata".equals(rebuilt.at("/records/0/mapped/original/nome").textValue()));
    check(rebuilt.at("/records/1/deleted").booleanValue());
    var base = f.journal.read(f.partition);
    var unchanged = rebuilt.at("/records/2");
    check(unchanged.at("/mapped/rawHash").equals(base.at("/rows/2/rawHash")));
    check(unchanged.at("/provenance/lineage/0/item").equals(base.at("/handoffs/4/item")));
    check(unchanged.at("/provenance/snapshot/generation").asLong() == 1
        && full.at("/records/2/provenance/snapshot/generation").asLong() == 2);
    check(rebuilt.required("checkpoint").equals(f.receipt));
    check(!rebuilt.path("index").has("measuresHash") && !rebuilt.path("index").has("graphHash"));
    check(before.equals(files(dir)) && effects == f.effects);
  }

  @Test void orderedUpdatesAndExactDeliveryReplay(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var delta = f.capture(REBUILT,item(1,2,"A"),item(1,3,"B"),item(2,2,null));
    var expected = f.read(delta);
    check("B".equals(expected.at("/records/0/mapped/original/nome").textValue()));
    var rows = delta.withArray("rows");
    rows.add(rows.required(0).deepCopy());
    rows.add(rows.required(2).deepCopy());
    check(expected.required("index").equals(f.read(delta).required("index")));
    check(f.read(delta).equals(f.read(delta)));
    ((ObjectNode)rows.required(3)).put("id","another");
    rejects(() -> f.read(delta));
    rejects(() -> f.read(f.capture(REBUILT,item(1,2,"A"),item(1,2,"B"))));
    rejects(() -> f.read(f.capture(REBUILT,item(1,1,"changed"))));
    rejects(() -> f.read(f.capture(REBUILT,item(1,2,"A"),item(1,1,"Alfa"))));
    rejects(() -> f.read(f.capture(REBUILT,item(2,2,null),item(2,3,"revived"))));
  }

  @Test void gapsOrIncompleteSnapshotsNeverDeleteByAbsence(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var noEvents = f.read(f.capture(REBUILT));
    check(noEvents.required("rows").size() == 3 && noEvents.required("tombstones").isEmpty());
    var onlyUpdate = f.read(f.capture(REBUILT,item(1,2,"Alfa aggiornata")));
    check(onlyUpdate.required("rows").size() == 3 && onlyUpdate.required("tombstones").isEmpty());
    needsSnapshot(() -> f.read(f.capture(FULL_SNAPSHOT,item(1,2,"Alfa aggiornata"),item(3,1,"Gamma"))));
    needsSnapshot(() -> f.read(f.delta().put("complete",false)));
    needsSnapshot(() -> f.read(f.snapshot().put("complete",false)));
    needsSnapshot(() -> f.read(f.capture(REBUILT,item(1,3,"skip"))));
    needsSnapshot(() -> f.read(f.capture(REBUILT,item(4,2,null))));
    var gap = f.delta();
    gap.withObject("/rows/1").put("ordinal",2);
    needsSnapshot(() -> f.read(gap));
    rejects(() -> f.read(f.capture(FULL_SNAPSHOT,item(1,1,"Alfa"),item(1,1,"Alfa"),item(3,1,"Gamma"))));
    var divergent = f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),item(2,2,null),item(1,2,"Different"));
    check(!f.read(divergent).at("/index/rowsHash").equals(f.read(f.delta()).at("/index/rowsHash")));
  }

  @Test void interruptedAfterUpdateReopensOnlyCommittedBase(@TempDir Path dir) throws Exception {
    var f = new PeriodicDeltaFixture(dir);
    var before = files(dir);
    var input = f.delta();
    var restarted = restartBetweenUpdates(f,input);
    check(restarted.equals(f.read(input)) && restarted.required("tombstones").size() == 1);
    f.proof.put("current",false);
    rejects(() -> f.reader(input).reconstruct(REBUILT,input));
    check(before.equals(files(dir)));
  }

  private static ObjectNode restartBetweenUpdates(PeriodicDeltaFixture f,ObjectNode input) throws Exception {
    var before = files(f.dir);
    var pinned = f.proof.deepCopy().put("captureHash",h(input));
    var calls = new AtomicInteger();
    class Crash extends Error {}
    var interrupted = new PeriodicDeltaBase(f.profile,f.plan,f.journal,mode -> {
      // Admission, three base rows, first event. Stop at the fence before the second event.
      if (calls.incrementAndGet() == 6) throw new Crash();
      return pinned;
    },NOW);
    try {
      interrupted.reconstruct(REBUILT,input);
      throw new AssertionError("Missing interruption");
    } catch (Crash expected) { check(calls.get() == 6); }
    check(before.equals(files(f.dir)));
    return f.reader(input).reconstruct(REBUILT,input);
  }

  @Test void untrustedDeleteAndDamagedEvidenceAreRefused(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var input = f.delta();
    var pinned = f.reader(input);
    var changed = input.deepCopy();
    changed.withObject("/rows/1/evidence/0/rawReceipt").put("objectRef","lake://"+UUID.randomUUID());
    rejects(() -> pinned.reconstruct(REBUILT,changed));
    input.withArray("rows").remove(1);
    rejects(() -> pinned.reconstruct(REBUILT,input));
    rejects(() -> pinned.reconstruct(FULL_SNAPSHOT,input));
    for (String key : List.of("rawHash","id","raw","revision")) {
      var broken = f.delta();
      broken.withObject("/rows/1").put(key,"invalid");
      rejects(() -> f.read(broken));
    }
    var notDurable = f.delta();
    notDurable.withObject("/rows/1/evidence/0/rawReceipt").put("durable",false);
    rejects(() -> f.read(notDurable));
    var swapped = f.delta();
    swapped.withObject("/rows/1/evidence/0").set("lineageId",swapped.at("/rows/0/evidence/0/lineageId"));
    rejects(() -> f.read(swapped));
    var missing = f.delta();
    missing.withArray("/rows/0/evidence").remove(1);
    rejects(() -> f.read(missing));
    var uncovered = f.delta();
    uncovered.withArray("/rows/1/obligations").remove(0);
    rejects(() -> f.read(uncovered));
    var p = f.profile;
    var noDeletes = new Profile(f.switches,p.profileHash(),p.collection(),p.epoch(),p.fieldsSha256(),p.fetchScope(),false,false);
    var delta = f.delta();
    var reader = new PeriodicDeltaBase(noDeletes,f.plan,f.journal,
        mode -> f.proof.deepCopy().put("captureHash",h(delta)),NOW);
    rejects(() -> reader.reconstruct(REBUILT,delta));
  }

  @Test void disabledAbsentOrIncompleteProfileDoesNotRead(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var input = f.delta();
    Witness never = mode -> { throw new AssertionError("unexpected read"); };
    var reader = new PeriodicDeltaBase(f.profile,f.plan,null,never,NOW);
    for (var flag : List.of(PERIODIC,DELTA,QUALIFICATION)) {
      f.switches.remove(flag);
      rejects(() -> reader.reconstruct(REBUILT,input));
      f.switches.put(flag,false);
      rejects(() -> reader.reconstruct(REBUILT,input));
      f.switches.put(flag,true);
    }
    var p = f.profile;
    var incomplete = new Profile(f.switches,p.profileHash(),p.collection(),"",p.fieldsSha256(),p.fetchScope(),true,false);
    rejects(() -> new PeriodicDeltaBase(incomplete,f.plan,null,never,NOW).reconstruct(REBUILT,input));
  }

  @Test void staleBaseForeignHeadOrChangedGenerationCannotQualify(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var input = f.delta();
    for (String key : List.of("visibleHash","outcomeHash","lotId","ingestionRunId","partitionKey","sequenceNo")) {
      var broken = f.proof.deepCopy().put("captureHash",h(input));
      broken.withObject("/head").put(key,"wrong");
      rejects(() -> new PeriodicDeltaBase(f.profile,f.plan,f.journal,mode -> broken,NOW).reconstruct(REBUILT,input));
    }
    for (String key : List.of("scopeId","generation","epoch","schemaVersion","fieldsSha256","collection")) {
      var drift = f.delta();
      drift.withObject("/position/snapshot").put(key,"changed");
      rejects(() -> f.read(drift));
    }
    f.proof.withObject("/checkpoint").put("snapshotGeneration",7);
    rejects(() -> f.read(input));
    f.proof.set("checkpoint",f.receipt);
    f.proof.put("baseExpiresAt",NOW.instant().toString());
    rejects(() -> f.read(input));
  }

  @Test void retiredJournalAndAlteredUnchangedRowCannotBeReused(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var original = f.journal.read(f.partition);
    f.journal.update(f.partition,s -> s.withObject("/rows/2").put("rootId","swapped"));
    rejects(() -> f.read(f.delta()));
    f.journal.update(f.partition,s -> s.withObject("/rows/2").set("rootId",original.at("/rows/2/rootId")));
    f.journal.archive(original,f.grant.required("lot"));
    f.journal.update(f.partition,s -> s.put("revoked",true));
    rejects(() -> f.read(f.delta()));
    f.journal.update(f.partition,s -> s.removeAll().set("lot",f.grant.required("lot")));
    check(f.journal.evidence(original.required("lot")).equals(original));
    needsSnapshot(() -> f.read(f.delta()));
  }

  @Test void denialExpiryAndLateVetoFenceTheResult(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var input = f.delta();
    var pinned = f.proof.deepCopy().put("captureHash",h(input));
    for (String owner : List.of("ONBOARDING","AUTHORIZATION")) {
      var denied = pinned.deepCopy();
      denied.withObject("/"+owner).put("allowed",false);
      rejects(() -> new PeriodicDeltaBase(f.profile,f.plan,f.journal,m -> denied,NOW).reconstruct(REBUILT,input));
    }
    var counter = new AtomicInteger();
    var late = new PeriodicDeltaBase(f.profile,f.plan,f.journal,
        m -> counter.incrementAndGet() >= 7 ? pinned.put("current",false) : pinned,NOW);
    rejects(() -> late.reconstruct(REBUILT,input));
    check(counter.get() == 7);
    rejects(() -> late.reconstruct(REBUILT,input));
    pinned.put("current",true).put("baseExpiresAt","2026-01-15T11:00:00Z");
    var expired = java.time.Clock.offset(NOW,java.time.Duration.ofMinutes(55));
    rejects(() -> new PeriodicDeltaBase(f.profile,f.plan,f.journal,m -> pinned,expired).reconstruct(REBUILT,input));
  }

  @Test void concurrentChangeOnLastWitnessReadCannotExport(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var input = f.delta();
    var pinned = f.proof.deepCopy().put("captureHash",h(input));
    var counter = new AtomicInteger();
    var reader = new PeriodicDeltaBase(f.profile,f.plan,f.journal,m -> {
      if (counter.incrementAndGet() == 7)
        f.journal.update(f.partition,s -> s.put("reconciliationRequired",true));
      return pinned;
    },NOW);
    rejects(() -> reader.reconstruct(REBUILT,input));
    check(counter.get() == 7);
    rejects(() -> f.read(input));
  }
}
