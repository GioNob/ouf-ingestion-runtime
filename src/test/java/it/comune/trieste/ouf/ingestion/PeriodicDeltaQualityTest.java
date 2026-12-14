package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.check;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.Mode.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaFixture.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.ingestion.PeriodicDeltaQuality.PairedWitness;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PeriodicDeltaQualityTest {
  private static class Proofs implements PairedWitness {
    private final ObjectNode rebuilt, snapshot;
    private volatile long generation = 1;

    Proofs(PeriodicDeltaFixture f,JsonNode events,JsonNode snapshot) {
      this(f.proof.deepCopy().put("captureHash",h(events)),f.proof.deepCopy().put("captureHash",h(snapshot)));
    }

    Proofs(ObjectNode left,ObjectNode right) {
      this.rebuilt = left.deepCopy();
      this.snapshot = right.deepCopy();
    }

    public long generation() { return generation; }

    public synchronized JsonNode current(Mode mode) {
      return (mode == REBUILT ? rebuilt : snapshot).deepCopy();
    }

    synchronized void revokeRebuilt() {
      var answer = rebuilt.withObject("/AUTHORIZATION");
      check(answer.required("allowed").booleanValue());
      answer.put("allowed",false).put("effectiveAt",NOW.instant().toString())
          .put("sequence",answer.required("sequence").longValue()+1)
          .put("version",answer.required("version").longValue()+1);
      generation++;
    }
  }

  private static PeriodicDeltaQuality bench(PeriodicDeltaFixture f,PairedWitness witness) {
    return new PeriodicDeltaQuality(f.profile,f.plan,f.journal,witness,NOW);
  }

  private static ObjectNode compare(PeriodicDeltaFixture f,JsonNode events,JsonNode snapshot) {
    return bench(f,new Proofs(f,events,snapshot)).compare(events,snapshot);
  }

  private static void complete(JsonNode report) {
    if (!"COMPLETE".equals(str(report,"status")))
      throw new AssertionError(report.path("stage")+" "+report.path("reason")+" "+report.path("firstDifference"));
    check(!report.has("firstDifference") && report.required("ruleDifferences").isEmpty());
    var left = report.required("REBUILT");
    var right = report.required("FULL_SNAPSHOT");
    check(without(left.required("index"),"mode").equals(without(right.required("index"),"mode")));
    check(left.required("measures").equals(right.required("measures")));
    for (var run : List.of(left,right)) {
      var outcome = run.at("/native/outcome");
      check("COMPLETE".equals(str(outcome,"status")) && "COMPLETE".equals(str(run,"status")));
      check(h(without(outcome,"outcomeHash")).equals(str(outcome,"outcomeHash")));
      check(h(run.required("lot")).equals(run.at("/native/lotHash").textValue()));
      check(h(run.at("/native/manifest")).equals(str(outcome,"handoffsHash")));
      check(outcome.required("results").size() == 3 && !run.required("index").has("graphHash"));
      for (String part : List.of("rows","tombstones","coverage","measures"))
        check(h(run.required(part)).equals(str(run.required("index"),part+"Hash")));
    }
  }

  private static void refused(JsonNode report,String stage) {
    check("BLOCKED".equals(str(report,"status")) && stage.equals(str(report,"stage"))
        && !report.has("REBUILT") && !report.has("FULL_SNAPSHOT"));
  }

  private static void mismatch(JsonNode report,String path) {
    check("BLOCKED".equals(str(report,"status")) && "MISMATCH".equals(str(report,"reason"))
        && path.equals(str(report,"firstDifference")));
  }

  private static ObjectNode edited(int id,String name,String field,String value) {
    var row = item(id,2,name);
    row.withObject("/properties").put(field,value);
    return row;
  }

  private static ObjectNode manifests(JsonNode report) {
    var pair = obj().put("status",str(report,"status"));
    pair.set("ruleDifferences",report.required("ruleDifferences"));
    for (Mode mode : Mode.values()) {
      var source = report.required(mode.name());
      var side = pair.putObject(mode.name());
      for (String part : List.of("index","status","coverage","rows","tombstones","captureHash","grantHash"))
        side.set(part,source.required(part));
      side.set("lotHash",source.at("/native/lotHash"));
      side.set("outcomeHash",source.at("/native/outcome/outcomeHash"));
      side.set("manifest",source.at("/native/manifest"));
    }
    return pair;
  }

  private static ObjectNode independentSnapshot(PeriodicDeltaFixture f) {
    // The second isolated bench uses its own synthetic C8 identifiers and native receipts.
    var ids = f.slots.at("/2/request/lot");
    var lot = f.grant.withObject("/lot");
    for (String key : List.of("lotId","ingestionRunId")) lot.set(key,ids.required(key));
    f.proof.withObject("/request").set("lot",lot);
    f.proof.withObject("/pair/command").set("lot",lot);
    String command = h(f.proof.at("/pair/command"));
    f.proof.withObject("/request").put("commandHash",command);
    f.grant.put("commandHash",command);
    for (String owner : List.of("ONBOARDING","AUTHORIZATION"))
      f.proof.withObject("/"+owner).put("grantHash",h(f.grant));
    return f.snapshot();
  }

  @Test void independentRunsMatchPinnedMeasuresWithoutPublishing(@TempDir Path dir) throws Exception {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var left = f.proof.deepCopy().put("captureHash",h(events));
    var snapshot = independentSnapshot(f);
    var right = f.proof.deepCopy().put("captureHash",h(snapshot));
    int effects = f.effects;
    var state = f.journal.read(f.partition);
    var report = bench(f,new Proofs(left,right)).compare(events,snapshot);
    complete(report);
    try (var in = getClass().getResourceAsStream("/periodic-delta-manifests-c7.json")) {
      check(h(parse(Objects.requireNonNull(in).readAllBytes())).equals(h(manifests(report))));
    }
    check(f.effects == effects && state.equals(f.journal.read(f.partition)));
    var a = report.required("REBUILT");
    var b = report.required("FULL_SNAPSHOT");
    for (String key : List.of("/native/lotHash","/native/outcome/outcomeHash","/native/outcome/handoffsHash",
        "/records/2/provenance/lotHash","/records/2/provenance/rawHash","/records/2/coverageProof"))
      check(!a.at(key).equals(b.at(key)));
    try (var in = getClass().getResourceAsStream("/periodic-delta-quality-c7.json")) {
      var expected = parse(Objects.requireNonNull(in).readAllBytes());
      check(h(expected.required("measures")).equals(str(expected,"measuresHash")));
      check(expected.required("measures").equals(a.required("measures")));
      check(str(expected,"measuresHash").equals(a.at("/index/measuresHash").textValue()));
    }
    for (String part : List.of("rows","tombstones","coverage"))
      check(h(f.c7.required(part)).equals(str(a.required("index"),part+"Hash")));
    check(a.at("/native/outcome/represented").intValue() == 2 && a.at("/native/manifest").size() == 5);
    check(a.at("/records/2/provenance/lineage").size() == 2 && a.at("/coverage/1/2").size() == 4);
  }

  @Test void pageBoundaryDeliveryOrderAndRestartPreserveMeasures(@TempDir Path dir) throws Exception {
    var f = new PeriodicDeltaFixture(Files.createDirectory(dir.resolve("first")));
    var expected = compare(f,f.delta(),f.snapshot());
    complete(expected);
    var split = new PeriodicDeltaFixture(Files.createDirectory(dir.resolve("split")),f.plan,true);
    var events = split.capture(REBUILT,item(2,2,null),item(1,2,"Alfa aggiornata"));
    var rows = events.withArray("rows");
    rows.add(rows.get(1).deepCopy()).add(rows.get(0).deepCopy());
    var snapshot = split.capture(FULL_SNAPSHOT,item(1,2,"Alfa aggiornata"),item(3,1,"Gamma"),item(2,2,null));
    var actual = compare(split,events,snapshot);
    complete(actual);
    check(actual.at("/REBUILT/records/2/mapped/page").asInt() == 1
        && expected.at("/REBUILT/records/2/mapped/page").asInt() == 0);
    check(expected.at("/REBUILT/measures").equals(actual.at("/REBUILT/measures")));
    var reader = new PeriodicDeltaQuality(split.profile,split.plan,new LotJournal(split.dir,2_000_000),
        new Proofs(split,events,snapshot),NOW);
    check(actual.equals(reader.compare(events,snapshot)));
    ((ObjectNode)rows.get(3)).put("revision",3);
    refused(compare(split,events,snapshot),"REBUILT");
  }


  @Test void frequenciesAndUnresolvedCodesAreNotHiddenByEqualRowsHash(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var a = edited(1,"Alfa","tono","X");
    var b = edited(2,"Beta","tono","X");
    var c = edited(3,"Gamma","tono","Y");
    var events = f.capture(REBUILT,a,b,c);
    var good = compare(f,events,f.capture(FULL_SNAPSHOT,c,b,a));
    complete(good);
    var tone = good.at("/REBUILT/measures/7/2");
    check(tone.at("/coverage/unmatched").intValue() == 2 && tone.at("/coverage/unmatchedRows").intValue() == 3);
    check(tone.required("anomalies").size() >= 1 && tone.required("reviews").size() == 1
        && tone.at("/evidence/distinct").equals(arr().add("X").add("Y")));
    check("synthetic-1".equals(tone.at("/reviews/0/origin/0").textValue()));
    check(!good.at("/REBUILT/native/outcome/reviews/0/lineageId")
        .equals(good.at("/FULL_SNAPSHOT/native/outcome/reviews/0/lineageId")));
    var bad = compare(f,events,f.capture(FULL_SNAPSHOT,c,edited(2,"Beta","tono","Y"),a));
    mismatch(bad,"/resolved/synthetic-2/mapped/cells/1/original");
    var left = bad.required("REBUILT");
    var right = bad.required("FULL_SNAPSHOT");
    check(left.at("/index/rowsHash").equals(right.at("/index/rowsHash"))
        && !left.at("/index/measuresHash").equals(right.at("/index/measuresHash")));
    check(!left.at("/measures/7/2/distribution").equals(right.at("/measures/7/2/distribution")));
    var coverage = bad.required("ruleDifferences").required(h(f.plan.bundle.at("/obligations/1")));
    check("PASS".equals(coverage.at("/REBUILT/status").textValue())
        && "PASS".equals(coverage.at("/FULL_SNAPSHOT/status").textValue())
        && !coverage.at("/REBUILT/evidenceHash").equals(coverage.at("/FULL_SNAPSHOT/evidenceHash")));
  }

  @Test void duplicateRuleFailsIndependentlyAndTwoFailuresNeverQualify(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var before = f.journal.read(f.partition);
    int effects = f.effects;
    var duplicate = edited(1,"Alfa aggiornata","sigla","M03");
    var events = f.capture(REBUILT,duplicate,item(2,2,null));
    var bad = compare(f,events,f.snapshot());
    mismatch(bad,"/resolved/synthetic-1/mapped/cells/0/original");
    String rule = h(f.plan.bundle.at("/obligations/0"));
    check(bad.required("ruleDifferences").size() == 2);
    var statuses = bad.required("ruleDifferences").required(rule);
    check("FAIL".equals(statuses.at("/REBUILT/status").textValue())
        && "PASS".equals(statuses.at("/FULL_SNAPSHOT/status").textValue()));
    check(bad.at("/REBUILT/native/outcome/duplicateRows").intValue() == 1
        && bad.at("/FULL_SNAPSHOT/native/outcome/duplicateRows").intValue() == 0);
    var both = compare(f,events,f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),item(2,2,null),duplicate));
    check("BLOCKED".equals(str(both,"status")) && "QUALITY_BLOCKED".equals(str(both,"reason"))
        && both.required("ruleDifferences").isEmpty() && !both.has("firstDifference"));
    check("BLOCKED".equals(both.at("/REBUILT/status").textValue())
        && "BLOCKED".equals(both.at("/FULL_SNAPSHOT/status").textValue()));
    check(effects == f.effects && before.equals(f.journal.read(f.partition)));
  }

  @Test void unchangedDeletedAndMissingAreDistinct(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var before = f.journal.read(f.partition);
    var update = item(1,2,"Alfa aggiornata");
    var changed = f.capture(FULL_SNAPSHOT,item(3,2,"Different"),item(2,2,null),update);
    mismatch(compare(f,events,changed),"/resolved/synthetic-3/revision");
    var forged = f.capture(FULL_SNAPSHOT,item(3,1,"Different"),item(2,2,null),update);
    refused(compare(f,events,forged),"FULL_SNAPSHOT");
    var alive = f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),item(2,2,"Beta"),update);
    var bad = compare(f,events,alive);
    mismatch(bad,"/resolved/synthetic-2/deleted");
    check(bad.at("/REBUILT/tombstones").size() == 1 && bad.at("/FULL_SNAPSHOT/tombstones").isEmpty());
    var missing = compare(f,events,f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),update));
    refused(missing,"FULL_SNAPSHOT");
    check("SNAPSHOT_REQUIRED".equals(str(missing,"reason")));
    var deleted = compare(f,f.capture(REBUILT,item(1,2,null),item(2,2,null),item(3,2,null)),
        f.capture(FULL_SNAPSHOT,item(3,2,null),item(1,2,null),item(2,2,null)));
    complete(deleted);
    check(deleted.at("/REBUILT/tombstones").size() == 3 && deleted.at("/REBUILT/coverage").size() == 3
        && deleted.at("/REBUILT/native/outcome/rows").intValue() == 0
        && deleted.at("/REBUILT/native/outcome/represented").intValue() == 0);
    for (var measure : deleted.at("/REBUILT/native/outcome/measures"))
      check(measure.required("observations").intValue() == 0 && measure.required("missing").intValue() == 0);
    check(before.equals(f.journal.read(f.partition)));
  }

  @Test void excludedAndMissingValuesRetainTheirOwnEvidence(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir,groupedPlan());
    var updated = item(1,2,"Alfa");
    updated.withObject("/properties").remove("nome");
    var events = f.capture(REBUILT,updated);
    var full = f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),item(2,1,"Beta"),updated);
    var report = compare(f,events,full);
    complete(report);
    var outcome = report.at("/REBUILT/native/outcome");
    check(outcome.required("rows").asInt() == 3 && outcome.required("represented").asInt() == 2
        && outcome.at("/excluded/0/count").asInt() == 1 && "out of scope".equals(outcome.at("/excluded/0/reason").textValue()));
    check(report.at("/REBUILT/measures/5/2/missing").intValue() == 1 && report.at("/REBUILT/coverage").size() == 2);
    var excluded = item(2,2,"Beta");
    var changed = compare(f,f.capture(REBUILT,updated,excluded),
        f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),item(2,2,"Other"),updated));
    mismatch(changed,"/resolved/synthetic-2/mapped/original/nome");
    check(changed.at("/REBUILT/index/measuresHash").equals(changed.at("/FULL_SNAPSHOT/index/measuresHash")));
  }

  @Test void falseOrMissingProofNeverExportsAPartialPositive(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var snapshot = f.snapshot();
    var before = f.journal.read(f.partition);
    refused(compare(f,events,events),"FULL_SNAPSHOT");
    refused(compare(f,events,snapshot.deepCopy().put("complete",false)),"FULL_SNAPSHOT");
    var same = snapshot.deepCopy();
    same.withObject("/position/snapshot").set("snapshotId",events.at("/position/snapshot/snapshotId"));
    refused(compare(f,events,same),"comparison");
    var missing = snapshot.deepCopy();
    missing.withArray("/rows/0/obligations").remove(0);
    refused(compare(f,events,missing),"FULL_SNAPSHOT");
    var altered = snapshot.deepCopy();
    altered.withObject("/rows/0/evidence/0").set("lineageId",snapshot.at("/rows/2/evidence/0/lineageId"));
    refused(compare(f,events,altered),"FULL_SNAPSHOT");
    var receipt = events.deepCopy();
    receipt.withObject("/rows/1/evidence/0/rawReceipt").put("durable",false);
    refused(compare(f,receipt,snapshot),"REBUILT");
    var pinned = bench(f,new Proofs(f,events,snapshot));
    refused(pinned.compare(events,altered),"FULL_SNAPSHOT");
    check(before.equals(f.journal.read(f.partition)));
  }

  @Test void noReadsWithoutAllThreeSwitchesAndCompleteProfile(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var full = f.snapshot();
    var never = new PairedWitness() {
      public long generation() { throw new AssertionError("unexpected generation read"); }
      public JsonNode current(Mode mode) { throw new AssertionError("unexpected read"); }
    };
    var reader = bench(f,never);
    for (String flag : List.of(PERIODIC,DELTA,QUALIFICATION)) {
      f.switches.remove(flag);
      refused(reader.compare(events,full),"profile");
      f.switches.put(flag,false);
      refused(reader.compare(events,full),"profile");
      f.switches.put(flag,true);
    }
    var p = f.profile;
    var broken = new Profile(f.switches,p.profileHash(),p.collection(),p.epoch(),"",p.fetchScope(),true,false);
    refused(new PeriodicDeltaQuality(broken,f.plan,f.journal,never,NOW).compare(events,full),"profile");
  }

  @Test void vetoDuringFullReadInvalidatesEarlierReconstruction(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var full = f.snapshot();
    var before = f.journal.read(f.partition);
    var veto = bench(f,new Proofs(f,events,full) {
      @Override public JsonNode current(Mode mode) {
        if (mode == FULL_SNAPSHOT && generation() == 1) revokeRebuilt();
        return super.current(mode);
      }
    });
    refused(veto.compare(events,full),"fence");
    refused(veto.compare(events,full),"REBUILT");
    check(before.equals(f.journal.read(f.partition)));
  }

  @Test void rebuiltRevokedDuringLastFullSnapshotReadBlocksBothExports(@TempDir Path dir) {
    checkLateVeto(dir,false);
  }

  @Test void interruptionAfterVetoBeforeLastFullSnapshotReplyCannotResumePositive(@TempDir Path dir) {
    checkLateVeto(dir,true);
  }

  private static void checkLateVeto(Path dir,boolean interrupt) {
    class Crash extends Error {}
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var left = f.proof.deepCopy().put("captureHash",h(events));
    var full = independentSnapshot(f);
    var right = f.proof.deepCopy().put("captureHash",h(full));
    var before = f.journal.read(f.partition);
    int effects = f.effects;
    complete(bench(f,new Proofs(left,right)).compare(events,full));
    var reads = new ArrayList<Mode>();
    var owner = new Proofs(left,right) {
      @Override public JsonNode current(Mode mode) {
        var answer = super.current(mode);
        if (generation() == 1) check(answer.equals(mode == REBUILT ? left : right));
        // Only the final fence returns to REBUILT after reading the full capture.
        boolean lastFull = mode == FULL_SNAPSHOT && reads.contains(FULL_SNAPSHOT) && reads.getLast() == REBUILT;
        reads.add(mode);
        if (lastFull) {
          revokeRebuilt();
          if (interrupt) throw new Crash();
        }
        return answer;
      }
    };
    var reader = bench(f,owner);
    if (interrupt) {
      assertThrows(Crash.class,() -> reader.compare(events,full));
    } else {
      var report = reader.compare(events,full);
      refused(report,"fence");
      check("UNPROVEN".equals(str(report,"reason")) && report.required("ruleDifferences").isEmpty()
          && !report.has("firstDifference"));
    }
    check(owner.generation() == 2 && reads.subList(reads.size()-3,reads.size())
        .equals(List.of(FULL_SNAPSHOT,REBUILT,FULL_SNAPSHOT)));
    var restarted = new PeriodicDeltaQuality(f.profile,f.plan,new LotJournal(dir,2_000_000),owner,NOW);
    refused(restarted.compare(events,full),"REBUILT");
    check(effects == f.effects && before.equals(f.journal.read(f.partition)));
  }

  @Test void busyCheckpointCannotBeUsedForExport(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var full = f.snapshot();
    var reader = bench(f,new Proofs(f,events,full));
    var before = f.journal.read(f.partition);
    refused(f.journal.update(f.partition,state -> reader.compare(events,full)),"fence");
    complete(reader.compare(events,full));
    check(before.equals(f.journal.read(f.partition)));
  }

  @Test void missingSharedGenerationRefusesEvenValidCaptures(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var full = f.snapshot();
    var owner = new Proofs(f,events,full) {
      @Override public long generation() { return 0; }
      @Override public JsonNode current(Mode mode) { throw new AssertionError("unfenced read"); }
    };
    refused(bench(f,owner).compare(events,full),"fence");
  }

  @Test void journalChangeAtFinalFenceSuppressesBothExports(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var full = f.snapshot();
    var seen = EnumSet.noneOf(Mode.class);
    var bench = bench(f,new Proofs(f,events,full) {
      @Override public JsonNode current(Mode mode) {
        if (mode == REBUILT && seen.contains(FULL_SNAPSHOT))
          f.journal.update(f.partition,s -> s.put("reconciliationRequired",true));
        seen.add(mode);
        return super.current(mode);
      }
    });
    refused(bench.compare(events,full),"fence");
    check(f.journal.read(f.partition).required("reconciliationRequired").booleanValue());
    refused(bench.compare(events,full),"REBUILT");
  }

  @Test void sameHistogramAndRuleResultsDoNotHideSwappedValues(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.capture(REBUILT,item(1,2,"A"),item(2,2,"B"));
    var full = f.capture(FULL_SNAPSHOT,item(3,1,"Gamma"),item(2,2,"A"),item(1,2,"B"));
    var bad = compare(f,events,full);
    mismatch(bad,"/resolved/synthetic-1/mapped/cells/3/original");
    check(bad.at("/REBUILT/index/measuresHash").equals(bad.at("/FULL_SNAPSHOT/index/measuresHash"))
        && bad.required("ruleDifferences").isEmpty());
  }
}
