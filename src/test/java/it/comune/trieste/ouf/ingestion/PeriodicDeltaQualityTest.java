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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PeriodicDeltaQualityTest {
  private static PeriodicDeltaQuality bench(PeriodicDeltaFixture f,Witness witness) {
    return new PeriodicDeltaQuality(f.profile,f.plan,f.journal,witness,NOW);
  }

  private static ObjectNode compare(PeriodicDeltaFixture f,JsonNode events,JsonNode snapshot) {
    var left = f.proof.deepCopy().put("captureHash",h(events));
    var right = f.proof.deepCopy().put("captureHash",h(snapshot));
    return bench(f,m -> m == REBUILT ? left : right).compare(events,snapshot);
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

  @Test void independentRunsMatchPinnedMeasuresWithoutPublishing(@TempDir Path dir) throws Exception {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var left = f.proof.deepCopy().put("captureHash",h(events));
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
    var snapshot = f.snapshot();
    var right = f.proof.deepCopy().put("captureHash",h(snapshot));
    int effects = f.effects;
    var state = f.journal.read(f.partition);
    var report = bench(f,m -> m == REBUILT ? left : right).compare(events,snapshot);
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
        m -> split.proof.deepCopy().put("captureHash",h(m == REBUILT ? events : snapshot)),NOW);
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
    var pinned = bench(f,m -> f.proof.deepCopy().put("captureHash",h(m == REBUILT ? events : snapshot)));
    refused(pinned.compare(events,altered),"FULL_SNAPSHOT");
    check(before.equals(f.journal.read(f.partition)));
  }

  @Test void noReadsWithoutAllThreeSwitchesAndCompleteProfile(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var full = f.snapshot();
    Witness never = mode -> { throw new AssertionError("unexpected read"); };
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
    var left = f.proof.deepCopy().put("captureHash",h(events));
    var right = f.proof.deepCopy().put("captureHash",h(full));
    var veto = bench(f,m -> {
      if (m == REBUILT) return left;
      left.withObject("/AUTHORIZATION").put("allowed",false);
      return right;
    });
    refused(veto.compare(events,full),"fence");
    refused(veto.compare(events,full),"REBUILT");
    check(before.equals(f.journal.read(f.partition)));
  }

  @Test void journalChangeAtFinalFenceSuppressesBothExports(@TempDir Path dir) {
    var f = new PeriodicDeltaFixture(dir);
    var events = f.delta();
    var full = f.snapshot();
    var left = f.proof.deepCopy().put("captureHash",h(events));
    var right = f.proof.deepCopy().put("captureHash",h(full));
    var seen = EnumSet.noneOf(Mode.class);
    var bench = bench(f,m -> {
      if (m == REBUILT && seen.contains(FULL_SNAPSHOT))
        f.journal.update(f.partition,s -> s.put("reconciliationRequired",true));
      seen.add(m);
      return m == REBUILT ? left : right;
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
