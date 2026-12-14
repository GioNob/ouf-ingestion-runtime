package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.Mode.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Clock;
import java.util.*;

/** In-memory qualification only. No activation, delivery, checkpoint or graph verdict. */
final class PeriodicDeltaQuality {
  /**
   * One positive generation shared by both live proofs. The owner advances it atomically
   * with every change to either proof, including revocation and restoration, without reuse.
   * generation() must be a nonblocking local read, also safe under the journal lock.
   */
  interface PairedWitness extends Witness {
    long generation();
  }

  private final Profile profile;
  private final MappingPlan plan;
  private final LotJournal journal;
  private final PairedWitness witness;
  private final Clock clock;

  PeriodicDeltaQuality(Profile profile, MappingPlan plan, LotJournal journal, PairedWitness witness, Clock clock) {
    this.profile = profile;
    this.plan = plan;
    this.journal = journal;
    this.witness = witness;
    this.clock = clock;
  }

  ObjectNode compare(JsonNode events,JsonNode snapshot) {
    var report = obj().put("status","BLOCKED");
    var differences = report.putObject("ruleDifferences");
    var pins = new EnumMap<Mode,JsonNode>(Mode.class);
    String stage = "profile";
    try {
      profile.check();
      stage = "fence";
      long generation = witness.generation();
      require(generation > 0);
      var reader = new PeriodicDeltaBase(profile,plan,journal,mode -> {
        var current = witness.current(mode);
        require(current != null);
        var pin = pins.computeIfAbsent(mode,k -> current.deepCopy());
        require(pin.equals(current));
        return pin;
      },clock);
      stage = REBUILT.name();
      require(events != null);
      var rebuilt = new PeriodicDeltaMeasures().extract(reader.reconstruct(REBUILT,events));
      stage = FULL_SNAPSHOT.name();
      require(snapshot != null);
      var full = new PeriodicDeltaMeasures().extract(reader.reconstruct(FULL_SNAPSHOT,snapshot));

      stage = "comparison";
      require(!rebuilt.required("captureHash").equals(full.required("captureHash"))
          && !rebuilt.at("/snapshot/snapshotId").equals(full.at("/snapshot/snapshotId")));
      String first = difference("",functional(rebuilt,pins.get(REBUILT)),functional(full,pins.get(FULL_SNAPSHOT)));
      compareRules(rebuilt,full,differences);
      if (first != null) report.put("firstDifference",first);
      report.set(REBUILT.name(),rebuilt);
      report.set(FULL_SNAPSHOT.name(),full);
      if (first == null && differences.isEmpty() && "COMPLETE".equals(str(rebuilt,"status"))
          && "COMPLETE".equals(str(full,"status"))) report.put("status","COMPLETE");
      else report.put("reason",first == null && differences.isEmpty() ? "QUALITY_BLOCKED" : "MISMATCH");
      stage = "fence";
      return fencedExport(pins,generation,report);
    } catch (RuntimeException invalid) {
      // Do not export even one positive side after a failed read, revocation or incomplete proof.
      var refused = obj().put("status","BLOCKED").put("stage",stage)
          .put("reason",invalid instanceof SnapshotRequired ? "SNAPSHOT_REQUIRED" : "UNPROVEN");
      refused.putObject("ruleDifferences");
      return refused;
    }
  }

  private ObjectNode fencedExport(Map<Mode,JsonNode> pins,long generation,ObjectNode report) {
    // Finish both live reads before taking the local lock. Either reply may already be stale.
    for (Mode mode : Mode.values()) require(pins.get(mode).equals(witness.current(mode)));
    String partition = LotJournal.partition(pins.get(REBUILT).at("/pair/grant/lot"));
    require(partition.equals(LotJournal.partition(pins.get(FULL_SNAPSHOT).at("/pair/grant/lot"))));
    // Read-only use of the partition lock. Both grants must still follow this one checkpoint.
    return journal.update(partition,state -> {
      for (var pin : pins.values()) PeriodicGeneration.next(pin.at("/pair/grant"),state);
      var checkpoint = PeriodicGeneration.saved(state).receipt(state,str(state.at("/jobs/checkpoint"),"receipt"));
      String hash = h(checkpoint);
      for (var pin : pins.values()) require(hash.equals(h(pin.required("checkpoint"))));
      profile.check();
      var now = clock.instant();
      for (var pin : pins.values())
        require(now.isBefore(time(pin,"baseExpiresAt")) && now.isBefore(time(pin.at("/pair/grant"),"expiresAt")));
      require(witness.generation() == generation);
      return report;
    });
  }

  private static ObjectNode functional(JsonNode run,JsonNode pin) {
    var common = obj();
    var grant = without(pin.at("/pair/grant"),"commandHash");
    grant.withObject("/lot").remove(List.of("lotId","ingestionRunId"));
    common.set("grant",grant);
    common.set("snapshot",without(run.required("snapshot"),"snapshotId"));
    for (String key : List.of("checkpoint","dependencies","bundle","resolved","coverage","rows","tombstones","measures","rules"))
      common.set(key,run.required(key));
    common.set("index",without(run.required("index"),"mode"));
    return common;
  }

  private static void compareRules(JsonNode rebuilt,JsonNode full,ObjectNode differences) {
    var left = rebuilt.required("rules");
    var right = full.required("rules");
    var hashes = new TreeSet<String>();
    left.fieldNames().forEachRemaining(hashes::add);
    right.fieldNames().forEachRemaining(hashes::add);
    for (String hash : hashes) if (!Objects.equals(left.get(hash),right.get(hash))) {
      var diff = differences.putObject(hash);
      diff.set(REBUILT.name(),left.get(hash));
      diff.set(FULL_SNAPSHOT.name(),right.get(hash));
    }
  }

  // First functional difference as a JSON pointer. Compare JSON integers by value (C1).
  private static String difference(String path,JsonNode a,JsonNode b) {
    if (a == null || b == null) return path;
    if (a.isObject() && b.isObject()) {
      var keys = new LinkedHashSet<String>();
      a.fieldNames().forEachRemaining(keys::add);
      b.fieldNames().forEachRemaining(keys::add);
      for (String key : keys) {
        String found = difference(path+"/"+key.replace("~","~0").replace("/","~1"),a.get(key),b.get(key));
        if (found != null) return found;
      }
      return null;
    }
    if (a.isArray() && b.isArray()) {
      for (int i=0; i<Math.max(a.size(),b.size()); i++) {
        String found = difference(path+"/"+i,a.get(i),b.get(i));
        if (found != null) return found;
      }
      return null;
    }
    if (a.isIntegralNumber() && b.isIntegralNumber()) return a.bigIntegerValue().equals(b.bigIntegerValue()) ? null : path;
    return a.equals(b) ? null : path;
  }
}
