package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/** C3/C4. No transport authority is conferred by a prepared request. */
final class PeriodicSlot {
  static final String PARTITION = "default";
  static final long MAX = 9007199254740991L;
  private PeriodicSlot() {}

  record Deadline(Instant dueAt, long skipped) {}

  static Deadline deadline(Instant origin, Instant next, int seconds, Instant now) {
    require(seconds > 0 && !next.isBefore(origin) && !now.isBefore(next)
        && next.getNano() == origin.getNano() && origin.getNano() % 1000 == 0
        && Duration.between(origin, next).getSeconds() % seconds == 0);
    long skipped = next.equals(origin) ? 0 : Duration.between(next, now).getSeconds() / seconds;
    return new Deadline(next.plusSeconds(skipped * seconds), skipped);
  }

  static JsonNode query(JsonNode scope) {
    return obj().put("partitionKey", PARTITION).set("scope", scope);
  }

  record Checkpoint(UUID scopeId, long generation, long sequence, UUID lot, UUID run, String outcome) {
    Checkpoint {
      valid(scopeId);
      require(generation >= 0 && generation < MAX && sequence >= 0 && sequence < MAX);
      if (sequence == 0) require(generation == 0 && lot == null && run == null && outcome == null);
      else {
        valid(lot);
        valid(run);
        require(generation > 0 && !lot.equals(run) && outcome != null && outcome.matches("sha256:[0-9a-f]{64}"));
      }
    }

    JsonNode base(JsonNode scope) {
      var base = obj().put("partitionKey", PARTITION).put("sequenceNo", sequence)
          .put("lotId", lot == null ? null : lot.toString())
          .put("ingestionRunId", run == null ? null : run.toString())
          .put("outcomeHash", outcome)
          .put("visibleHash", outcome == null ? null : h(arr().add("visible").add(outcome)));
      base.set("scope", scope);
      return base;
    }
  }

  static JsonNode request(PeriodicPreflight p, UUID publication, UUID receipt, Instant due,
      long revision, Checkpoint prior, JsonNode head, UUID lotId, UUID runId) {
    for (UUID id : new UUID[]{publication, receipt, lotId, runId}) valid(id);
    require(!lotId.equals(runId) && revision > 0 && revision <= MAX && due.getNano() % 1000 == 0);
    // Compare canonical values, including all nulls and exact field names, across JSON number widths.
    require(h(prior.base(p.scope())).equals(h(head)));
    var lot = obj().put("bundleHash", str(p.body(), "bundleHash")).put("revision", revision)
        .put("partitionKey", PARTITION).put("lotId", lotId.toString()).put("ingestionRunId", runId.toString())
        .put("sequenceNo", prior.sequence() + 1);
    lot.set("scope", p.scope());
    lot.set("baseVisibleHash", head.required("visibleHash"));
    var request = obj().put("publicationId", publication.toString()).put("receiptId", receipt.toString())
        .put("dueAt", due.toString()).put("scopeId", prior.scopeId().toString())
        .put("snapshotGeneration", prior.generation() + 1).put("commandHash", h(obj().set("lot", lot)));
    request.set("lot", lot);
    request.set("base", head);
    require(canonical(request).length <= PeriodicPreflight.MAX_BYTES);
    return request;
  }

  private static void valid(UUID id) {
    require(id != null && !id.equals(new UUID(0, 0)));
  }
}
