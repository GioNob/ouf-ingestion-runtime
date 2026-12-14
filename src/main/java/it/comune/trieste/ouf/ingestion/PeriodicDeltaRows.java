package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.PeriodicDeltaBase.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.*;

/** One source identity can have several mapped contributions. Keep every cell and occurrence. */
final class PeriodicDeltaRows {
  private record Row(String id, long revision, Instant changedAt, boolean deleted,
                     ObjectNode mapped, JsonNode provenance) {
    boolean excluded() { return mapped.has("excluded"); }

    // RAW and receipts are checked per acquisition in map(), before comparing functional content.
    boolean sameContent(Row other) {
      return deleted == other.deleted && changedAt.equals(other.changedAt)
          && provenance.required("itemSha256").equals(other.provenance.required("itemSha256"))
          && mapped.required("group").equals(other.mapped.required("group"))
          && mapped.path("excluded").equals(other.mapped.path("excluded"))
          && normalized(mapped).equals(normalized(other.mapped));
    }
  }

  private final MappingPlan plan;
  private final Profile profile;
  private final JsonNode grant;
  private final Map<String,String> changes = new TreeMap<>();
  private final SortedSet<String> activeRules = new TreeSet<>(), deleteRules = new TreeSet<>();
  private final Runnable fence;
  private final TreeMap<String,Row> base = new TreeMap<>();
  private final TreeMap<String,Row> result = new TreeMap<>();

  PeriodicDeltaRows(MappingPlan plan,Profile profile,JsonNode grant,Runnable fence) {
    this.plan = plan;
    this.profile = profile;
    this.grant = grant;
    this.fence = fence;
    grant.required("listChanges").properties().forEach(e -> changes.put(e.getKey(),e.getValue().textValue()));
    for (var rule : plan.bundle.required("obligations")) {
      String hash = h(rule);
      require(activeRules.add(hash));
      if (rule.required("fields").isEmpty()) deleteRules.add(hash);
    }
  }

  void load(JsonNode state) {
    for (var saved : state.required("rows")) {
      fence.run();
      var page = state.required("pages").required(saved.required("page").intValue());
      var origin = page.required("position");
      var evidence = arr();
      for (var index : saved.required("items")) {
        var job = state.at("/jobs/item-"+index.intValue());
        var message = state.required("handoffs").required(index.intValue());
        var item = evidence.addObject().put("lineageId",str(message.required("item"),"lineageId"));
        item.set("rawReceipt",job.required("rawReceipt"));
        item.set("message",message);
      }
      var row = map(state.required("lot"),origin,LotFeed.position(state.required("basePage")),
          saved,evidence,true);
      require(base.putIfAbsent(row.id,row) == null);
    }
  }

  void apply(Mode mode, PeriodicGeneration assigned, JsonNode capture) {
    if (mode == Mode.REBUILT) result.putAll(base);
    // Ordinals belong to the immutable capture, independent of delivery or retry order.
    var seen = new ArrayList<String>();
    for (var entry : capture.required("rows")) {
      fence.run();
      require(entry.isObject() && entry.size() == 7);
      int ordinal = Math.toIntExact(LotFeed.position(entry.required("ordinal")));
      if (ordinal > seen.size()) throw new SnapshotRequired();
      if (ordinal < seen.size()) {
        require(h(entry).equals(seen.get(ordinal)));
        continue;
      }
      seen.add(h(entry));
      var row = map(grant.required("lot"),capture.required("position"),assigned.basePage(),
          entry,entry.required("evidence"),false);
      require(entry.required("obligations").equals(JSON.valueToTree(obligations(row))));
      var prior = mode == Mode.REBUILT ? result.get(row.id) : base.get(row.id);
      if (prior == null) throw new SnapshotRequired();
      require(row.revision >= prior.revision && !row.changedAt.isBefore(prior.changedAt));
      if (row.revision == prior.revision) {
        require(row.sameContent(prior));
        if (mode == Mode.REBUILT) continue;
      } else {
        require(!prior.deleted);
        // Time-derived revisions are not a dense counter. The capture ordinals still must be dense.
        if (mode == Mode.REBUILT && !profile.revisionFromTime() && row.revision != prior.revision+1)
          throw new SnapshotRequired();
      }
      if (mode == Mode.FULL_SNAPSHOT) require(!result.containsKey(row.id));
      result.put(row.id,row);
    }
    if (!result.keySet().equals(base.keySet())) throw new SnapshotRequired();
  }

  private Set<String> obligations(Row row) {
    if (row.excluded()) return Set.of();
    return row.deleted ? deleteRules : activeRules;
  }

  // Re-run the native projection on original bytes. The Lake callback only checks existing receipts.
  private Row map(JsonNode lot,JsonNode position,long basePage,JsonNode entry,JsonNode evidence,
                  boolean saved) {
    byte[] raw = Base64.getDecoder().decode(str(entry,"raw"));
    require(digest(raw).equals(str(entry,"rawHash")) && raw.length > 0 && raw[0] == '{');
    var item = LotSource.tree(raw);
    LotSource.validate(item,profile.revisionFromTime());
    String id = str(item,"id");
    long revision = LotSource.revision(item,profile.revisionFromTime());
    boolean deleted = "DELETE".equals(str(item,"op"));
    var at = time(item,"changedAt");
    require(revision <= PeriodicSlot.MAX && (!deleted || profile.explicitDeletes())
        && (!item.has("revision") || LotFeed.position(item.required("revision")) <= PeriodicSlot.MAX)
        && (!item.path("properties").has("id") || id.equals(str(item.required("properties"),"id")))
        && !at.isAfter(time(position.required("snapshot"),"snapshotAt")));
    if (!saved) require(id.equals(str(entry,"id")) && revision == LotFeed.position(entry.required("revision")));
    var mapped = new LotCells(plan,changes).read(raw,true);
    require(!mapped.has("block") && id.equals(str(mapped,"rootId")) && evidence.isArray()
        && evidence.size() == mapped.path("contributions").size()
        && (mapped.has("excluded") ? !deleted && !mapped.has("contributions") : !evidence.isEmpty()));
    int ordinal = Math.toIntExact(LotFeed.position(entry.required("ordinal")));
    mapped.put("ordinal",ordinal).put("page",saved ? entry.required("page").intValue() : 0)
        .put("offset",saved ? entry.required("offset").intValue() : ordinal)
        .put("traceId",h(arr().add(lot).add(ordinal)));
    var provenance = obj().put("rawHash",digest(raw)).put("itemSha256",VerticalSourceAdapter.itemDigest(item))
        .put("lotHash",h(lot)).put("ordinal",ordinal);
    provenance.set("snapshot",position.required("snapshot"));
    if (mapped.has("excluded")) {
      // No handoff occurrence exists. Preserve the source position alongside the native group and reason.
      provenance.put("page",PeriodicGeneration.page(basePage,LotFeed.position(mapped.required("page"))))
          .set("offset",mapped.required("offset"));
    }
    var lineage = provenance.putArray("lineage");
    var working = mapped.deepCopy().put("basePage",basePage);
    working.set("position",position);
    for (var contribution : mapped.path("contributions")) {
      var proof = evidence.required(lineage.size());
      require(proof.isObject() && proof.size() == (saved ? 3 : 2));
      var metadata = LotSource.metadata(lot,working,contribution,
          (type,object,bytes,key) -> proof.required("rawReceipt"));
      require(metadata.lineageId().toString().equals(str(proof,"lineageId")));
      var message = LotHandoff.build(plan,lot,mapped,contribution,metadata).message();
      if (saved) require(h(message).equals(h(proof.required("message"))));
      var link = lineage.addObject().put("occurrenceRef",metadata.occurrenceRef());
      link.set("item",message.required("item"));
      link.set("rawReceipt",metadata.rawReceipt());
    }
    if (saved) require(h(mapped).equals(h(without(entry,"items"))));
    return new Row(id,revision,at,deleted,mapped,provenance);
  }

  // C7 functional values exclude run, page, ordinal, RAW references and technical lineage.
  private static JsonNode normalized(JsonNode row) {
    var cells = arr();
    for (var cell : row.required("cells"))
      cells.add(arr().add(str(cell,"field")).add(cell.required("index")).add(cell.path("value").isMissingNode()
          ? JSON.nullNode() : cell.required("value")));
    return cells;
  }

  ObjectNode export(Mode mode,JsonNode position,JsonNode checkpoint,String captureHash) {
    var out = obj().put("captureHash",captureHash).put("grantHash",h(grant));
    out.set("checkpoint",checkpoint);
    out.set("lot",grant.required("lot"));
    out.set("snapshot",position.required("snapshot"));
    out.set("dependencies",position.required("contractRefs"));
    out.set("bundle",plan.bundle.deepCopy());
    var rows = out.putArray("rows");
    var tombstones = out.putArray("tombstones");
    var coverage = out.putArray("coverage");
    var records = out.putArray("records");
    var excluded = out.putArray("excluded");
    for (var row : result.values()) {
      // Excluded identities still participate in continuity and completeness checks above.
      var record = (row.excluded() ? excluded : records).addObject()
          .put("id",row.id).put("revision",row.revision).put("deleted",row.deleted);
      record.set("mapped",row.mapped);
      record.set("provenance",row.provenance);
      if (row.excluded()) continue;
      var key = arr().add(row.id).add(row.revision);
      coverage.add(key.deepCopy().add(JSON.<JsonNode>valueToTree(obligations(row))));
      if (row.deleted) tombstones.add(key);
      else rows.add(key.add(h(normalized(row.mapped))));
      record.put("coverageProof",h(arr().add(coverage.get(coverage.size()-1)).add(row.provenance)));
    }
    // 69b and U own the remaining two hashes. This fragment can never attest a V verdict.
    out.putObject("index").put("profileHash",profile.profileHash()).put("scopeId",str(grant,"scopeId"))
        .put("sequenceNo",LotFeed.position(grant.at("/lot/sequenceNo")))
        .put("baseVisibleHash",str(grant.required("base"),"visibleHash")).put("mode",mode.name())
        .put("rowsHash",h(rows)).put("tombstonesHash",h(tombstones)).put("coverageHash",h(coverage));
    return out;
  }
}
