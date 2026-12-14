package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** One private C7 projection, built only from a freshly verified PeriodicDeltaBase reconstruction. */
final class PeriodicDeltaMeasures {
  // API field names are JSON pointers. This reserved name covers lot-wide totals and rules.
  private static final String LOT = "$lot";
  private final TreeMap<String,JsonNode> manifest = new TreeMap<>();
  private final Map<String,JsonNode> origins = new HashMap<>();
  private final ArrayNode rows = arr();
  private final ObjectNode resolved = obj();

  ObjectNode extract(ObjectNode run) {
    for (var record : run.required("records")) collect(record);
    for (var record : run.required("excluded")) collect(record);
    var bundle = run.required("bundle");
    var lot = run.required("lot");
    require(bundle.required("scope").equals(lot.required("scope"))
        && bundle.required("bundleHash").equals(lot.required("bundleHash"))
        && LotFeed.position(bundle.at("/model/revision")) == LotFeed.position(lot.required("revision")));
    String ref = "synthetic:" + str(run,"captureHash") + "/";
    var refs = new LotQuality.Evidence(ref+"trace",ref+"measure",ref+"duplicate",ref+"raw",ref+"distinct");
    var evidence = obj();
    var outcome = LotQuality.measureVerified(bundle,lot,rows,manifest,refs,evidence);
    var nativeProof = run.putObject("native").put("lotHash",h(lot));
    nativeProof.set("manifest",JSON.valueToTree(manifest.values()));
    nativeProof.set("references",JSON.valueToTree(refs));
    nativeProof.set("evidence",evidence);
    nativeProof.set("outcome",outcome);

    var measures = project(bundle,outcome,evidence,run.putObject("rules"));
    run.set("resolved",resolved);
    run.set("measures",measures);
    run.withObject("/index").put("measuresHash",h(measures));
    return run.put("status",str(outcome,"status"));
  }

  private void collect(JsonNode record) {
    var row = record.required("mapped");
    var provenance = record.required("provenance");
    var lineage = provenance.required("lineage");
    String id = str(record,"id");
    require(!resolved.has(id) && lineage.size() == row.path("contributions").size());
    if (!record.required("deleted").booleanValue()) rows.add(row);

    // Keep the full RAW/receipt/position chain in records. Resolve each technical lineage
    // locally to the specific contribution, even when several share a source row.
    var value = resolved.putObject(id);
    value.set("deleted",record.required("deleted"));
    value.set("revision",record.required("revision"));
    var mapped = row.<ObjectNode>deepCopy();
    mapped.remove(List.of("raw","rawHash","traceId","ordinal","page","offset"));
    var occurrences = value.putArray("occurrences");
    for (int i=0; i<lineage.size(); i++) {
      var item = lineage.required(i).required("item");
      var contribution = row.required("contributions").required(i);
      var projection = contribution.required("projection");
      var origin = arr().add(id).add(record.required("revision")).add(str(row,"group"))
          .add(str(projection,"node")).add(projection.required("step")).add(contribution.required("index"))
          .add(str(item,"typeCode"));
      require(manifest.put(str(item,"handoffId"),item) == null
          && origins.put(str(item,"lineageId"),origin) == null);
      occurrences.add(origin);
    }
    for (var cell : mapped.required("cells")) {
      if (!cell.has("lineageId")) {
        require(!cell.has("review") && !cell.has("listNotice"));
        continue;
      }
      var origin = origins.get(str(cell,"lineageId"));
      require(origin != null && id.equals(origin.get(0).textValue()) && origin.get(5).equals(cell.required("index")));
      ((ObjectNode)cell).remove("lineageId");
      ((ObjectNode)cell).set("origin",origin);
    }
    value.set("mapped",mapped);
    value.put("itemSha256",str(provenance,"itemSha256"));
  }

  private ArrayNode project(JsonNode bundle,JsonNode outcome,JsonNode evidence,ObjectNode decisions) {
    var fields = new TreeMap<String,ObjectNode>();
    var totals = obj();
    for (String key : List.of("rows","represented","excluded","duplicateRows","handoffCount","status"))
      totals.set(key,outcome.required(key));
    var blocks = totals.putArray("blocks");
    for (var block : outcome.required("blocks")) blocks.add(without(block,"evidenceRef"));
    fields.put(LOT,totals);
    for (var measure : outcome.required("measures")) {
      String field = str(measure,"field");
      var data = without(measure,"field");
      data.set("evidence",evidence.required(field));
      data.putArray("anomalies");
      data.putArray("reviews");
      require(fields.put(field,data) == null);
    }
    require(fields.size() == bundle.required("include").size()+1);
    for (var anomaly : outcome.required("anomalies"))
      fields.get(str(anomaly,"field")).withArray("anomalies").add(without(anomaly,"evidenceRef"));
    for (var review : outcome.required("reviews")) {
      String field = str(review,"field");
      var origin = origins.get(str(review,"lineageId"));
      require(origin != null && h(evidence.required(field).required("distinct")).equals(str(review,"distinctHash")));
      var decision = without(review,"lineageId");
      decision.remove(List.of("originalRef","distinctRef"));
      decision.set("origin",origin);
      fields.get(field).withArray("reviews").add(decision);
    }

    var results = new TreeMap<String,JsonNode>();
    for (var result : outcome.required("results"))
      require(results.put(str(result,"ruleHash"),without(result,"evidenceRef")) == null);
    var rules = new TreeMap<String,TreeMap<String,JsonNode>>();
    for (var rule : bundle.required("obligations")) {
      if (!"INGESTION".equals(str(rule,"owner"))) continue;
      String hash = h(rule);
      var decision = results.remove(hash);
      require(decision != null);
      decisions.putObject(hash).put("status",str(decision,"status"))
          .put("evidenceHash",ruleEvidence(str(rule,"code"),fields));
      var targets = rule.required("fields");
      if (targets.isEmpty()) targets = arr().add(LOT);
      for (var target : targets) {
        String field = target.textValue();
        require(fields.containsKey(field)
            && rules.computeIfAbsent(field,k -> new TreeMap<>()).put(hash,decision) == null);
      }
    }
    require(results.isEmpty());
    var measures = arr();
    fields.forEach((field,data) -> {
      measures.add(arr().add(field).addNull().add(data));
      if (rules.containsKey(field))
        rules.get(field).forEach((hash,result) -> measures.add(arr().add(field).add(hash).add(result)));
    });
    return measures;
  }

  // Two PASS decisions may still rest on different frequencies, keys or cardinalities.
  private String ruleEvidence(String code,TreeMap<String,ObjectNode> fields) {
    if ("VALUE_COVERAGE".equals(code)) {
      var values = new TreeMap<>(fields);
      values.remove(LOT);
      return h(JSON.valueToTree(values));
    }
    String attribute = switch (code) {
      case "KEY_COMPLETENESS_UNIQUENESS" -> "keyHash";
      case "INSTANCE_CARDINALITY" -> "cardinality";
      default -> throw invalid();
    };
    var inputs = arr();
    for (var row : rows) if (!row.has("excluded"))
      inputs.add(arr().add(str(row,"rootId")).add(row.get(attribute)));
    return h(inputs);
  }
}
