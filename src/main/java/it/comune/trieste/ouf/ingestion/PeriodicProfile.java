package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Install-time assignment, independent of the sender and of the periodic switch. */
@Component
final class PeriodicProfile {
  private final String tenant;
  private final JsonNode sources;

  PeriodicProfile(@Value("${ouf.ingestion.activation.tenant-id:}") String tenant,
                  @Value("${ouf.ingestion.mapping-bundle.periodic-assignments:}") String assignments) {
    this.tenant = tenant;
    // The empty string is also used by repositories constructed outside Spring.
    sources = parse((assignments.isBlank() ? "{}" : assignments).getBytes(StandardCharsets.UTF_8));
    require(sources.isObject() && (sources.isEmpty() || !tenant.isBlank()));
    sources.properties().forEach(entry -> {
      require(!entry.getKey().isBlank());
      var source = entry.getValue();
      require(source.isObject() && source.size() == 3);
      str(source, "typeCode");
      require(str(source, "collection").matches("[a-z][a-z0-9_-]{0,62}"));
      require(str(source, "bindingRef").matches("gateway://sources/[a-z0-9][a-z0-9-]{0,62}"));
    });
  }

  static PeriodicProfile empty() { return new PeriodicProfile("", ""); }

  boolean configured() { return !sources.isEmpty(); }

  boolean contains(String tenantId, String sourceId) {
    return tenant.equals(tenantId) && sources.has(sourceId);
  }

  boolean assigned(JsonNode scope) {
    return contains(str(scope, "tenant"), str(scope, "sourceId"))
        && str(sources.required(str(scope, "sourceId")), "typeCode").equals(str(scope, "typeCode"));
  }

  JsonNode scope(PublishedActivation activation) {
    require(contains(activation.tenantId(),activation.sourceId()));
    return obj().put("tenant",activation.tenantId()).put("sourceId",activation.sourceId())
        .put("typeCode",str(sources.required(activation.sourceId()),"typeCode"))
        .put("bundleRef",CanonicalRecordPipeline.bundleRef(activation.execution()))
        .put("bundleVersion",activation.execution().bundleVersion());
  }

  boolean matches(PublishedActivation activation, JsonNode scope) {
    if (!assigned(scope) || !activation.tenantId().equals(str(scope, "tenant"))
        || !activation.sourceId().equals(str(scope, "sourceId")) || activation.once()) return false;
    var config = sources.required(activation.sourceId());
    var bundle = JSON.<JsonNode>valueToTree(activation.execution().configuration().get("publishedBundle"));
    return str(config, "collection").equals(activation.verticalCollection())
        && str(config, "bindingRef").equals(activation.execution().bindingRef())
        && str(scope, "typeCode").equals(bundle.at("/semanticMapping/sourceType/typeCode").textValue())
        && "EXTERNAL_API".equals(bundle.at("/source/sourceKind").textValue())
        && "PULL".equals(bundle.at("/source/acquisitionMode").textValue())
        && "FULL_SNAPSHOT".equals(bundle.at("/syncProfile/bootstrap").textValue());
  }

  String tenant() { return tenant; }

  record Source(String tenant,String id,String typeCode) {
    boolean matches(JsonNode scope){
      return tenant.equals(str(scope,"tenant")) && id.equals(str(scope,"sourceId"))
          && typeCode.equals(str(scope,"typeCode"));
    }
  }

  java.util.List<Source> sources(){
    return sources.properties().stream()
        .map(e->new Source(tenant,e.getKey(),str(e.getValue(),"typeCode"))).toList();
  }

  String assignments() { return sources.toString(); }
}
