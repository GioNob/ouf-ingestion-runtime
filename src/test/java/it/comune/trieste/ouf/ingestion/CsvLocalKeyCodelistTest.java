package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

/** A file with a local key and a controlled vocabulary, as Onboarding compiles it from synthetic data. */
class CsvLocalKeyCodelistTest {
  private static JsonNode fixture()throws Exception{
    try(var input=CsvLocalKeyCodelistTest.class.getResourceAsStream("/csv-local-key-codelist-v2.json")){
      return parse(input.readAllBytes());
    }
  }
  @Test void theNativeMappingKeepsThreeFieldsWithAVocabulary()throws Exception{
    var fixture=fixture();
    var candidate=fixture.required("candidate");
    var cache=spy(new CodelistIndexCache(null,true));
    cache.v2=true;
    doReturn(null).when(cache).compileV2(any(),any(),any(),any(),any(),any());
    var archive=MappingAuthority.candidateArchive(candidate,fixture.required("grant"));
    var plan=new MappingPlan(candidate.required("mapping"),archive,null,true,cache);
    assertTrue(plan.localKey && plan.controlled && plan.v2 && plan.csv);
    MappingInstallation.checkNative(candidate.required("publication"),plan);
    ObjectNode changed=candidate.required("publication").deepCopy();
    ((ObjectNode)changed.at("/semanticMapping/propertyMappings/1")).put("valueMapRef","urn:ouf:codelist:map:other");
    assertThrows(RuntimeException.class,()->MappingInstallation.checkNative(changed,plan));
    ObjectNode identity=candidate.required("publication").deepCopy();
    ((ObjectNode)identity.at("/semanticMapping/propertyMappings/1")).put("transform","IDENTITY");
    assertThrows(RuntimeException.class,()->MappingInstallation.checkNative(identity,plan));
  }
}
