package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;

class SourceFetchContractTest {
  static Stream<Arguments> vectors()throws Exception{
    var file=Path.of("contracts/ouf.source-fetch.v1/vectors.json");
    return JSON.readTree(Files.readAllBytes(file)).valueStream().map(v->Arguments.of(str(v,"id"),v));
  }

  @ParameterizedTest(name="{0}") @MethodSource("vectors")
  void gatewayRequest(String id,JsonNode vector){
    var request=vector.required("request");
    Map<String,Object> parameters=JSON.convertValue(request.required("parameters"),new TypeReference<>(){});
    String binding=str(request,"bindingRef"),correlation=str(request,"correlationId");
    var input=request.required("parameters");
    if("SNAPSHOT".equals(input.path("mode").textValue()) && input.has("cursor")){
      var page=obj().put("hasMore",true).put("snapshotComplete",false);
      page.set("next",input.required("cursor"));
      if(vector.has("error") && "bad-cursor".equals(id))
        assertThrows(IllegalArgumentException.class,()->MappingInput.nextSnapshot(page));
      else assertEquals(str(input,"cursor"),MappingInput.nextSnapshot(page));
    }
    if(vector.has("error")){
      var failure=assertThrows(RuntimePorts.GatewayFailure.class,
          ()->ExecutionGatewayClient.sourceRequest(binding,parameters,correlation));
      assertEquals("ING_"+str(vector,"error"),failure.safeCode());
      return;
    }
    JsonNode sent=JSON.valueToTree(ExecutionGatewayClient.sourceRequest(binding,parameters,correlation));
    assertEquals(request,sent);
    // Gateway owns URL encoding. Its decoded query must recover exactly our JSON parameters.
    var expected=obj().put("resource","ITEMS").put("collection","records");
    for(String pair:str(vector,"query").split("&")){
      var parts=pair.split("=",2);
      String value=URLDecoder.decode(parts[1],StandardCharsets.UTF_8);
      switch(parts[0]){
        case "fields" -> expected.set("fields",JSON.valueToTree(value.split(",",-1)));
        case "limit" -> expected.put("limit",Integer.parseInt(value));
        default -> expected.put(parts[0],value);
      }
    }
    assertEquals(expected,sent.required("parameters"));
    if("SNAPSHOT".equals(expected.path("mode").textValue()) && expected.has("fields")){
      var fields=expected.required("fields").valueStream().map(JsonNode::textValue).toList();
      var snapshot=MappingInput.snapshotParameters(str(expected,"collection"),expected.required("limit").intValue(),
          fields,expected.path("cursor").textValue());
      assertEquals(parameters,snapshot);
    }
  }
}
