package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import java.nio.file.*;

class CodelistResolverTest {
  static final Path ROOT=Path.of("contracts","ouf.codelist.v1");
  static JsonNode vector(int number)throws Exception{
    try(var files=Files.list(ROOT.resolve("vectors"))){
      return parse(Files.readAllBytes(files.sorted().toList().get(number-1).resolve("case.json")));
    }
  }
  static CodelistResolver resolver(JsonNode v){
    return new CodelistResolver(v.required("published"),v.required("descriptor"),v.required("index"),v.get("localMap"));
  }
  @Test void semanticPagesAreBoundToThePublishedIndex()throws Exception{
    var vector=vector(6);
    var index=vector.required("index");
    var pin=vector.at("/published/rule/vocabulary");
    var manifest=without(index,"concepts").put("indexHash",h(index)).put("order","IRI_UTF16");
    var pages=manifest.putArray("pages");
    for(var concept:index.required("concepts")){
      pages.addObject().put("ordinal",pages.size()-1).put("count",1).put("hash",h(arr().add(concept)));
    }
    assertEquals(index,CodelistSemanticClient.assemble(pin,manifest,
        (ordinal,hash)->arr().add(index.required("concepts").get(ordinal.intValue()))));
    assertThrows(IllegalArgumentException.class,()->CodelistSemanticClient.assemble(pin,manifest,
        (ordinal,hash)->arr().add(obj())));
  }
  @Test void manifest()throws Exception{
    var files=parse(Files.readAllBytes(ROOT.resolve("manifest.json"))).required("files");
    assertEquals(31,files.size());
    for(var file:files.properties())assertEquals(file.getValue().textValue(),digest(Files.readAllBytes(ROOT.resolve(file.getKey()))));
  }
  @Test void V03toV15_V18_V20_V36_allVectorsAndMutations()throws Exception{
    for(int i=1;i<=18;i++){
      var v=vector(i);
      verify(v);
      for(var mutation:v.path("reject")){
        var invalid=v.deepCopy();
        String path=str(mutation,"path");
        var pointer=com.fasterxml.jackson.core.JsonPointer.compile(path);
        var parent=invalid.at(pointer.head());
        if(parent instanceof com.fasterxml.jackson.databind.node.ArrayNode array){
          int index=pointer.last().getMatchingIndex();
          assertTrue(index>=0 && index<array.size(),path);
          if(mutation.has("remove"))array.remove(index);else array.set(index,mutation.required("set"));
        }else{
          var object=(ObjectNode)parent;
          String key=pointer.last().getMatchingProperty();
          if(mutation.has("remove"))object.remove(key);else object.set(key,mutation.required("set"));
        }
        assertThrows(RuntimeException.class,()->verify(invalid),path);
      }
    }
  }
  private static void verify(JsonNode v){
    CONTRACTS.validateDefinition(CodelistResolver.BASE+"mapping-bundle.v1.codelist-v1.schema.json","valueMap",v.required("descriptor"));
    if(!v.has("published")){
      var entry=v.at("/descriptor/definition/entries/0");
      require(v.required("input").equals(entry.required("code")) && v.required("expected").equals(entry.required("concept")));
      return;
    }
    var resolver=resolver(v);
    for(String k:List.of("proposal","evidence","receipt","summary"))
      CONTRACTS.validate(CodelistResolver.BASE+"codelist."+k+".v1.schema.json",v.required(k));
    var snapshot=obj();
    for(String name:List.of("schemeIri","edition","revisionId","concepts"))snapshot.set(name,v.required("index").required(name));
    require(h(snapshot).equals(v.at("/published/rule/vocabulary/snapshotHash").textValue()));
    require(h(v.required("receipt")).equals(v.at("/published/verification/receiptHash").textValue()));
    for(String k:List.of("field","status","rows","distinct"))
      require(v.required("receipt").required(k).equals(v.required("summary").required(k)));
    if(v.has("update")){
      require(v.at("/published/approval/delegateAdditiveUpdates").asBoolean());
      for(String k:List.of("verified","existingMatchesUnchanged","additiveOnly"))require(v.required("update").path(k).asBoolean());
    }
    for(var c:v.required("cases")){
      var input=c.required("input");
      var actual=resolver.resolve(input.required("original"),input.path("observedAt").textValue(),input::path);
      CONTRACTS.validate(CodelistResolver.BASE+"codelist.value.v1.schema.json",actual);
      require(actual.equals(c.required("expected")));
    }
    if(v.has("outcome")){
      require(h(without(v.get("outcome"),"outcomeHash")).equals(v.at("/outcome/outcomeHash").textValue()));
      var handoff=v.required("handoff");
      CONTRACTS.validateDefinition(CodelistResolver.BASE+"lot-outcome.v1.codelist-v1.schema.json","lotHandoff",handoff);
      var payload=handoff.required("payload");
      require(h(payload).equals(handoff.at("/item/payloadHash").textValue()));
      var digest=h(CodelistValue.content(payload.required("canonicalPayload"),payload.required("codeResolutions")));
      require(digest.equals(v.at("/contentHashes/contentHash").textValue()));
      require(digest.equals(v.at("/contentHashes/canonicalContentHash").textValue()));
    }
    for(String k:List.of("request","completion"))if(v.has(k))CONTRACTS.validate(CodelistRecoveryWorker.SCHEMA,v.get(k));
    if(v.has("request"))require(CodelistRecoveryWorker.key(v.get("request")).equals(v.at("/request/idempotencyKey").textValue()));
  }
  @Test void V07_asciiOnly(){
    var p=obj().put("case","UPPER_ASCII").put("spaces","COLLAPSE_ASCII");
    assertEquals("A B\u00e0",CodelistNormalization.apply(p," \ta\r\n b\u00e0 "));
    p.put("leadingZeros","STRIP");
    assertEquals("0",CodelistNormalization.apply(p,"000"));
    assertNull(CodelistNormalization.apply(p,"\u0660"));
  }
}
