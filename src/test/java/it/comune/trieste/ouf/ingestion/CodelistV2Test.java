package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import org.junit.jupiter.api.Test;

class CodelistV2Test {
  static final Path ROOT=Path.of("contracts","ouf.codelist.v2");
  static ObjectNode read(String name)throws Exception{
    return (ObjectNode)parse(Files.readAllBytes(ROOT.resolve(name)));
  }

  static CodelistV2 verify(JsonNode vector){
    var published=vector.required("published");
    CodelistV2.publication(published);
    var manifest=vector.required("manifest");
    CodelistV2Index.checkManifest(manifest);
    var pages=vector.required("pages");
    CodelistV2.check(pages.size()==manifest.get("pages").size(),"CODELIST_INCOMPLETE");
    var index=new CodelistV2Index(manifest,(i,d)->pages.get(i),Long.MAX_VALUE);
    return new CodelistV2(published,vector.get("receipt"),vector.get("evidence"),index,true);
  }

  @Test void allCasesAndIndependentRejections()throws Exception{
    int cases=0,rejections=0;
    try(var files=Files.list(ROOT.resolve("vectors"))){
      for(var file:files.sorted().toList()){
        var vector=read("index.json").setAll(read("vectors/"+file.getFileName()));
        var resolver=verify(vector);
        for(var test:vector.required("cases")){
          var actual=resolver.resolve(test.required("input"));
          CodelistV2.schema("value",actual);
          assertTrue(actual.equals(test.required("expected")),"case "+(++cases));
        }
        for(var rejection:vector.required("reject")){
          var changed=vector.deepCopy();
          var path=str(rejection,"path");
          int split=path.lastIndexOf('/');
          var parent=changed.at(path.substring(0,split));
          String key=path.substring(split+1);
          if(parent.isObject())((ObjectNode)parent).set(key,rejection.required("set"));
          else ((com.fasterxml.jackson.databind.node.ArrayNode)parent).set(Integer.parseInt(key),rejection.required("set"));
          var error=assertThrows(IllegalArgumentException.class,()->verify(changed));
          assertEquals(str(rejection,"error"),error.getMessage());
          rejections++;
        }
      }
    }
    assertEquals(49,cases);
    assertEquals(14,rejections);
  }

  @Test void spentWaitKeepsItsIncidentUntilProgressOrRevocation(){
    long now=100000;
    var state=obj().put("codelistV1",true).put("codelistV2",true).put("attempts",127).put("start",now-10);
    LotRetry.claim(state,"first",now,90);
    LotRetry.pause(state,new LotFailure(LotFailure.Reason.SERVICE,null),now+1);
    var restarted=(ObjectNode)parse(canonical(state));
    assertTrue(LotRetry.spent(restarted));
    assertEquals(LotRetry.State.WAITING,LotRetry.state(restarted,now+900));
    assertEquals(LotRetry.State.READY,LotRetry.state(restarted,now+901));
    LotRetry.claim(restarted,"second",now+901,90);
    assertTrue(LotRetry.spent(restarted));
    assertEquals(129,restarted.get("attempts").asInt());
    LotRetry.pause(restarted,new LotFailure(LotFailure.Reason.SERVICE,java.time.Duration.ofHours(3)),now+902);
    assertEquals(LotRetry.State.WAITING,LotRetry.state(restarted,now+10000));
    LotRetry.close(restarted,LotFailure.Reason.REVOKED,now+10000);
    assertEquals(LotRetry.State.CLOSED,LotRetry.state(restarted,now+30000));
  }

  @Test void negotiation()throws Exception{
    var cases=parse(Files.readAllBytes(ROOT.resolve("negotiation.json")));
    for(var test:cases){
      var message=test.required("message");
      String result=CodelistV2.negotiate(message,str(message,"stage"),str(test,"pinned"),test.required("supportsV2").booleanValue());
      assertEquals(str(test,"expected"),result);
    }
    for(var extensions:java.util.List.of(arr(),arr().add(CodelistV2.PROFILE).add(CodelistV2.PROFILE),
        arr().add(CodelistResolver.PROFILE).add(CodelistV2.PROFILE))){
      var message=obj().put("stage","CHECK");
      message.set("extensions",extensions);
      assertEquals("CODELIST_VERSION_UNSUPPORTED",CodelistV2.negotiate(message,"CHECK",CodelistV2.PROFILE,true));
    }
  }

  @Test void normalizedEmptySkipsOnlyEmptyRoutes()throws Exception{
    var labels=read("index.json").setAll(read("vectors/04-label.json"));
    var blank=obj().put("field","code").put("original"," \u2009 ");
    assertEquals("FIELD_MISSING",verify(labels).resolve(arr().add(blank)).path("reason").textValue());
    var optional=read("index.json").setAll(read("vectors/09-optional.json"));
    var resolver=verify(optional);
    var input=optional.at("/evidence/observations/0/input");
    var main=arr().add(input.get(0));
    var withBlank=main.deepCopy().add(blank.deepCopy().put("field","title"));
    assertTrue(without(resolver.resolve(main),"originals").equals(without(resolver.resolve(withBlank),"originals")));
  }

  @Test void originIsExactAndAuthorityCannotContainPath()throws Exception{
    for(String suffix:java.util.List.of("REGISTRY.example","registry.example/")){
      ObjectNode f=read("index.json").setAll(read("vectors/10-time.json"));
      f.withObject("/published/rule/identityPolicy").put("authority","https://"+suffix);
      CodelistV2ScaleTest.seal(f);
      if(suffix.endsWith("/"))assertThrows(IllegalArgumentException.class,()->verify(f));
      else {
        var resolver=verify(f);
        var example=f.get("cases").valueStream().filter(c->c.get("expected").has("stableIri")).findFirst().orElseThrow();
        assertFalse(resolver.resolve(example.get("input")).has("stableIri"));
      }
    }
  }
}
