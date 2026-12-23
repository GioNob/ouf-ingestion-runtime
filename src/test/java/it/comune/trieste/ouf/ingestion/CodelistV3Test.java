package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import org.junit.jupiter.api.Test;

class CodelistV3Test {
  static final Path ROOT=Path.of("contracts/ouf.codelist.v3");
  static ObjectNode read(String file)throws Exception{
    return (ObjectNode)parse(Files.readAllBytes(ROOT.resolve(file)));
  }
  @Test void contract()throws Exception{
    int cases=0,rejections=0;
    try(var files=Files.list(ROOT.resolve("vectors"))){
      for(var file:files.sorted().toList()){
        var vector=read("index.json").setAll(read("vectors/"+file.getFileName()));
        var resolver=CodelistV2Test.verify(vector);
        for(var test:vector.required("cases")){
          var actual=resolver.resolve(test.required("input"));
          CodelistV2.schema("value",actual);
          assertTrue(actual.equals(test.required("expected")),"case "+(++cases));
        }
        for(var rejection:vector.required("reject")){
          var changed=vector.deepCopy();
          String path=str(rejection,"path");
          int split=path.lastIndexOf('/');
          ((ObjectNode)changed.at(path.substring(0,split))).set(path.substring(split+1),rejection.required("set"));
          var error=assertThrows(IllegalArgumentException.class,()->CodelistV2Test.verify(changed));
          assertEquals(str(rejection,"error"),error.getMessage());
          rejections++;
        }
      }
    }
    assertEquals(53,cases);
    assertEquals(48,rejections);
  }

  @Test void negotiation()throws Exception{
    for(var t:parse(Files.readAllBytes(ROOT.resolve("negotiation.json")))){
      var message=t.required("message");
      assertEquals(str(t,"expected"),CodelistV2.negotiate(message,str(message,"stage"),str(t,"pinned"),
          t.path("supportsV2").asBoolean(),t.path("supportsV3").asBoolean()));
    }
  }

  static ObjectNode upgrade(ObjectNode f)throws Exception{
    var manifest=f.withObject("/manifest").put("contract","ouf.codelist.manifest.v3");
    for(int i=0;i<f.get("pages").size();i++){
      var page=f.withObject("/pages/"+i).put("contract","ouf.codelist.page.v3");
      manifest.withObject("/pages/"+i).put("pageHash",h(page));
    }
    manifest.put("indexHash",h(without(manifest,"indexHash")));
    var pub=f.withObject("/published").put("contract","ouf.codelist.rule.v3");
    var rule=pub.withObject("/rule").put("unmatchedPolicy","CONTINUE");
    var pack=read("manifest.json");
    for(String k:java.util.List.of("engineHash","listsHash"))rule.set(k,pack.get(k));
    rule.set("indexHash",manifest.get("indexHash"));
    for(var route:rule.get("routes")){
      var r=(ObjectNode)route;
      boolean label="LABEL".equals(str(r,"criterion"));
      r.put("comparison",label?"G14":"EXACT");
      if(label)r.withObject("/normalization").put("algorithm","G14");
    }
    var receipt=f.withObject("/receipt").put("contract","ouf.codelist.receipt.v3");
    receipt.set("indexHash",manifest.get("indexHash"));
    for(String k:java.util.List.of("distinct","rows"))
      receipt.putObject(k).put("positive",1).put("negative",0).put("missing",0).put("doubt",0).put("total",1);
    CodelistV2ScaleTest.seal(f);
    return f;
  }

  @Test void repeatedRowsReuseOneSearchPerTuple()throws Exception{
    var vector=read("index.json").setAll(read("vectors/04-label.json"));
    var resolver=CodelistV2Test.verify(vector);
    var engine=org.springframework.test.util.ReflectionTestUtils.getField(resolver,"engine");
    var index=org.mockito.Mockito.spy((ouf.codelist.bounds.CellIndex)
        org.springframework.test.util.ReflectionTestUtils.getField(engine,"index"));
    org.springframework.test.util.ReflectionTestUtils.setField(engine,"index",index);
    for(int i=0;i<100000;i++){
      var input=vector.at("/cases/"+(i%3)+"/input").deepCopy();
      ((ObjectNode)input.get(0)).put("original","synthetic-"+(i%3));
      resolver.resolve(input);
    }
    org.mockito.Mockito.verify(index,org.mockito.Mockito.times(3)).resolve(org.mockito.Mockito.any(),org.mockito.Mockito.any());
  }

  static ObjectNode lotVector()throws Exception{
    try(var in=CodelistV3Test.class.getResourceAsStream("/codelist-v2-lot/depends-on.json")){
      return upgrade((ObjectNode)parse(in.readAllBytes()));
    }
  }
  // Bind the bundle and its archived model again after any change to the rule or to the plan.
  static ObjectNode seal(ObjectNode f){
    CodelistV2ScaleTest.seal(f);
    var bundle=f.withObject("/bundle");
    var model=f.withObject("/model");
    var pub=f.withObject("/published");
    var rule=pub.get("rule");
    var leaf=bundle.withObject("/include/1/codelist");
    leaf.setAll(pub);
    model.withObject("/plan/leaves/1/codelist").setAll(pub);
    var pin=CodelistV2RuntimeTest.pin(rule);
    model.withObject("/plan").putArray("valueMaps").add(pin);
    bundle.putArray("valueMaps").add(pin);
    var binding=model.withObject("/result/binding").put("planHash",h(model.get("plan")))
        .put("basisHash",h(without(model,"result")));
    model.withObject("/result/approval").set("basisHash",binding.get("basisHash"));
    leaf.withObject("/approval").set("basisHash",binding.get("basisHash"));
    bundle.withObject("/model").set("approval",model.at("/result/approval"));
    bundle.withObject("/model").set("binding",binding);
    bundle.put("bundleHash",h(without(bundle,"bundleHash")));
    f.withObject("/lot").set("bundleHash",bundle.get("bundleHash"));
    return bundle;
  }

  @Test void lotAndProtectedProofs()throws Exception{
    var f=lotVector();
    var bundle=seal(f);
    var lot=f.withObject("/lot");
    var rule=f.at("/published/rule");
    var cache=new CodelistIndexCache(new CodelistV2ScaleTest.Artifacts(f),true);
    var archive=LotVectors.archive(f.get("model"),bundle);
    assertThrows(CodelistExchange.Refusal.class,()->new MappingPlan(bundle,archive,null,false,cache));
    cache.v3=true;
    var plan=new MappingPlan(bundle,archive,null,false,cache);
    var rows=arr();
    var messages=arr();
    var property=str(rule.get("target"),"propertyIri");
    var records=f.withArray("records");
    String date=str(rule.get("validity"),"field").substring(1);
    ((ObjectNode)records.get(1)).set(date,records.get(2).required(date));
    ((ObjectNode)records.get(5)).remove(str(rule.at("/routes/1"),"field").substring(1));
    for(var raw:records){
      int ordinal=rows.size();
      var row=new LotCells(plan,java.util.Map.of()).read(MappingExchange.item(raw,ordinal),true)
          .put("ordinal",ordinal).put("page",0).put("offset",ordinal);
      row.set("position",MappingExchange.position(plan,lot));
      var cell=row.at("/cells/1");
      var proof=cell.required("resolution");
      boolean doubt="DOUBT".equals(str(proof,"class"));
      assertEquals(doubt,has(cell.get("warnings"),JSON.getNodeFactory().textNode("DOUBT")));
      assertEquals(doubt,proof.has("alternatives"));
      for(var part:row.required("contributions")){
        var entry=LotHandoff.build(plan,lot,row,part,MappingExchange.metadata(lot,row,part));
        var payload=entry.message().required("payload");
        if(rule.at("/target/node").equals(payload.at("/lotOccurrence/node"))){
          assertEquals(proof,payload.required("codeResolutions").required(property));
          assertEquals("POSITIVE".equals(str(proof,"class")),payload.required("canonicalPayload").has(property));
        }else assertFalse(payload.has("codeResolutions"));
        messages.add(entry.message());
      }
      rows.add(row);
    }
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    var outcome=LotQuality.measure(bundle,lot,rows,messages,refs,obj());
    assertEquals("COMPLETE",str(outcome,"status"));
    assertTrue(outcome.get("reviews").isEmpty());
    assertTrue(outcome.path("anomalies").findValuesAsText("code").contains("DOUBT"));
    var summary=outcome.at("/measures/1/summary");
    assertEquals(14,summary.at("/rows/total").intValue());
    assertEquals(11,summary.at("/distinct/total").intValue());
    assertEquals(3,summary.at("/rows/positive").intValue());
    assertEquals(1,summary.at("/rows/missing").intValue());
    assertEquals(7,summary.at("/rows/negative").intValue());
    assertEquals(1,summary.at("/distinct/missing").intValue());
    assertEquals(6,summary.at("/distinct/negative").intValue());
    assertEquals(3,summary.at("/rows/doubt").intValue());
    assertEquals(2,summary.at("/distinct/doubt").intValue());
    assertEquals(3,outcome.at("/pendingSummary/occurrences").intValue());
    assertTrue(summary.findValues("originals").isEmpty() && summary.findValues("alternatives").isEmpty());
  }
}
