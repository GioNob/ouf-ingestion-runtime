package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class HeldRowsTest {
  private final ObjectNode scope=obj().put("tenant","comune-prova").put("sourceId","fonte-prova").put("typeCode","PraticaProva");
  private final LotRows.Held held=new LotRows.Held(scope,false);
  private static final int LIMIT=2_097_152;

  @Test void canonicalVectors(){
    var vectors=Map.of("A-1","d88d9b428ed26c47b6c92883b5488bcae830b9f824bb1cc79c7c29f6c71503d9",
        "A-2","5444a9802322e6323e881241383f7db1232b6fd7abb8d5a675ad135ab67120e9",
        "A-3","fdfd2714f33cb687f3c06bbef3e49185a3d315e4860d80c9b686c0207d86f443",
        "Perch\u00e9/7","187682144bd368c56dae41dd341409e559ca5ce899e9c2d5f1506ee8d303d446");
    vectors.forEach((id,hash)->assertTrue(held.fingerprint(id).equals("sha256:"+hash)));
    assertFalse(held.fingerprint("Perch\u00e9/7").equals(held.fingerprint("Perche\u0301/7")));
    assertFalse(held.fingerprint("A-1").equals(held.fingerprint(" A-1")));
  }

  private static ObjectNode raw(JsonNode item){
    return obj().put("raw",Base64.getEncoder().encodeToString(canonical(item)));
  }
  private static ObjectNode drift(String id){
    return raw(obj().put("id",id)).put("quarantine","INCOMPATIBLE_DRIFT");
  }
  private static ObjectNode delete(String id){
    return raw(obj().put("id",id).put("revision",6).put("changedAt","2026-01-01T00:00:00Z").put("op","DELETE"))
        .put("tombstone",true).put("rootId",id);
  }

  @Test void c12TenThousandAndOneWithOnePresence(){
    var plan=LotVectors.plan("attesa");
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var rows=arr().add(obj().put("rootId","A-1"));
    for(int n=0;n<10_001;n++)rows.add(drift("held-"+n));
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    var out=LotQuality.measure(plan.bundle,lot,rows,arr(),refs,obj());
    var summary=out.required("heldRows");
    assertEquals(1,out.required("represented").intValue());
    assertEquals(10_001,summary.required("rows").intValue());
    assertEquals(0,summary.required("withoutId").intValue());
    assertFalse(summary.required("complete").booleanValue());
    assertEquals(10_000,summary.required("ids").size());
    assertTrue(canonical(out).length<=LIMIT);
    String previous="";
    for(var hash:summary.required("ids")){
      assertTrue(previous.compareTo(hash.textValue())<0);
      previous=hash.textValue();
    }
  }

  @Test void tenThousandHandoffsAndTenThousandOverlappingHolds(){
    var plan=LotVectors.plan("attesa");
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var rows=arr();
    var handoffs=arr();
    for(int n=0;n<10_000;n++){
      String id="object-"+n;
      rows.add(drift(id));
      rows.add(obj().put("rootId",id));
      var msg=handoffs.addObject();
      msg.set("lot",lot);
      var payload=msg.putObject("payload").put("n",n);
      msg.putObject("item").put("handoffId","handoff-"+n).put("payloadHash",h(payload));
    }
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    var out=LotQuality.measure(plan.bundle,lot,rows,handoffs,refs,obj());
    assertEquals(10_000,out.required("handoffCount").intValue());
    assertEquals(10_000,out.at("/heldRows/rows").intValue());
    assertTrue(out.at("/heldRows/complete").booleanValue());
    assertTrue(out.at("/heldRows/ids").isEmpty());
  }

  @Test void exactWireLimitKeepsDeletionThenExclusionBeforeOrdinaryHolds(){
    held.add(drift("A-1"));
    held.add(obj().put("rootId","A-2").put("excluded","rule"));
    held.add(delete("A-3"));
    held.add(drift("A-3"));
    held.add(drift("A-4"));
    var wire=obj().put("padding","").put("outcomeHash",h(arr()));
    var expected=obj().put("contract","ouf.held-rows.v1").put("rows",3).put("withoutId",0).put("complete",false);
    expected.putArray("ids").add(held.fingerprint("A-3"));
    expected.putArray("excludedIds").add(held.fingerprint("A-2"));
    wire.set("heldRows",expected);
    wire.put("padding","x".repeat(LIMIT-canonical(wire).length));
    wire.remove("heldRows");
    var actual=held.render(wire,LIMIT);
    assertTrue(expected.equals(actual));
    wire.set("heldRows",actual);
    assertEquals(LIMIT,canonical(wire).length);
    assertTrue(held.render(wire,LIMIT-1).required("excludedIds").isEmpty());
    assertTrue(held.render(wire,LIMIT-74).required("ids").isEmpty());
  }

  @Test void uncertainDeletionAndEqualRevisionRemainWhileAnOlderTimeDoesNot(){
    held.add(delete("A-1"));
    held.add(raw(obj().put("id","A-1").put("revision",6)).put("quarantine","UNCERTAIN_DELETE"));
    assertEquals(1,held.render(obj(),LIMIT).required("ids").size());
    var timed=new LotRows.Held(scope,true);
    timed.add(raw(obj().put("id","A-1").put("changedAt","2025-12-31T23:59:59Z")).put("quarantine","INVALID_TYPE"));
    timed.add(delete("A-1"));
    assertTrue(timed.render(obj(),LIMIT).required("ids").isEmpty());
  }

  @Test void hundredThousandRowsEvenWithOneIdentity(){
    var repeated=drift("A-3");
    for(int i=0;i<100_000;i++)held.add(repeated);
    var summary=held.render(obj(),LIMIT);
    assertEquals(100_000,summary.required("rows").intValue());
    assertFalse(summary.required("complete").booleanValue());
    assertEquals(1,summary.required("ids").size());
  }

  @Test void reserveMinimumWithoutLosingBuckets(){
    var plan=LotVectors.plan("attesa");
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var rows=arr().add(drift("held")).add(drift("held2")).add(drift("held3"));
    for(int i=0;i<20;i++){
      var row=rows.addObject().put("rootId","live"+i);
      row.putArray("cells").addObject().put("field","/nome").put("comparison","name"+i);
    }
    String base="ingestion:"+h(lot).substring(7)+":";
    var refs=new LotQuality.Evidence(base+"trace",base+"measure",base+"duplicate",base+"original",base+"distinct");
    var full=LotQuality.measure(plan.bundle,lot,rows,arr(),refs,obj());
    int limit=canonical(without(full,"heldRows")).length+50;
    var out=LotQuality.measure(plan.bundle,lot,rows,arr(),refs,obj(),null,false,limit);
    assertTrue(canonical(out).length<=limit);
    assertEquals(full.required("measures"),out.required("measures"));
    assertEquals(3,out.at("/heldRows/rows").asInt());
    assertFalse(out.at("/heldRows/complete").asBoolean());
    assertEquals(20,out.required("measures").valueStream().mapToInt(m->m.path("distinct").asInt()).sum());
  }

  @Test void fiftyBytesLeftAtTwoMiB(){
    var plan=LotVectors.plan("attesa");
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    String base="ingestion:"+h(lot).substring(7)+":";
    var refs=new LotQuality.Evidence(base+"trace",base+"measure",base+"duplicate",base+"original",base+"distinct");
    var measured=new LotQuality.Rows(plan.bundle,lot,false,null,false,LIMIT);
    for(int i=0;i<3;i++)measured.add(drift("held-"+i));
    for(int i=0;i<6400;i++){
      var row=obj();
      var cells=row.putArray("cells");
      for(String field:List.of("/sigla","/codice","/nome"))cells.addObject().put("field",field).put("comparison","v"+i);
      measured.add(row);
    }
    // One new bucket costs its canonical bytes plus a comma. A count going from 1 to 10 costs one byte.
    var sample=measured.finish(0,h(arr()),refs,obj());
    int extra=LIMIT-50-canonical(without(sample,"heldRows")).length;
    int cost=canonical(sample.at("/measures/0/distribution/0")).length+1;
    for(int i=0;i<extra/cost;i++)addName(measured,"extra"+i);
    for(int i=0;i<extra%cost;i++)for(int j=0;j<9;j++)addName(measured,"v"+i);
    var out=measured.finish(0,h(arr()),refs,obj());
    assertTrue(canonical(out).length<=LIMIT);
    assertFalse(out.at("/heldRows/complete").asBoolean());
    var previous=without(out,"heldRows");
    for(var result:previous.required("results"))((ObjectNode)result).put("evidenceRef",refs.measure());
    assertEquals(LIMIT-50,canonical(previous).length);
    for(var field:out.required("measures")){
      var buckets=field.required("distribution");
      assertEquals(field.required("distinct").asInt(),buckets.size());
      assertEquals(field.required("observations").asInt(),buckets.valueStream().mapToInt(b->b.required("count").asInt()).sum());
    }
  }

  private static void addName(LotQuality.Rows measured,String name){
    var row=obj();
    row.putArray("cells").addObject().put("field","/nome").put("comparison",name);
    measured.add(row);
  }

  @Test void csvMatchesTheOriginalCanonicalDocument(){
    var plan=LotVectors.plan("liste");
    var lot=CsvVectors.lot(plan);
    var bundle=obj().put("bundleHash",str(lot,"bundleHash"));
    bundle.set("scope",lot.required("scope"));
    bundle.putObject("model").set("revision",lot.required("revision"));
    bundle.putObject("source").put("mode","CSV");
    for(String key:List.of("groups","include","obligations"))bundle.putArray(key);
    var expected=obj().put("contract","ouf.lot-outcome.v1").put("rows",0).put("represented",0)
        .put("duplicateRows",0).put("handoffCount",0).put("handoffsHash",h(arr())).put("status","COMPLETE");
    expected.set("lot",lot);
    for(String key:List.of("measures","anomalies","reviews","results","blocks","excluded"))expected.putArray(key);
    expected.put("outcomeHash",h(expected));
    var actual=LotQuality.measure(bundle,lot,arr(),arr(),new LotQuality.Evidence("t","m","d","r","v"),obj());
    assertTrue(Arrays.equals(canonical(expected),canonical(actual)));
  }
}
