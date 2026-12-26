package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;

/** Also runnable offline with the frozen vectors. */
final class CsvVectors {
  static ObjectNode lot(MappingPlan plan){
    ObjectNode lot=fixture("esempi/esito").required("lot").deepCopy();
    lot.set("scope",plan.bundle.required("scope"));
    lot.set("bundleHash",plan.bundle.required("bundleHash"));
    lot.set("revision",plan.bundle.at("/model/revision"));
    return lot;
  }

  static void technical(){
    var p=plan("liste");
    var lot=lot(p);
    check(h(obj().set("lot",lot)).equals("sha256:87e2d20e852fec5c77d3bef1fb732d5539885805bb10b6932f658342570c544c"));
    var row=new LotCells(p,Map.of()).read(canonical(obj().put("sigla","M01").put("lista","A").put("voce","X")))
        .put("ordinal",0).put("stableId","managed:historical");
    check(row.has("keyHash"));
    row.putObject("position").put("acquiredAt","2026-01-01T00:00:00Z").putObject("contractRefs");
    row.withObject("/position").putArray("labels");
    row.withObject("/position").set("unitProfileRef",p.source.required("unitProfileRef"));
    var expected="sha256:705f26a367a8d995e3ecb4695320d0c997d4b826f4a7b5d9dccb1ea457ff5fe3";
    var result=LotSource.metadata(lot,row,row.at("/contributions/0"),(type,id,bytes,key)->{
      check(expected.equals(id) && key.equals("raw:"+expected.substring(7)));
      check(digest(bytes).equals("sha256:8d80eb77663257748c38ac824c7ec1a194b732791077610778a68afb006408a5"));
      return obj().put("objectRef","lake://00000000-0000-0000-0000-000000000310")
          .put("contentHash",digest(bytes)).put("state","VERIFIED").put("durable",true).put("typeCode",type);
    });
    check(expected.equals(result.sourceObjectId()) && result.idempotencyKey().equals("handoff:"+expected.substring(7)));
  }

  static void groups(){
    var p=plan("liste");
    var groups=((ObjectNode)p.bundle).withArray("groups");
    ObjectNode special=groups.get(0).deepCopy();
    special.put("id","specific").putArray("when").addObject().put("field","lista").putArray("in").add("A");
    var data=obj().put("sigla","M01").put("lista","A").put("voce","X");
    groups.add(special);
    check("all".equals(new LotCells(p,Map.of()).read(canonical(data.deepCopy().put("lista"," A "))).path("group").textValue()));
    check("specific".equals(new LotCells(p,Map.of()).read(canonical(data)).path("group").textValue()));
    groups.insert(0,groups.remove(1));
    check("specific".equals(new LotCells(p,Map.of()).read(canonical(data)).path("group").textValue()));
    check("all".equals(new LotCells(p,Map.of()).read(canonical(data.deepCopy().put("lista","B"))).path("group").textValue()));
    var row=new LotCells(p,Map.of()).read(canonical(data));
    check("UNUSABLE_IDENTITY".equals(new LotCells(p,Map.of()).read(canonical(without(data,"sigla"))).path("block").textValue()));
    var duplicate=LotQuality.measure(p.bundle,lot(p),arr().add(row).add(row),arr(),
        new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj());
    check(duplicate.path("duplicateRows").asInt()==1 && "BLOCKED".equals(str(duplicate,"status")));
    groups.add(special.deepCopy().put("id","overlap"));
    // Onboarding never approves two groups for one row. It is a difference from the approval, and the lot waits.
    boolean differs=false;
    try{new LotCells(p,Map.of()).read(canonical(data));}
    catch(CsvKeys.Difference expected){differs=true;}
    check(differs);
  }

  public static void main(String[] args){
    if(args.length==0 || "groups".equals(args[0]))groups();
    if(args.length==0 || "technical".equals(args[0]))technical();
    System.out.println("OK CSV vectors");
  }
}
