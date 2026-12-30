package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;

final class MappingBoundary {
  public static void main(String[] args)throws Exception{
    JsonNode vector;
    try(var in=MappingBoundary.class.getResourceAsStream("/exchange34.json")){
      vector=parse(in.readAllBytes());
    }
    ObjectNode raw=vector.required("raw").deepCopy();
    String hash=str(raw,"contentHash");
    for(String key:List.of("objectRef","contentHash","durable","typeCode","state")){
      rejects(()->LotSource.verifiedRaw(without(raw,key),"MOD",hash));
      rejects(()->LotSource.verifiedRaw(raw.deepCopy().put(key,"other"),"MOD",hash));
    }
    rejects(()->LotSource.verifiedRaw(raw.deepCopy().put("extra",true),"MOD",hash));
    rejects(()->LotSource.verifiedRaw(raw.deepCopy().put("durable",false),"MOD",hash));
    rejects(()->LotSource.verifiedRaw(raw.deepCopy().put("objectRef","lake://1-2-3-4-5"),"MOD",hash));
    check(LotSource.verifiedRaw(raw.deepCopy().put("state","COMPACTED"),"MOD",hash).equals(str(raw,"objectRef")));
    for(String kind:List.of("csv","child")){
      var example=vector.required(kind);
      boolean csv="csv".equals(kind);
      var p=plan(csv?"liste":"attesa");
      var lot=example.required("lot");
      var input=csv?canonical(obj().put("sigla","M01").put("lista","A").put("voce","X")):
          MappingExchange.item(fixture("lotto-sintetico").at("/records/0"),7);
      var row=new LotCells(p,Map.of()).read(input,!csv).put("ordinal",csv?0:7).put("page",0).put("offset",0);
      row.set("position",MappingExchange.position(p,lot));
      var c=row.required("contributions").required(csv?0:1);
      var n=LotSource.metadata(lot,row,c,(type,object,bytes,key)->{
        check(Arrays.equals(bytes,input));
        return csv?raw:raw.deepCopy().put("typeCode",type).put("contentHash",digest(bytes));
      });
      check(str(example,"id").equals(n.sourceObjectId()));
      if(!csv)check("r7".equals(str(row,"rootId")) && str(n.apiObservation(),"itemSha256").matches("[a-f0-9]{64}"));
    }
    var plan=plan("attesa");
    var tombstone=obj().put("id","r7").put("op","DELETE").put("changedAt","2026-01-01T00:00:00Z").put("revision",4);
    var lot=vector.at("/child/lot");
    var row=new LotCells(plan,Map.of()).read(canonical(tombstone),true).put("ordinal",0).put("page",0).put("offset",0);
    var contribution=row.at("/contributions/0");
    // The profile of the source must allow explicit withdrawals.
    row.set("position",MappingExchange.position(plan,lot));
    rejects(()->MappingExchange.metadata(lot,row,contribution));
    row.set("position",MappingExchange.position(plan,lot).put("explicitDeletes",true));
    var payload=LotHandoff.build(plan,lot,row,contribution,MappingExchange.metadata(lot,row,contribution)).message().required("payload");
    check("TOMBSTONE".equals(str(payload,"operation")) && !payload.has("canonicalPayload"));
    var csvPlan=plan("liste");
    var file=obj();
    var proof=file.putObject("fileProof").put("onboardingVersionId",str(csvPlan.bundle,"onboardingVersionId"))
        .put("fileHash",str(csvPlan.source.path("observed"),"fileHash"));
    proof.set("unitProfileRef",csvPlan.source.required("unitProfileRef"));
    check(MappingInstallation.fileProof(csvPlan,file).equals(proof));
    for(String k:List.of("unitProfileRef","fileHash","onboardingVersionId")){
      var changed=file.deepCopy();
      changed.withObject("/fileProof").put(k,"other");
      rejects(()->MappingInstallation.fileProof(csvPlan,changed));
    }
    withdrawals(vector);
    decisions();
    System.out.println("OK RAW, tombstone, occurrence vectors, authority and withdrawal fences");
  }

  private static void decisions()throws Exception{
    var dir=Files.createTempDirectory("mapping-grants");
    var grant=MappingExchange.grant(MappingExchange.candidate("liste"),"2026-01-01T01:00:00Z");
    var scope=grant.required("scope");
    var store=new LotJournal(dir,2000000);
    Files.write(dir.resolve(h(scope).substring(7)+".json"),canonical(grant));
    var authorization=MappingExchange.answer("AUTHORIZATION",grant);
    var authority=new MappingAuthority(dir,store,LotRecovery.clock(0),str(scope,"tenant"),"reader-i","reader-u",
        (owner,key)->owner.equals("AUTHORIZATION")?authorization:MappingExchange.answer(owner,grant));
    MappingExchange.project(authority,grant,MappingExchange.candidate("liste").required("evidence"));
    for(String key:List.of("producer","recipient","expiresAt","grantHash","version","sequence")){
      var old=authorization.required(key);
      authorization.put(key,"different");
      rejects(()->authority.valid(scope));
      authorization.set(key,old);
    }
    check(authority.valid(scope).equals(grant));
    var other=grant.deepCopy().put("newPractice",false);
    Files.write(dir.resolve(h(scope).substring(7)+".json"),canonical(other));
    rejects(()->authority.valid(scope));
    Files.write(dir.resolve(h(scope).substring(7)+".json"),canonical(grant));
    authorization.put("allowed",false);
    rejects(()->authority.valid(scope));
    authorization.put("allowed",true);
    rejects(()->authority.valid(scope));
  }

  private static void withdrawals(JsonNode vector)throws Exception{
    var dir=Files.createTempDirectory("mapping-withdrawals");
    var a=vector.at("/withdrawals/0/event");
    var b=vector.at("/withdrawals/1/event");
    var scope=vector.at("/child/lot/scope");
    String first=str(a,"eventId"),second=str(b,"eventId"),tenant=str(a,"tenant");
    var receiver=new MappingWithdrawals(new LotJournal(dir,2000000),LotRecovery.clock(0),tenant,"reader-i","reader-u");
    receiver.check(scope,0);
    check(receiver.receive(b,second).equals(vector.at("/withdrawals/1/ack")));
    rejects(()->receiver.check(scope,0));
    check(receiver.receive(a,first).equals(vector.at("/withdrawals/0/ack")));
    var reopened=new MappingWithdrawals(new LotJournal(dir,2000000),LotRecovery.clock(0),tenant,"reader-i","reader-u");
    var duplicate=reopened.receive(a,first);
    check(duplicate.path("duplicate").asBoolean() && without(duplicate,"duplicate").equals(without(vector.at("/withdrawals/0/ack"),"duplicate")));
    check(reopened.receive(b,second).path("duplicate").booleanValue());
    rejects(()->reopened.check(scope,2));
    ObjectNode other=scope.deepCopy();
    other.put("bundleRef",str(b,"bundleRef"));
    rejects(()->reopened.check(other,2));
    other.put("bundleRef","other");
    reopened.check(other,2);
    rejects(()->reopened.receive(((ObjectNode)a.deepCopy()).put("bundleRef","changed"),first));
    rejects(()->reopened.check(other,2));
    other.put("sourceId","independent");
    reopened.check(other,0);
  }
}
