package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotBulkRuntimeTest.*;
import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class CsvRelationTest {
  @TempDir Path dir;
  private static final String PROPERTY="urn:fixture:prisma:sigla";

  // Same shape as UDP LotCsvHeldRowsTest.reference: one typed root and one alias per admitted row.
  private static ObjectNode candidate(){
    var c=CsvLocalKeyTest.candidate(CsvLocalKeyTest.vector("V3").required("revision2"));
    var model=c.withObject("/evidence/model");
    var mapping=c.withObject("/mapping");
    var pub=c.withObject("/publication");
    var group=mapping.at("/groups/0");
    String type=str(group,"classIri"),relation="urn:fixture:related";
    var node=mapping.withArray("nodes").addObject().put("id","linked").put("parent","record").put("portion","")
        .put("reason","Riferimento interno.");
    node.putArray("evidenceRefs").add("file");
    node.putArray("path").addObject().put("classIri",type).put("recordGroup",str(group,"id"))
        .put("direction","INVERSE").put("propertyIri",relation).put("optionalKey",false).putArray("key").add("titolo");
    model.withArray("/plan/nodes").add(node);
    // UDP checks that the resolved alias says only what the target root itself says.
    model.withObject("/plan/leaves/1").put("dataAccessLabel","RESTRICTED").put("accessReason","Riservata per difetto.")
        .withObject("/target").put("node","linked").put("propertyIri",PROPERTY);
    mapping.withArray("projections").addObject().put("classIri",type).put("node","linked").put("step",1)
        .put("typeCode","LINKED").put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    pub.withObject("/semanticMapping/propertyMappings/1").put("targetPropertyIri",PROPERTY);
    pub.withArray("dataAccessPolicies").remove(1);
    pub.withArray("/extractionProfile/runtime/udp/materialization/properties").remove(1);
    pub.withArray("dataAccessPolicies").addObject().put("scope","RELATIONSHIP").put("target",relation).put("label","RESTRICTED");
    for(var parent:List.of(pub,pub.withObject("/semanticMapping")))parent.withArray("semanticRefs").add(relation+"@1");
    var binding=(ObjectNode)pub.at("/semanticReferenceBindings/0").deepCopy();
    pub.withArray("semanticReferenceBindings").add(binding.put("semanticId",relation).put("revisionId",UUID.randomUUID().toString()));
    return c;
  }

  private static MappingPlan compile(ObjectNode c){
    CsvColumnAccessTest.bind(c);
    var archive=MappingAuthority.candidateArchive(c,MappingExchange.grant(c,"2030-01-01T00:00:00Z"));
    return new MappingPlan(c.required("mapping"),archive);
  }

  @Test void onlyAnApprovedQuarantineProjectionAllowsIsolation(){
    var c=candidate();
    compile(c);
    c.withObject("/mapping/projections/1").put("onNoMatch","NONE");
    assertThrows(IllegalArgumentException.class,()->compile(c));
  }

  @Test void confirmedCopyHasOneDestinationAndDoesNotAddAnOutgoingLink(){
    var plan=compile(candidate());
    var asset=obj();
    var labels=asset.putArray("rowGroups").add("all").add("all").add("!IDENTICAL_COPY");
    var check=plan.csvKeys(asset);
    var copy=obj().put("id_sede","B").put("titolo","A");
    check.add(2,copy,null,"!IDENTICAL_COPY");
    check.add(0,obj().put("id_sede","A").put("titolo"," B "),null,"all");
    check.add(1,copy,null,"all");
    var result=check.finish();
    result.verify(labels);
    assertEquals(0,result.relations().required("held").asLong());
    assertThrows(CsvKeys.Difference.class,()->result.verify(arr().add("all").add("all").add("all")));
  }

  // Replay the historical plan-only vectors with the disposition supplied for every internal reference.
  @ParameterizedTest @CsvSource({"missing-destination,1","missing-twice,2","missing-across-steps,2",
      "missing-across-groups,2","wrong-group-destination,1","not-data-no-allowance,1",
      "normalized-destination,0","incomplete-destination,2","held-destination,1"})
  void countsOccurrencesFromAdmittedOrigins(String id,int held)throws Exception{
    var vectors=parse(Files.readAllBytes(Path.of("contracts/ouf.csv-key.v1/vectors.json")));
    var example=vectors.required("cases").valueStream().filter(c->id.equals(str(c,"id"))).findFirst().orElseThrow();
    var plan=vectors.required("plans").required(str(example,"plan"));
    var projections=new HashMap<String,BitSet>();
    for(var node:plan.required("nodes")){
      var steps=new BitSet();
      for(int i=0;i<node.path("path").size();i++)if(node.path("path").get(i).has("recordGroup"))steps.set(i+1);
      projections.put(str(node,"id"),steps);
    }
    var rows=example.required("rows");
    var labels=arr();
    for(int i=0;i<rows.size();i++)labels.add(rows.get(i).get(0));
    for(var index:example.path("notRecords"))labels.set(index.intValue(),"!NOT_A_RECORD");
    var check=CsvKeys.forFile(obj().set("plan",plan),labels,MissingNode.getInstance(),projections);
    for(int i=rows.size()-1;i>=0;i--){
      var row=obj();
      int n=0;
      for(var name:vectors.at("/conventions/header"))row.put(name.asText(),rows.get(i).path(n++).asText(null));
      check.add(i,row,null,labels.get(i).asText());
    }
    var result=check.finish();
    assertNull(result.code());
    var excluded=arr();
    for(int i=0;i<rows.size();i++)if(CsvKeys.held(result.labels()[i]))excluded.add(i);
    assertEquals(example.at("/expect/held"),excluded);
    assertEquals(held,result.relations().required("held").asLong());
  }

  private CsvDispatchTest file(boolean bulk,boolean ambiguous,PeriodicReservationRepository repository)throws Exception{
    return file(bulk,repository,ambiguous?List.of("A;private-Z","B;private-Z","private-Z;A","private-Z;B"):List.of("A;B","B;private-Z"));
  }

  private CsvDispatchTest file(boolean bulk,PeriodicReservationRepository repository,List<String> lines)throws Exception{
    var c=candidate();
    var model=c.withObject("/evidence/model");
    var pub=c.withObject("/publication");
    var input=new StringBuilder("id_sede;titolo\n");
    var asset=c.withObject("/asset");
    var hashes=asset.putArray("rowHashes");
    var labels=asset.putArray("rowGroups");
    for(String line:lines){
      input.append(line).append('\n');
      var parts=line.split(";");
      hashes.add(h(obj().put("id_sede",parts[0].isEmpty()?null:parts[0]).put("titolo",parts[1])));
      labels.add(parts[0].isEmpty()?"!KEY_MISSING":parts[0].equals("private-Z")?"!KEY_REPEATED":"all");
    }
    var bytes=input.toString().getBytes(StandardCharsets.UTF_8);
    String hash=digest(bytes);
    asset.put("fileHash",hash);
    model.withObject("/source/observed").put("fileHash",hash).put("rowCount",labels.size());
    ((ObjectNode)model.at("/evidence/0")).put("detail",hash);
    model.withObject("/result/binding").put("profileHash",h(model.required("source")));
    pub.withObject("/extractionProfile/runtime").put("contentHash",hash).withObject("/execution").put("expectedSize",bytes.length);
    CsvColumnAccessTest.bind(c);
    var csv=new CsvDispatchTest();
    csv.dir=dir;
    csv.repository=repository;
    csv.bulk=bulk?settings(2):LotBulkSettings.OFF;
    csv.setupCandidate(c,bytes);
    return csv;
  }

  @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void identityMatchesNfcWithoutChangingTheSource(boolean bulk)throws Exception{
    var csv=file(bulk,null,List.of("A;e\u0301","\u00e9;A",";A"));
    var udp=bulk?new Services(csv):null;
    if(!bulk){
      csv.lifecycle=csv.new Lifecycle();
      csv.lifecycle.block=LotBlock.STANDARD.effects();
      csv.lifecycle.rereads=true;
    }
    run(csv,()->worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),1),40);
    var state=csv.lifecycle.state();
    assertTrue(finished(csv),()->state.path("jobs").toString());
    assertEquals(0,state.at("/csvRelations/held").longValue());
    assertEquals("",state.at("/csvRelations/paths/0/ordinals").textValue());
    assertEquals("!KEY_MISSING",state.at("/outcome/excluded/0/reason").textValue());
    var payloads=bulk?udp.elements.values().stream().flatMap(List::stream):
        state.path("handoffs").valueStream().map(h->h.required("payload"));
    assertTrue(payloads.anyMatch(p->"e\u0301".equals(p.path("canonicalPayload").path(PROPERTY).textValue())));
  }

  @ParameterizedTest @CsvSource({"false,false","true,false","false,true","true,true"})
  void onlyTheLinkWaits(boolean bulk,boolean ambiguous)throws Exception{
    exercise(bulk,ambiguous,null);
  }

  void exercise(boolean bulk,boolean ambiguous,PeriodicReservationRepository repository)throws Exception{
    var csv=file(bulk,ambiguous,repository);
    var udp=bulk?new Services(csv):null;
    if(!bulk){
      csv.lifecycle=csv.new Lifecycle();
      csv.lifecycle.block=LotBlock.STANDARD.effects();
      csv.lifecycle.rereads=true;
    }
    var clock=Clock.fixed(csv.now,ZoneOffset.UTC);
    run(csv,()->worker(csv,clock,1),40);
    var state=csv.lifecycle.state();
    assertTrue(finished(csv),()->state.path("jobs").toString());
    assertEquals("COMPLETE",state.at("/outcome/status").asText());
    assertEquals(2,state.at("/outcome/represented").asInt());
    assertEquals(4,state.at("/outcome/handoffCount").asInt());
    assertEquals(ambiguous?2:0,state.at("/outcome/excluded/0/count").asInt());
    if(ambiguous)assertEquals("!KEY_REPEATED",state.at("/outcome/excluded/0/reason").asText());
    assertEquals("QUARANTINE_RELATION",state.at("/bundle/projections/1/onNoMatch").asText());
    var paths=state.at("/csvRelations/paths");
    assertEquals(1,paths.size());
    assertEquals("linked",paths.at("/0/node").asText());
    assertEquals(1,paths.at("/0/step").asInt());
    var held=BitSet.valueOf(Base64.getDecoder().decode(paths.at("/0/ordinals").asText()));
    assertArrayEquals(ambiguous?new int[]{0,1}:new int[]{1},held.stream().toArray());
    assertFalse(state.required("csvRelations").toString().contains("private-Z"));
    assertFalse(state.path("outcome").has("csvRelations"));
    assertFalse(state.path("outcome").toString().contains("private-Z"));
    var payloads=bulk?udp.elements.values().stream().flatMap(List::stream).toList():
        state.path("handoffs").valueStream().map(h->h.required("payload")).toList();
    assertEquals(4,payloads.size());
    var aliases=payloads.stream().filter(p->"linked".equals(p.at("/lotOccurrence/node").asText())).toList();
    assertEquals(2,aliases.size());
    for(var alias:aliases){
      assertEquals(1,alias.at("/lotOccurrence/step").asInt());
      assertEquals("all",alias.at("/lotOccurrence/group").asText());
      assertEquals(held.get(alias.at("/lotOccurrence/ordinal").asInt())?"private-Z":"B",
          alias.path("canonicalPayload").path(PROPERTY).asText());
      assertEquals("LINKED",alias.at("/sourceIdentity/typeCode").asText());
      assertTrue(alias.hasNonNull("rawObjectRef"));
      assertEquals("RESTRICTED",alias.at("/dataAccessLabels/0/labelId").asText());
    }
    var lot=state.required("lot");
    var scope=lot.required("scope");
    var query=new AcquisitionEvidenceApi.Query(str(scope,"sourceId"),UUID.fromString(str(lot,"ingestionRunId")),50,null);
    var evidence=new AcquisitionLotEvidence(dir,csv.journalBytes).read(query,str(scope,"tenant"),null);
    assertEquals(ambiguous?2L:1L,evidence.counts().get("held_relations"));
    assertFalse(evidence.counts().toString().contains("private-Z"));
    assertFalse(AcquisitionLotEvidenceTest.csvCounts(query,evidence,"OPEN").containsKey("held_relations"));
    assertEquals(ambiguous?2L:1L,AcquisitionLotEvidenceTest.csvCounts(query,evidence,"OPEN","RESTRICTED").get("held_relations"));
    assertFalse(evidence.counts().toString().contains("ordinals"));
    if(repository!=null)assertFalse(repository.waitingCsv(str(scope,"tenant"),"",1000).contains(scope));
  }
}
