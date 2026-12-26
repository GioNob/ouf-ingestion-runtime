package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CsvLotTest {
  @Test void checkMatchesUdpCandidateHashes(){
    // Computed with UDP LotCompatibility.candidateHash, also on the archived form.
    var historical=MappingActivation.candidate(false);
    assertEquals(3,historical.size());
    assertEquals("sha256:32e1b98322b1d510e1a18fa0d1cee73a3e7da362ab3c766ceb6bd8060c9443f1",h(historical));
    var check=MappingActivation.candidate(true);
    assertEquals(4,check.size());
    assertEquals("sha256:97a57827e0b7242d6ed4fe2769f5dfb7d3db18d75c33483e8d417ce6c48a73d3",h(check));
    var grant=MappingExchange.grant(check,"2026-01-01T01:00:00Z");
    MappingAuthority.candidateArchive(check,grant);
    var changed=check.deepCopy();
    changed.withArray("/asset/rowHashes").add(changed.withArray("/asset/rowHashes").remove(0));
    assertNotEquals(str(grant,"candidateHash"),h(changed));
  }

  @Test void checkRequiresClosedCsvProofOnlyForCsv(){
    var check=MappingActivation.candidate(true);
    var historical=MappingActivation.candidate(false);
    historical.set("asset",check.required("asset"));
    rejectCandidate(historical);
    rejectCandidate(without(check,"asset"));
    var asset=check.withObject("/asset");
    for(var invalid:List.of(without(asset,"rowGroups"),asset.deepCopy().put("extra",true),
        asset.deepCopy().put("fileHash",h(obj())),asset.deepCopy().put("unitProfileRef","other"))){
      var c=check.deepCopy();
      c.set("asset",invalid);
      rejectCandidate(c);
    }
    var shortProof=check.deepCopy();
    shortProof.withArray("/asset/rowGroups").remove(1);
    rejectCandidate(shortProof);
    shortProof.withArray("/asset/rowHashes").remove(1);
    rejectCandidate(shortProof);
    var unknown=check.deepCopy();
    unknown.withArray("/asset/rowGroups").set(1,"unknown");
    rejectCandidate(unknown);
    unknown.withArray("/asset/rowGroups").set(1,"!UNKNOWN");
    rejectCandidate(unknown);
    for(String name:List.of("id","reason")){
      var collision=check.deepCopy();
      ((ObjectNode)collision.at("/mapping/groups/0")).put(name,"!KEY_MISSING");
      if(name.equals("id"))collision.withArray("/asset/rowGroups").removeAll().add("!KEY_MISSING").add("!KEY_MISSING");
      rejectCandidate(collision);
    }
    var malformed=check.deepCopy();
    malformed.withArray("/asset/rowHashes").set(0,"sha256:bad");
    rejectCandidate(malformed);
  }

  private static void rejectCandidate(ObjectNode candidate){
    var grant=MappingExchange.grant(candidate,"2026-01-01T01:00:00Z");
    assertThrows(IllegalArgumentException.class,()->MappingAuthority.candidateArchive(candidate,grant));
  }

  @Test void groupKeysTrimUnicodeButKeepOriginalProjection(){
    var p=LotVectors.plan("liste");
    var data=obj().put("sigla","M01").put("lista","A").put("voce","X");
    var row=new LotCells(p,Map.of()).read(canonical(data));
    var padded=data.deepCopy().put("sigla","\u00a0M01\u0085");
    var second=new LotCells(p,Map.of()).read(canonical(padded));
    assertEquals(row.required("keyHash"),second.required("keyHash"));
    assertEquals(padded,second.required("original"));
    assertNotEquals(row.required("rawHash"),second.required("rawHash"));
    var blank=new LotCells(p,Map.of()).read(canonical(data.put("sigla","\u00a0\u0085")));
    assertEquals("UNUSABLE_IDENTITY",str(blank,"block"));
  }

  @Test void readabilityIsIndependentOfTheHashOfTheSelectedColumns(){
    var p=LotVectors.plan("esclusione");
    var empty=obj().putNull("sigla").putNull("titolo");
    var asset=obj();
    asset.putArray("rowHashes").add(h(empty));
    for(String label:List.of("all","!COLUMN_COUNT","!HEADER_REPEATED","!NODE_KEY_MISSING")){
      asset.putArray("rowGroups").add(label);
      boolean unreadable=label.equals("!COLUMN_COUNT") || label.equals("!HEADER_REPEATED");
      assertThrows(IllegalStateException.class,()->new LotCells(p,Map.of()).csv(canonical(empty),null,asset,0,!unreadable));
      if(label.equals("all"))continue;
      var row=new LotCells(p,Map.of()).csv(canonical(empty),null,asset,0,unreadable);
      assertEquals(empty,row.required("original"));
      assertEquals(label,str(row,"excluded"));
      assertFalse(row.has("block") || row.has("contributions"));
    }
    asset.putArray("rowHashes").add(h(obj()));
    assertThrows(CsvKeys.Difference.class,()->new LotCells(p,Map.of()).csv(canonical(empty),null,asset,0,false));
  }

  @Test void disabledMappingContextHasNoWorker(){
    new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        .withUserConfiguration(MappingInstallation.class,MappingWorker.class).run(context->{
          assertNull(context.getStartupFailure());
          assertTrue(context.getBeansOfType(MappingInstallation.class).isEmpty());
          assertTrue(context.getBeansOfType(MappingWorker.class).isEmpty());
        });
  }

  @Test void apiOutcomesStillMatchTheFrozenExamples(){
    LotVectors.lot(false,"");
    LotVectors.lot(true,"");
  }

  @Test void anAttestedMissingNodeKeyNeverRunsTheProjection()throws Exception{
    var fixture=parse(Files.readAllBytes(CsvAgreementV3Test.ROOT.resolve("open-linked.json")));
    var plan=CsvAgreementV3Test.plan(fixture);
    var node=plan.nodes.values().iterator().next();
    ((ObjectNode)node.at("/path/0")).putArray("key").add("sede");
    var raw=obj().put("id_sede","1").putNull("sede").put("voce","X").put("titolo","Y");
    var changes=MappingInput.listChanges(fixture.at("/grant/grant"));
    var time="2026-01-02T00:01:00Z";
    var blocked=new LotCells(plan,changes).read(canonical(raw),false,time);
    assertEquals("UNUSABLE_IDENTITY",str(blocked,"block"));
    var asset=obj();
    asset.putArray("rowHashes").add(h(raw));
    asset.putArray("rowGroups").add("!NODE_KEY_MISSING");
    var row=new LotCells(plan,changes).csv(canonical(raw),time,asset,0,false);
    assertEquals("!NODE_KEY_MISSING",str(row,"excluded"));
    assertEquals(raw,row.required("original"));
    assertFalse(row.has("block") || row.has("contributions"));
  }

  @ParameterizedTest @ValueSource(strings={"abc","1.1234567890123456789"})
  void csvIdentityRequiresEveryTypedComponentBeforeProjection(String weight){
    var p=LotVectors.plan("decimali");
    var key=((ObjectNode)p.bundle.at("/groups/0")).putArray("key").add("peso");
    ((ObjectNode)p.fields.get("peso").required("target")).put("role","IDENTITY");
    var data=obj().put("sigla","M01").put("titolo","Luce").put("peso",weight);
    for(int count=1;count<=2;count++){
      if(count==2)key.insert(0,"sigla");
      var row=new LotCells(p,Map.of()).read(canonical(data));
      assertEquals("FORMAT",row.at("/cells/1/warnings/0").asText());
      assertEquals("UNUSABLE_IDENTITY",row.path("block").asText());
      assertFalse(row.has("contributions"));
      var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
      var out=LotQuality.measure(p.bundle,CsvVectors.lot(p),arr().add(row),arr(),refs,obj());
      assertEquals("BLOCKED",str(out,"status"));
      assertEquals("UNUSABLE_IDENTITY",out.at("/blocks/0/code").asText());
      assertEquals(0,out.required("handoffCount").asInt());
    }
  }

  @Test void csvKeyComparisonUsesTheReaderButRawProofKeepsTheSpelling(){
    var p=LotVectors.plan("decimali");
    var key=((ObjectNode)p.bundle.at("/groups/0")).putArray("key").add("peso");
    var data=obj().put("sigla"," M01 ").put("titolo","\u2009Città  X😀\u3000");
    var a=new LotCells(p,Map.of()).read(canonical(data.put("peso","1.0")));
    var b=new LotCells(p,Map.of()).read(canonical(data.put("peso","1.00")));
    var padded=new LotCells(p,Map.of()).read(canonical(data.put("peso","\u00a01.0\u0085")));
    assertEquals(a.at("/cells/1/value"),b.at("/cells/1/value"));
    // The local trace still binds the original spelling, independently of uniqueness.
    assertEquals("sha256:febd6df73c88143db0a7fd4b2b7d2f5689187fbc27a0ff6550e31e79c5c95ee1",str(a,"keyHash"));
    assertEquals("sha256:a65edb3c64efc5ddeb44905a2e37164b0d9ef5ae306b478b3209adcb9df70ab4",str(b,"keyHash"));
    assertEquals(a.required("keyHash"),padded.required("keyHash"));
    assertNotEquals(a.required("rawHash"),padded.required("rawHash"));
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    var rows=arr().add(a).add(b);
    var same=LotQuality.measure(p.bundle,CsvVectors.lot(p),rows,arr(),refs,obj());
    assertEquals(1,same.required("duplicateRows").asInt());
    assertEquals("BLOCKED",str(same,"status"));
    var duplicate=LotQuality.measure(p.bundle,CsvVectors.lot(p),rows.add(padded),arr(),refs,obj());
    assertEquals(2,duplicate.required("duplicateRows").asInt());
    assertEquals("BLOCKED",str(duplicate,"status"));
    key.removeAll().add("sigla").add("titolo");
    var composite=new LotCells(p,Map.of()).read(canonical(data));
    assertEquals("sha256:d99b572bcbc531454ac369998e5fd3e9c409d1ee58bc3f4f9dec2688564c164d",str(composite,"keyHash"));
  }

  @Test void missingTypedIdentityAlsoBlocksWithACompleteGroupKey(){
    var p=LotVectors.plan("decimali");
    ((ObjectNode)p.fields.get("peso").required("target")).put("role","IDENTITY");
    var data=obj().put("sigla","M01").put("titolo","Luce").put("peso","abc");
    // A role alone does not make this field a key of the current group.
    assertFalse(new LotCells(p,Map.of()).read(canonical(data)).has("block"));
    ((ObjectNode)p.bundle).withArray("nodes").addObject().putArray("path").addObject().putArray("key").add("peso");
    var row=new LotCells(p,Map.of()).read(canonical(data));
    assertEquals("UNUSABLE_IDENTITY",row.path("block").asText());
    assertFalse(row.has("contributions"));
  }

  @Test void stagedPrefixWithoutTypedKeyCannotBecomeComplete(){
    var p=LotVectors.plan("decimali");
    var data=obj().put("sigla","M01").put("titolo","Luce").put("peso","abc");
    var row=new LotCells(p,Map.of()).read(canonical(data));
    assertFalse(row.has("block"));
    ((ObjectNode)p.bundle.at("/groups/0")).putArray("key").add("peso");
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    var out=LotQuality.measure(p.bundle,CsvVectors.lot(p),arr().add(row),arr(),refs,obj());
    assertEquals("BLOCKED",str(out,"status"));
    assertEquals("UNUSABLE_IDENTITY",out.at("/blocks/0/code").asText());
  }

  @Test void onlyNumericKeysTreatLeadingZerosAsInsignificant(){
    for(String field:List.of("sigla","peso")){
      var p=LotVectors.plan("decimali");
      ((ObjectNode)p.bundle.at("/groups/0")).putArray("key").add(field);
      var rows=arr();
      for(String value:List.of("7","07")){
        var input=obj().put("sigla",value).put("peso",value).put("titolo","X");
        rows.add(new LotCells(p,Map.of()).read(canonical(input)));
      }
      var result=CsvLocalKeyTest.measure(p.bundle,CsvVectors.lot(p),rows,arr());
      assertEquals(field.equals("peso")?1:0,result.required("duplicateRows").asInt());
      assertEquals(field.equals("peso")?"BLOCKED":"COMPLETE",str(result,"status"));
    }
  }

  @Test void minimalityNeedsTheWholeFileButUniquenessStillAppliesToSurvivingRows(){
    var p=LotVectors.plan("decimali");
    ((ObjectNode)p.bundle.at("/groups/0")).putArray("key").add("sigla").add("peso");
    var rows=arr();
    for(String id:List.of("A","B"))
      rows.add(new LotCells(p,Map.of()).read(canonical(obj().put("sigla",id).put("peso","1").put("titolo","X"))));
    var lot=CsvVectors.lot(p);
    var subset=CsvLocalKeyTest.measure(p.bundle,lot,rows,arr());
    assertEquals("QUALITY_FAILED",subset.at("/blocks/0/code").asText());
    var raw=obj().put("sigla","A").put("peso","2").put("titolo","X");
    var minimal=rows.deepCopy().add(new LotCells(p,Map.of()).read(canonical(raw)));
    assertEquals("COMPLETE",str(CsvLocalKeyTest.measure(p.bundle,lot,minimal,arr()),"status"));
    var asset=obj();
    asset.putArray("rowGroups").add("all").add("!KEY_REPEATED").add("!KEY_REPEATED").add("all");
    asset.putArray("rowHashes").add(rows.get(0).get("rawHash")).add(h(raw)).add(h(raw)).add(rows.get(1).get("rawHash"));
    for(int i=1;i<=2;i++)
      rows.insert(i,new LotCells(p,Map.of()).csv(canonical(raw),null,asset,i,false));
    var complete=CsvLocalKeyTest.measure(p.bundle,lot,rows,arr());
    assertEquals("COMPLETE",str(complete,"status"));
    assertEquals(2,complete.required("represented").asInt());
    assertEquals(2,complete.at("/excluded/0/count").asInt());
    rows.add(new LotCells(p,Map.of()).read(canonical(raw.put("peso","01"))));
    var duplicate=CsvLocalKeyTest.measure(p.bundle,lot,rows,arr());
    assertEquals(1,duplicate.required("duplicateRows").asInt());
    assertEquals("BLOCKED",str(duplicate,"status"));
  }

  @Test void supplementaryCharacterInHandoff(){
    var p=LotVectors.plan("liste");
    var lot=CsvVectors.lot(p);
    var row=new LotCells(p,Map.of()).read(canonical(obj().put("sigla","M01").put("lista","A").put("voce","X😀")))
        .put("ordinal",0);
    row.set("position",MappingExchange.position(p,lot));
    var contribution=row.at("/contributions/0");
    var payload=LotHandoff.build(p,lot,row,contribution,MappingExchange.metadata(lot,row,contribution))
        .message().required("payload");
    var values=payload.required("canonicalPayload");
    assertTrue(values.toString().contains("X😀"));
    assertEquals(h(values),str(payload,"contentHash"));
    assertEquals(h(values),str(payload.required("changeRepresentation"),"canonicalContentHash"));
  }

  static LotRuntime.Page page(MappingPlan p,byte[] bytes,String delimiter,String cursor){
      return page(p,bytes,delimiter,cursor,2,List.of("sigla"));
  }

  private static LotRuntime.Page page(MappingPlan p,byte[] bytes,String delimiter,String cursor,int count,List<String> keys){
      var lot=CsvVectors.lot(p);
      ((ObjectNode)p.source.required("observed")).put("fileHash",digest(bytes)).put("rowCount",count);
      var grant=obj().put("sourceCapability",CsvPublication.CONTENT);
      grant.putObject("listChanges");
      grant.set("fileProof",CsvGrantVectors.file(obj().set("source",p.source),p.bundle));
      var config=new HashMap<String,Object>();
      for(String k:List.of("sourceSchemaRef","authorityPolicyRef","adapterProfileRef","semanticPublicationSetRef"))
        config.put(k,"test");
      config.putAll(Map.of("expectedHash",digest(bytes),"expectedSize",bytes.length,"maxRows",count,"maxColumns",3,
          "maxCellChars",64,"identityFields",keys,"csvDelimiter",delimiter));
      var bundle=new ExecutionBundle("bundle","1",digest(bytes),"source","INTERNAL_MANAGED_CSV","object://test/file",config);
      var gateway=new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused"){
        @Override byte[] lotCsv(ExecutionBundle b,LotCredentials credentials,String scope){
          verifyCsv(bytes,bytes.length,(String)b.configuration().get("expectedHash"));
          return bytes;
        }
      };
      return MappingInput.page(lot,p,bundle,grant,cursor,gateway,null);
  }

  @ParameterizedTest @ValueSource(ints={0,1,2})
  void blankLinesAreOutsideTheProjectionAndCheckpoint(int offset){
    var p=LotVectors.plan("esclusione");
    var bytes=("\uFEFFsigla;titolo;collaudo\r\n;;\r\nM01;\"Luce\n\nblu\";X\r\n\n;;;;\n\"\"\n \n"
        +"\u0085;\"\u00a0\";\u3000\nM02;Ombra;Y;\"\";\u202f\r\n;;\r\n")
        .getBytes(StandardCharsets.UTF_8);
    var page=page(p,bytes,";",offset==0?null:String.valueOf(offset));
    assertEquals(digest(bytes),page.position().at("/fileProof/fileHash").textValue());
    assertEquals(offset,page.position().required("firstOrdinal").asInt());
    assertEquals(2-offset,page.records().size());
    if(offset==0)assertEquals(obj().put("sigla","M01").put("titolo","Luce\n\nblu"),parse(page.records().getFirst().original()));
    if(offset<2)assertEquals(obj().put("sigla","M02").put("titolo","Ombra"),parse(page.records().getLast().original()));
  }

  @ParameterizedTest @ValueSource(ints={0,1,2,3})
  void onboardingRowsAtEveryCheckpoint(int index)throws Exception{
    var vector=parse(Files.readAllBytes(Path.of("contracts/row-qualification/righe.json"))).required("cases").required(index);
    var bytes=str(vector,"csv").getBytes(StandardCharsets.UTF_8);
    var p=LotVectors.plan("esclusione");
    // Bind the two fixture readers to Onboarding's column names, without a domain key.
    var columns=vector.has("errorLine")?obj().putNull("id").putNull("val"):vector.required("columns");
    var readers=Map.copyOf(p.fields);
    p.fields.clear();
    ((ObjectNode)p.bundle.at("/groups/0")).putArray("key");
    columns.fieldNames().forEachRemaining(name->{
      var source=name.equals("id")?"sigla":"titolo";
      p.fields.put(name,readers.get(source));
      p.columns.put(name,p.columns.get(source));
    });
    if(vector.has("errorLine")){
      for(String cursor:Arrays.asList(null,"1")){
        var records=page(p,bytes,";",cursor,2,List.of()).records();
        assertEquals(obj().putNull("id").putNull("val"),parse(records.getLast().original()));
      }
      return;
    }
    int count=vector.at("/observed/rowCount").asInt();
    assertNotEquals(vector.required("legacyRows").asInt(),count);
    assertEquals(vector.at("/asset/fileHash").textValue(),digest(bytes));
    for(int offset=0;offset<=count;offset++){
      var page=page(p,bytes,";",offset==0?null:String.valueOf(offset),count,List.of());
      assertEquals(offset,page.position().required("firstOrdinal").asInt());
      assertEquals(count-offset,page.records().size());
      assertTrue(page.closed());
      for(int i=offset;i<count;i++){
        var row=new LotCells(p,Map.of()).read(page.records().get(i-offset).original());
        assertEquals(vector.at("/asset/rowGroups/"+i),row.required("group"));
        assertEquals(vector.at("/asset/rowHashes/"+i),row.required("rawHash"));
        for(var col:columns.properties())assertEquals(col.getValue().required(i),row.required("original").required(col.getKey()));
      }
    }
  }

  @ParameterizedTest @ValueSource(strings={"\u00a0M01\u0085","\u00a0\u0085"})
  void v2ChecksUnicodeKeysOnTheWholeFileAtEveryCheckpoint(String key){
    var p=LotVectors.plan("esclusione");
    var bytes=("sigla;titolo;collaudo\nM01;Luce;X\n"+key+";Ombra;Y\n").getBytes(StandardCharsets.UTF_8);
    for(String cursor:Arrays.asList(null,"1","2")){
      var error=assertThrows(AdapterSpi.AdapterException.class,()->page(p,bytes,";",cursor));
      assertEquals(key.contains("M01")?"ING_MANAGED_DUPLICATE_IDENTITY":"ING_MANAGED_IDENTITY_MISSING",error.code());
    }
  }

  @ParameterizedTest @ValueSource(strings={",",";"})
  void lotProjectionAndRawWithAndWithoutBom(String delimiter){
    for(String bom:List.of("","\uFEFF")){
      var p=LotVectors.plan("liste");
      var lot=CsvVectors.lot(p);
      var bytes=(bom+"sigla;lista;voce\r\nM01; A ;\"X;Y\nZ\"\r\nM02;  ;\r\n".replace(";",delimiter))
          .getBytes(StandardCharsets.UTF_8);
      var page=page(p,bytes,delimiter,null);
      assertEquals(digest(bytes),page.position().at("/fileProof/fileHash").textValue());
      assertEquals(2,page.records().size());
      var first=parse(page.records().getFirst().original());
      assertEquals(obj().put("sigla","M01").put("lista"," A ").put("voce","X"+delimiter+"Y\nZ"),first);
      var expected=obj().put("sigla","M02").put("lista","  ").putNull("voce");
      var raw=page.records().getLast().original();
      assertEquals(expected,parse(raw));
      var row=new LotCells(p,Map.of()).read(raw).put("ordinal",1);
      assertEquals(expected,row.required("original"));
      assertEquals(h(expected),str(row,"rawHash"));
      row.set("position",MappingExchange.position(p,lot));
      var c=row.at("/contributions/0");
      var nativeRow=LotSource.metadata(lot,row,c,(type,id,data,key)->{
        assertArrayEquals(canonical(expected),data);
        return obj().put("objectRef","lake://"+UUID.randomUUID()).put("contentHash",digest(data))
            .put("state","VERIFIED").put("durable",true).put("typeCode",type);
      });
      var payload=LotHandoff.build(p,lot,row,c,nativeRow).message().required("payload");
      assertFalse(payload.required("canonicalPayload").has(str(p.fields.get("voce").required("target"),"propertyIri")));
    }
  }
}
