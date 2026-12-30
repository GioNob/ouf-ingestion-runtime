package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

/**
 * The candidates and grants come from CsvAgreementV3Test in Onboarding, from synthetic data. Every
 * file goes through the checks of CHECK and INSTALL and then through a whole lot. UDP keeps the
 * messages and the outcome written here: rebuild them with -Dcsv.agreement.write=true.
 */
class CsvAgreementV3Test {
  static final Path ROOT=Path.of("src/test/resources/csv-agreement-v3");

  // As written by Onboarding in dated-partial: the unreadable cells of each typed column, by row.
  private static final Map<String,Map<Integer,String>> UNREADABLE=Map.of(
      "posti",Map.of(20,"n.d.",150,"da verificare"),
      "giorno",Map.of(21,"2024-02-30",150,"n.d."),
      "scadenza",Map.of(22,"31/02/2026",150,"da definire"),
      "chiusura",Map.of(23,"00-00-0000",150,"-"),
      "avvio",Map.of(24,"00/00/0000",150,"n.d."));

  static Stream<String> cases()throws Exception{
    try(var files=Files.list(ROOT)){
      return files.map(p->p.getFileName().toString()).filter(p->p.endsWith(".json") && !p.equals("index.json"))
          .map(p->p.substring(0,p.length()-5)).sorted().toList().stream();
    }
  }

  private static final class Artifacts extends JdbcTemplate {
    final Map<String,byte[]> stored=new HashMap<>();
    Artifacts(JsonNode index,JsonNode proofs){
      stored.put(str(index.required("manifest"),"indexHash"),canonical(without(index.required("manifest"),"indexHash")));
      for(var page:index.required("pages"))stored.put(h(page),canonical(page));
      for(var entry:proofs.properties())stored.put(entry.getKey(),canonical(entry.getValue()));
    }
    @Override @SuppressWarnings("unchecked")
    public <T> List<T> query(String sql,RowMapper<T> mapper,Object... args){
      var value=stored.get(args[2]);
      return value==null?List.of():List.of((T)value);
    }
    @Override @SuppressWarnings("unchecked")
    public <T> T queryForObject(String sql,Class<T> type,Object... args){
      assertTrue(sql.contains("count(distinct digest) from ouf_ingestion.codelist_artifact"));
      return (T)Integer.valueOf((int)Arrays.stream(((String)args[2]).split(",")).filter(stored::containsKey).count());
    }
  }

  static CodelistIndexCache cache(JsonNode fixture)throws Exception{
    var cache=new CodelistIndexCache(new Artifacts(parse(Files.readAllBytes(ROOT.resolve("index.json"))),
        fixture.required("artifacts")),true);
    cache.v3=true;
    return cache;
  }
  static MappingPlan plan(JsonNode fixture)throws Exception{
    var candidate=(ObjectNode)fixture.required("candidate");
    var grant=fixture.at("/grant/grant");
    assertEquals(h(candidate),str(grant,"candidateHash"));
    // The same door the candidate comes through, before anything reads it.
    boolean versioned=candidate.required("asset").has("version");
    if(versioned){
      try{CsvVersion.exchange(candidate,true);}
      catch(FrozenContractValidator.ContractViolation invalid){throw new AssertionError(invalid.paths().toString(),invalid);}
    }
    else if(CodelistV2Exchange.selected(candidate.required("evidence")))
      CodelistV2Exchange.request("CHECK_I",candidate,List.of(),16_777_216);
    var cache=cache(fixture);
    var archive=MappingAuthority.candidateArchive(candidate,grant,versioned);
    var gateway=new MappingActivation.Gateway(candidate,str(archive.scope(),"tenant"));
    var execution=PublishedExecutionMapper.map(gateway.mappingPublication(gateway.active).execution());
    var plan=new MappingPlan(candidate.required("mapping"),archive,execution,true,cache,true);
    MappingInstallation.checkNative(candidate.required("publication"),plan);
    return plan;
  }

  /** The same file with more rows, as Onboarding would describe it. Only the hashes that depend on them change. */
  private static JsonNode enlarged(JsonNode original,int rows)throws Exception{
    var fixture=(ObjectNode)original.deepCopy();
    var candidate=(ObjectNode)fixture.required("candidate");
    int before=candidate.at("/evidence/model/source/observed/rowCount").intValue();
    var asset=(ObjectNode)candidate.required("asset");
    String group=asset.at("/rowGroups/0").textValue();
    var hashes=asset.putArray("rowHashes");
    var groups=asset.putArray("rowGroups");
    for(int row=0;row<rows;row++){
      hashes.add("sha256:%064x".formatted(row));
      groups.add(group);
    }
    ((ObjectNode)candidate.at("/evidence/model/source/observed")).put("rowCount",rows);
    ((ObjectNode)candidate.at("/publication/extractionProfile/runtime/execution")).put("maxRows",Math.max(10_000,rows));
    // The added rows repeat the first value, which has a term.
    for(var proof:fixture.required("artifacts")){
      if(proof.has("observations")){
        var first=(ObjectNode)proof.at("/observations/0");
        first.put("frequency",first.required("frequency").intValue()+rows-before);
      }else{
        var counts=(ObjectNode)proof.required("rows");
        for(String count:List.of("positive","total"))counts.put(count,counts.required(count).intValue()+rows-before);
      }
    }
    return rebind(fixture);
  }

  private static JsonNode rebind(JsonNode fixture)throws Exception{
    var candidate=fixture.required("candidate");
    JsonNode changed=fixture;
    var binding=candidate.at("/evidence/model/result/binding");
    changed=replaced(changed,str(binding,"profileHash"),h(candidate.at("/evidence/model/source")));
    // Receipts are named by their content, which cites the profile.
    for(boolean moved=true;moved;){
      moved=false;
      for(var receipt:changed.required("artifacts").properties())if(!receipt.getKey().equals(h(receipt.getValue()))){
        changed=replaced(changed,receipt.getKey(),h(receipt.getValue()));
        moved=true;
        break;
      }
    }
    changed=replaced(changed,str(binding,"planHash"),h(changed.at("/candidate/evidence/model/plan")));
    changed=replaced(changed,str(binding,"basisHash"),signature(changed.at("/candidate/evidence/model"),"result"));
    var publication=changed.at("/candidate/publication");
    changed=replaced(changed,str(publication,"checksum"),signature(publication,"checksum"));
    var mapping=changed.at("/candidate/mapping");
    return replaced(changed,str(mapping,"bundleHash"),signature(mapping,"bundleHash"));
  }
  private static String signature(JsonNode document,String without){
    ObjectNode signed=document.deepCopy();
    signed.remove(without);
    return h(signed);
  }
  private static JsonNode replaced(JsonNode fixture,String before,String after)throws Exception{
    return parse(fixture.toString().replace(before,after).getBytes(StandardCharsets.UTF_8));
  }

  @ParameterizedTest @ValueSource(ints={10_000,10_001,100_000})
  void theCheckAcceptsAFileOfManyRows(int rows)throws Exception{
    for(String name:List.of("open-linked","dated-partial")){
      var fixture=enlarged(parse(Files.readAllBytes(ROOT.resolve(name+".json"))),rows);
      var candidate=fixture.required("candidate");
      ((ObjectNode)fixture.at("/grant/grant")).put("candidateHash",h(candidate)).put("evidenceHash",h(candidate.required("evidence")));
      CodelistV2Exchange.request("CHECK_I",candidate,List.of(),16_777_216);
      assertNotNull(plan(fixture));
      // The declared limit covers the rows of the file.
      var fewer=enlarged(fixture,rows);
      ((ObjectNode)fewer.at("/candidate/publication/extractionProfile/runtime/execution")).put("maxRows",9_999);
      assertThrows(RuntimeException.class,()->CodelistV2Exchange.request("CHECK_I",fewer.required("candidate"),List.of(),16_777_216));
    }
  }

  @Test void outcomeCopiesMatchContractBytes()throws Exception{
    String name="csv-lot-outcomes-v3.json";
    try(var contracts=Files.walk(Path.of("contracts"));var resources=Files.walk(Path.of("src"))){
      var authorities=contracts.filter(p->p.endsWith(name)).toList();
      org.junit.jupiter.api.Assumptions.assumeFalse(authorities.isEmpty(),"Missing contracts/**/"+name);
      assertEquals(1,authorities.size());
      byte[] expected=lfBytes(authorities.getFirst());
      var copies=resources.filter(p->p.endsWith(name)).toList();
      assertTrue(copies.contains(ROOT.resolveSibling(name)));
      for(var copy:copies)assertArrayEquals(expected,lfBytes(copy),copy.toString());
    }
  }

  private static byte[] lfBytes(Path path)throws Exception{
    return Files.readString(path).replace("\r\n","\n").getBytes(StandardCharsets.UTF_8);
  }

  @Test void onboardingOutcomesAndGeneratedManifests()throws Exception{
    var reference=parse(Files.readAllBytes(ROOT.resolveSibling("csv-lot-outcomes-v3.json")));
    assertEquals(27,reference.size());
    for(var entry:reference.properties()){
      String name=entry.getKey();
      var expected=entry.getValue();
      var generated=parse(Files.readAllBytes(ROOT.resolve("lots/"+name+".json")));
      var actual=generated.required("outcome");
      for(var outcome:List.of(expected,actual))
        assertEquals(signature(outcome,"outcomeHash"),str(outcome,"outcomeHash"),name);
      var items=generated.required("handoffs").valueStream().map(m->m.required("item"))
          .sorted(Comparator.comparing(item->str(item,"handoffId"))).toList();
      assertEquals(h(JSON.valueToTree(items)),str(actual,"handoffsHash"),name);
      // These four reference outcomes still carry the previous delivery manifest.
      if(Set.of("keyed","nested","local-nested","open-local-nested").contains(name)){
        assertEquals(without(without(expected,"outcomeHash"),"handoffsHash"),
            without(without(actual,"outcomeHash"),"handoffsHash"),name);
      }else assertEquals(expected,actual,name);
    }
  }

  @ParameterizedTest @MethodSource("cases")
  void everyCandidateRunsAWholeLot(String name)throws Exception{
    var fixture=parse(Files.readAllBytes(ROOT.resolve(name+".json")));
    var candidate=fixture.required("candidate");
    wholeLot(name,fixture,plan(fixture),candidate.required("asset"));
  }

  // Repeat the last string column, including its values, frequencies and visibility.
  private static ObjectNode wide(ObjectNode fixture)throws Exception{
    var candidate=fixture.withObject("/candidate");
    var source=candidate.withObject("/evidence/model/source");
    var projection=source.withObject("/projection");
    var header=projection.withArray("header");
    var publication=candidate.withObject("/publication");
    var runtime=publication.withObject("/extractionProfile/runtime");
    var manifest=candidate.withObject("/evidence/manifest");
    var turtle=new StringBuilder(str(manifest,"turtle"));
    var rows=parse(Files.readAllBytes(ROOT.resolve("lots/open-linked.json"))).required("rows");
    var hashes=candidate.withObject("/asset").putArray("rowHashes");
    String original=header.get(header.size()-1).asText();
    var leaves=candidate.withArray("/evidence/model/plan/leaves");
    var template=leaves.get(leaves.size()-1);
    String property=str(template.required("target"),"propertyIri");
    while(header.size()<512){
      // Three bindings already describe the classes and the relationship. Reuse
      // three properties across the two nodes, as in CsvRepeatedPropertyTest.
      boolean linked=header.size()>=509;
      String field="c"+header.size(),iri=property+(linked?header.size()-505:header.size());
      header.add(field);
      projection.withObject("/columns").set(field,projection.at("/columns/"+original));
      source.withObject("/observed/columns").set(field,source.at("/observed/columns/"+original));
      ObjectNode leaf=template.deepCopy();
      leaf.put("field",field).withObject("/target").put("propertyIri",iri);
      if(linked)leaf.withObject("/target").set("node",candidate.at("/mapping/nodes/0/id"));
      leaves.add(leaf);
      candidate.withArray("/mapping/include").add(leaf);
      for(var row:rows)((ObjectNode)row).set(field,row.required(original));
      publication.withArray("/semanticMapping/propertyMappings").addObject()
          .put("sourceField",field).put("targetPropertyIri",iri).put("transform","IDENTITY");
      if(linked)continue;
      publication.withArray("dataAccessPolicies").addObject().put("scope","PROPERTY").put("target",iri).put("label","OPEN");
      var props=runtime.withArray("/udp/materialization/properties");
      ObjectNode prop=props.get(props.size()-1).deepCopy();
      props.add(prop.put("propertyIri",iri).put("sourceField",iri));
      for(var parent:List.of(publication,publication.withObject("/semanticMapping")))parent.withArray("semanticRefs").add(iri+"@1");
      ObjectNode binding=publication.at("/semanticReferenceBindings/0").deepCopy();
      publication.withArray("semanticReferenceBindings").add(binding.put("semanticId",iri)
          .put("revisionId",UUID.nameUUIDFromBytes(canonical(leaf)).toString()));
      turtle.append("\n<").append(iri).append("> a owl:DatatypeProperty ; rdfs:domain :Modulo ; rdfs:range xsd:string .");
    }
    publication.withObject("/extractionProfile/projection").set(str(candidate.at("/mapping/scope"),"typeCode"),header);
    manifest.put("turtle",turtle.toString());
    var text=new StringBuilder();
    for(var key:header)text.append(key.asText()).append(';');
    text.setCharAt(text.length()-1,'\n');
    for(var row:rows){
      hashes.add(h(row));
      for(var key:header)text.append(row.required(key.asText()).asText("")).append(';');
      text.setCharAt(text.length()-1,'\n');
    }
    fixture.put("csv",text.toString());
    byte[] bytes=text.toString().getBytes(StandardCharsets.UTF_8);
    runtime.withObject("/execution").put("expectedSize",bytes.length);
    var snapshot=obj().put("schemaVersion",str(source,"schemaVersion"));
    snapshot.set("projection",projection);
    var changed=replaced(fixture,str(source,"schemaHash"),h(snapshot));
    changed=replaced(changed,str(candidate.at("/mapping/model/catalog"),"hash"),h(manifest));
    changed=replaced(changed,str(candidate.required("asset"),"fileHash"),digest(bytes));
    var result=(ObjectNode)rebind(changed);
    result.withObject("/grant/grant").put("evidenceHash",h(result.at("/candidate/evidence")));
    return result;
  }

  @Test void versionedVocabularyLinksAndVisibility(@org.junit.jupiter.api.io.TempDir Path directory)throws Exception{
    String name="open-linked";
    var original=(ObjectNode)parse(Files.readAllBytes(ROOT.resolve(name+".json")));
    // Same frozen lot with versioning off, including the bytes of every handoff.
    wholeLot(name,original,plan(original),original.at("/candidate/asset"));
    var fixture=wide(original);
    var candidate=fixture.withObject("/candidate");
    var asset=candidate.withObject("/asset");
    var hashes=asset.remove("rowHashes");
    var labels=asset.remove("rowGroups");
    var sample=CsvLotVersionTest.vector("01-new");
    var version=sample.withObject("/asset/version");
    var identity=version.withObject("/identityPlan");
    identity.withObject("/groups/0/key/0").set("field",candidate.at("/mapping/groups/0/key/0"));
    var node=candidate.at("/mapping/nodes/0");
    var link=identity.withObject("/nodes/0");
    link.set("node",node.required("id"));
    link.set("propertyIri",node.at("/path/0/propertyIri"));
    version.put("identityPlanHash",h(identity));
    version.withObject("/confirmedCounts").put("new",hashes.size()).put("heldRows",0);
    var page=CsvLotVersionTest.page(sample,asset,hashes,labels);
    fixture.withObject("/grant/grant").put("candidateHash",h(candidate));
    var plan=plan(fixture);
    assertTrue(plan.controlled && plan.v2);
    var lists=CsvLists.collect(new LotJournal(directory,16L<<20),h(candidate),asset,q->page,()->{});
    CsvLists.counts(candidate,lists);
    var state=obj();
    state.set("asset",asset);
    state.set("lists",lists);
    wholeLot(name,fixture,plan,CsvLists.expand(state));
  }

  private void wholeLot(String name,JsonNode fixture,MappingPlan plan,JsonNode asset)throws Exception{
    var grant=fixture.at("/grant/grant");
    var lot=grant.required("lot");
    var client=new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused"){
      @Override byte[] lotCsv(ExecutionBundle b,LotCredentials credentials,String scope){
        var bytes=str(fixture,"csv").getBytes(StandardCharsets.UTF_8);
        verifyCsv(bytes,bytes.length,(String)b.configuration().get("expectedHash"));
        return bytes;
      }
    };
    var page=MappingInput.page(lot,plan,plan.execution,grant,null,client,null);
    assertTrue(page.closed());
    ((ObjectNode)page.position()).put("acquiredAt","2026-01-02T00:01:00Z");
    var rows=arr();
    var messages=arr();
    var raws=arr();
    for(var input:page.records()){
      int ordinal=rows.size();
      var row=new LotCells(plan,MappingInput.listChanges(grant)).read(input.original()).put("ordinal",ordinal);
      assertFalse(row.has("block"),name+" row "+ordinal);
      assertEquals(asset.at("/rowHashes/"+ordinal),row.required("rawHash"));
      assertEquals(asset.at("/rowGroups/"+ordinal),row.required("group"));
      row.set("position",page.position());
      raws.add(parse(input.original()));
      for(var part:row.required("contributions")){
        var metadata=LotSource.metadata(lot,row,part,(type,id,bytes,key)->obj()
            .put("objectRef","lake://"+UUID.nameUUIDFromBytes(canonical(arr().add(key)))).put("contentHash",digest(bytes))
            .put("state","VERIFIED").put("durable",true).put("typeCode",type));
        var message=LotHandoff.build(plan,lot,row,part,metadata).message();
        if(plan.localKey)CsvLocalKey.verifyMessage(plan.bundle,row.required("original"),asset,message,lot,plan.access.labels());
        messages.add(message);
      }
      rows.add(row);
    }
    var outcome=LotQuality.measure(plan.bundle,lot,rows,messages,
        new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj(),asset.get("version"));
    assertEquals("COMPLETE",str(outcome,"status"),()->outcome.required("blocks").toString());
    assertEquals(rows.size(),outcome.required("represented").intValue());
    // The person approved these counts. The lot must find the same ones in the same file.
    for(var measure:outcome.required("measures")){
      var leaf=plan.fields.get(str(measure,"field"));
      if(!leaf.at("/codelist/rule").isObject())continue;
      var receipt=fixture.required("artifacts").required(leaf.at("/codelist/verification/receiptHash").asText());
      for(String bucket:List.of("rows","distinct"))
        assertEquals(h(receipt.required(bucket)),h(measure.at("/summary/"+bucket)),name+" "+bucket);
    }

    var result=obj();
    result.set("lot",lot);
    result.set("rows",raws);
    result.set("handoffs",messages);
    result.set("outcome",outcome);
    var file=ROOT.resolve("lots/"+name+".json");
    if(!asset.has("version") && Boolean.getBoolean("csv.agreement.write")){
      Files.createDirectories(file.getParent());
      Files.write(file,canonical(result));
    }
    var frozen=parse(Files.readAllBytes(file));
    if(asset.has("version")){
      assertEquals(512,plan.fields.size());
      assertEquals(frozen.required("handoffs").size(),messages.size());
      assertEquals(512,raws.get(0).size());
      var last=str(plan.fields.get("c511").required("target"),"propertyIri");
      var linked=messages.at("/1/payload");
      assertEquals(raws.at("/0/c511"),linked.required("canonicalPayload").required(last));
      for(int i=0;i<messages.size();i++){
        var before=frozen.at("/handoffs/"+i+"/payload");
        var after=messages.at("/"+i+"/payload");
        assertEquals(before.required("lotOccurrence"),after.required("lotOccurrence"));
        assertEquals(before.required("dataAccessLabels"),after.required("dataAccessLabels"));
        assertEquals(before.path("codeResolutions"),after.path("codeResolutions"));
      }
    }else if(name.equals("open-linked"))assertArrayEquals(Files.readAllBytes(file),canonical(result));
    else assertEquals(h(frozen),h(result));
  }

  /** The person confirmed day/month/year: the calendar date is stored, the cell of the file is kept. */
  @Test
  void italianDatesBecomeCalendarDates()throws Exception{
    var lot=parse(Files.readAllBytes(ROOT.resolve("lots/dated-dmy.json")));
    var dates=new ArrayList<String>();
    for(var message:lot.required("handoffs"))for(var field:List.of("scadenza","chiusura"))
      if(message.at("/payload/canonicalPayload").has("urn:fixture:prisma:"+field))
        dates.add(message.at("/payload/canonicalPayload").get("urn:fixture:prisma:"+field).textValue());
    assertTrue(dates.containsAll(List.of("1999-10-22","2026-04-03","2024-02-29","2025-11-12")),dates::toString);
    assertTrue(dates.stream().allMatch(d->d.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")),dates::toString);
    assertEquals("22/10/1999",lot.at("/rows/0/scadenza").textValue());
    assertEquals(" 12-11-2025 ",lot.at("/rows/4/chiusura").textValue());
  }

  /** D-191: an unreadable cell loses its value and nothing else. The row, its other values and the original stay. */
  @Test
  void unreadableCellsStayEmptyAndKeepTheirOriginal()throws Exception{
    var lot=parse(Files.readAllBytes(ROOT.resolve("lots/dated-partial.json")));
    var outcome=lot.required("outcome");
    assertEquals("COMPLETE",str(outcome,"status"));
    assertEquals(300,outcome.required("rows").intValue());
    assertEquals(300,outcome.required("represented").intValue());
    for(String none:List.of("blocks","excluded","reviews"))assertTrue(outcome.required(none).isEmpty(),none);
    var warnings=new TreeMap<String,Integer>();
    for(var anomaly:outcome.required("anomalies"))if("FORMAT".equals(str(anomaly,"code")))
      warnings.put(str(anomaly,"field"),anomaly.required("count").intValue());
    // Two for each column, ten in all: a cell already empty in the file gives none.
    assertEquals(Map.of("posti",2,"giorno",2,"scadenza",2,"chiusura",2,"avvio",2),warnings);

    var records=new TreeMap<Integer,JsonNode>();
    var linked=new TreeMap<Integer,JsonNode>();
    for(var message:lot.required("handoffs")){
      var at=message.at("/payload/lotOccurrence");
      assertNull(("record".equals(str(at,"node"))?records:linked)
          .put(at.required("ordinal").intValue(),message.at("/payload/canonicalPayload")));
    }
    assertEquals(300,records.size());
    for(int n=0;n<300;n++){
      var row=lot.required("rows").get(n);
      for(var column:UNREADABLE.entrySet()){
        String field=column.getKey(),original=row.required(field).textValue();
        String unreadable=column.getValue().get(n);
        if(unreadable!=null)assertEquals(unreadable,original);
        boolean empty=original==null || original.isBlank();
        var values=("avvio".equals(field)?linked:records).get(n);
        // The date is the only property of the linked object: unreadable leaves it without values,
        // empty in the file means that it does not exist.
        if("avvio".equals(field))assertEquals(!empty,values!=null,"linked object of row "+n);
        if(values!=null)assertEquals(unreadable==null && !empty,values.has("urn:fixture:prisma:"+field),field+" of row "+n);
      }
      assertEquals(str(row,"id_sede"),str(records.get(n),"urn:fixture:prisma:sigla"));
    }
    assertEquals(297,linked.size());
    assertEquals(List.of(24,150),linked.entrySet().stream().filter(e->e.getValue().isEmpty()).map(Map.Entry::getKey).toList());
  }

  @ParameterizedTest @ValueSource(strings={"/target/schemeIri","/target/level","/indexHash","/unmatchedPolicy"})
  void onePropertyKeepsOneVocabulary(String path)throws Exception{
    var mapping=parse(Files.readAllBytes(ROOT.resolve("shared-vocabulary.json"))).at("/candidate/mapping");
    var shared=mapping.required("include").valueStream()
        .filter(l->"urn:fixture:property".equals(l.at("/target/propertyIri").asText())).toList();
    assertEquals(2,shared.size());
    Map<String,JsonNode> columns=Map.of("voce",obj().put("type","string"),"categoria",obj().put("type","string"));
    CsvPropertyConflict.checkLeaves(shared.get(0),shared.get(1),columns);
    int cut=path.lastIndexOf('/');
    ((ObjectNode)shared.get(1).at("/codelist/rule"+path.substring(0,cut))).put(path.substring(cut+1),"urn:other");
    assertEquals("CSV_PROPERTY_MATERIALIZATION_CONFLICT",assertThrows(CsvPropertyConflict.class,
        ()->CsvPropertyConflict.checkLeaves(shared.get(0),shared.get(1),columns)).getMessage());
  }
}
