package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Whole lots: one difficult cell never decides for the other rows. */
class CodelistV3LotTest {
  record Lot(ObjectNode vector,ArrayNode rows,ArrayNode messages,ObjectNode outcome){}

  static Lot read(ObjectNode f)throws Exception{
    var bundle=CodelistV3Test.seal(f);
    var lot=f.withObject("/lot");
    var cache=new CodelistIndexCache(new CodelistV2ScaleTest.Artifacts(f),true);
    cache.v3=true;
    var plan=new MappingPlan(bundle,LotVectors.archive(f.get("model"),bundle),null,false,cache);
    var rows=arr();
    var messages=arr();
    for(var raw:f.required("records")){
      int ordinal=rows.size();
      var row=new LotCells(plan,Map.of()).read(MappingExchange.item(raw,ordinal),true)
          .put("ordinal",ordinal).put("page",0).put("offset",ordinal);
      row.set("position",MappingExchange.position(plan,lot));
      for(var part:row.path("contributions"))
        messages.add(LotHandoff.build(plan,lot,row,part,MappingExchange.metadata(lot,row,part)).message());
      rows.add(row);
    }
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    return new Lot(f,rows,messages,LotQuality.measure(bundle,lot,rows,messages,refs,obj()));
  }

  /** UDP verifies the same files. OUF_CODELIST_LOTS names a directory where to write them again. */
  static void exchange(String name,Lot lot)throws Exception{
    var file=obj();
    for(String k:List.of("published","manifest","pages","receipt","evidence","bundle","records"))file.set(k,lot.vector.get(k));
    file.set("handoffs",lot.messages);
    file.set("outcome",lot.outcome);
    String target=System.getenv("OUF_CODELIST_LOTS");
    if(target!=null)Files.write(Path.of(target,name+".json"),canonical(file));
    else try(var saved=CodelistV3LotTest.class.getResourceAsStream("/codelist-v3-lot/"+name+".json")){
      assertTrue(parse(canonical(file)).equals(parse(saved.readAllBytes())),name);
    }
  }

  /** The controlled column identifies a linked object that also receives its properties. */
  static ObjectNode linked(boolean key,boolean optional)throws Exception{
    var f=CodelistV3Test.lotVector();
    f.withObject("/published/rule/target").put("node","ente");
    for(String leaves:List.of("/bundle/include","/model/plan/leaves"))f.withObject(leaves+"/1/target").put("node","ente");
    for(String nodes:List.of("/bundle/nodes","/model/plan/nodes")){
      var step=f.withObject(nodes+"/0/path/0").put("optionalKey",optional);
      if(key)step.putArray("key").add("/tono");
    }
    if(key)f.withObject("/bundle/projections/1").put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    var records=f.putArray("records");
    records.addObject().put("sigla","R0").put("tono","Shared").put("codice","2024-01-01").put("nome","100000");
    records.addObject().put("sigla","R1").putNull("tono").putNull("codice").putNull("nome");
    records.addObject().put("sigla","R2").put("tono","").put("codice","").put("nome","");
    records.addObject().put("sigla","R3").put("tono"," \t ").put("codice"," ").put("nome"," ");
    records.addObject().put("sigla","R4");
    return f;
  }

  private static List<JsonNode> linked(Lot lot,int row){
    return lot.rows.get(row).path("contributions").valueStream()
        .filter(c->"ente".equals(c.at("/projection/node").asText())).toList();
  }

  @ParameterizedTest @CsvSource({"true,true","true,false","false,false"})
  void missingOriginalsAreNeitherKeyNorContent(boolean key,boolean optional)throws Exception{
    var lot=read(linked(key,optional));
    assertFalse(lot.rows.get(0).has("block"));
    assertEquals(key?arr().add("Shared"):arr(),linked(lot,0).getFirst().required("key"));
    for(int i=1;i<5;i++){
      assertEquals(key && !optional?"UNUSABLE_IDENTITY":"",lot.rows.get(i).path("block").asText(),"row "+i);
      assertEquals(List.of(),linked(lot,i),"row "+i);
      assertEquals(key && !optional?0:1,lot.rows.get(i).required("contributions").size(),"row "+i);
    }
    assertEquals(key && !optional?"BLOCKED":"COMPLETE",str(lot.outcome,"status"));
    if(optional || !key)exchange(key?"optional-key":"no-key",lot);
  }

  /** Adds one concept per label and binds the index again to the rule. */
  static void entries(ObjectNode f,String... labels){
    var page=f.withObject("/pages/0");
    var concepts=page.withArray("concepts");
    var model=concepts.get(0);
    for(String label:labels){
      String id=Integer.toString(100000+concepts.size());
      var c=(ObjectNode)model.deepCopy();
      c.put("iri","urn:synthetic:"+id).putArray("notations").add(id);
      c.putArray("labels").addObject().put("kind","PREF").put("language","it").put("value",label);
      concepts.add(c);
    }
    var manifest=f.withObject("/manifest").put("conceptCount",concepts.size());
    manifest.withObject("/pages/0").put("conceptCount",concepts.size()).put("pageHash",h(page));
    var projection=obj();
    for(String k:List.of("schemeIri","edition","revisionId"))projection.set(k,manifest.get(k));
    projection.set("concepts",concepts);
    manifest.put("snapshotHash",h(projection)).put("indexHash",h(without(manifest,"indexHash")));
    for(String k:List.of("snapshotHash","indexHash"))f.withObject("/published/rule").set(k,manifest.get(k));
    f.withObject("/receipt").set("indexHash",manifest.get("indexHash"));
  }

  static String words(String stem,int n){
    var out=new StringJoiner(" ");
    // Distinct words of letters only, all far from each other and from the labels.
    for(int i=0;i<n;i++)out.add(stem+(char)('a'+i%26)+(char)('a'+i/26)+stem);
    return out.toString();
  }

  @Test void aLongCellIsOnlyItsOwnOutcome()throws Exception{
    var f=CodelistV3Test.lotVector();
    String title=words("zeb",40);
    entries(f,"Rosso",title);
    var cells=new LinkedHashMap<String,String>();
    cells.put(words("qua",60),"NEGATIVE NONE");
    cells.put(words("qua",70),"NEGATIVE NONE");
    cells.put(words("qua",700),"NEGATIVE NONE");
    cells.put("w".repeat(600),"NEGATIVE NONE");
    cells.put(" ".repeat(5000)+"quarzo","NEGATIVE NONE");
    cells.put(title+" "+words("qua",30),"DOUBT WEAK");
    cells.put("il ".repeat(70)+"rosso","DOUBT WEAK");
    cells.put(" ".repeat(5000)+"rosso","DOUBT WEAK");
    cells.put(title,"POSITIVE EXACT");
    cells.put("rosso","POSITIVE EXACT");
    var records=f.putArray("records");
    for(String cell:cells.keySet())records.addObject().put("sigla","R"+records.size()).put("tono",cell).put("codice","2024-01-01");
    var lot=read(f);
    int i=0;
    for(String expected:cells.values()){
      var row=lot.rows.get(i);
      assertFalse(row.has("block"),"row "+i);
      var proof=row.at("/cells/1/resolution");
      assertEquals(expected,proof.path("class").asText()+" "+proof.path("reason").asText(),"row "+i);
      if(expected.startsWith("DOUBT"))assertEquals(i==5?"urn:synthetic:100003":"urn:synthetic:100002",
          proof.at("/alternatives/0").asText(),"row "+i);
      assertEquals(2,row.required("contributions").size());
      i++;
    }
    assertEquals("COMPLETE",str(lot.outcome,"status"));
    assertEquals(3,lot.outcome.at("/pendingSummary/occurrences").intValue());
    exchange("long-cells",lot);
  }

  /** Written by Semantic: cells beyond the search limits beside ordinary ones, with every expected value. */
  @Test void longCellsHaveTheSameOutcomeAsInTheOtherModules()throws Exception{
    try(var file=getClass().getResourceAsStream("/codelist-v3-long-cells.json")){
      var sample=parse(file.readAllBytes());
      var reader=reader(sample);
      for(var c:sample.get("cases")){
        var value=reader.resolve(c.get("input"));
        assertEquals(new String(canonical(c.get("expected"))),new String(canonical(value)));
      }
      assertEquals(13,sample.get("cases").size());
    }
  }

  static CodelistV2 reader(JsonNode f){
    var pages=f.required("pages");
    return new CodelistV2(f.get("published"),f.get("receipt"),f.get("evidence"),
        new CodelistV2Index(f.get("manifest"),(i,d)->pages.get(i),Long.MAX_VALUE),true);
  }

  /** Evidence whose reference date comes from a column, in the order of the source and not of the dates. */
  static ObjectNode dated(int concepts,int dates,int tuples)throws Exception{
    var f=CodelistV3Test.lotVector();
    var labels=new String[concepts];
    for(int i=0;i<concepts;i++)labels[i]=words("qua",1+i%3)+" "+i;
    var first=java.time.LocalDate.of(2001,1,1);
    entries(f,labels);
    for(int i=2;i<concepts+2;i++)f.withObject("/pages/0/concepts/"+i+"/intervals/0").put("from",first.plusDays(i%dates*10L).toString());
    entries(f);
    CodelistV2ScaleTest.seal(f);
    var plain=reader(f);
    var observations=arr();
    var rows=new CodelistV3.Counts();
    for(int i=0;i<tuples;i++){
      var o=observations.addObject().put("frequency",1);
      var input=o.putArray("input");
      input.addObject().put("field","/tono").put("original",labels[i%concepts]);
      // One step past half of the calendar: no two consecutive rows share an interval.
      input.addObject().put("field","/codice").put("original",first.plusDays((i*(dates/2+1L))%dates*10+i/dates%10).toString());
      input.addObject().put("field","/nome").putNull("original");
      rows.add(plain.resolve(input),1);
    }
    f.withObject("/evidence").set("observations",observations);
    var receipt=f.withObject("/receipt").put("status","VERIFIED_PARTIAL");
    receipt.set("rows",rows.json());
    receipt.set("distinct",rows.json());
    CodelistV2ScaleTest.seal(f);
    return f;
  }

  @Test void evidenceVisitsAdjacentDatesTogether()throws Exception{
    var f=dated(40,60,300);
    long positive=f.at("/receipt/rows/positive").longValue(),negative=f.at("/receipt/rows/negative").longValue();
    assertTrue(positive>50 && negative>50);
    var reader=reader(f);
    assertTrue(reader.engine.index.builds()<=60,"builds "+reader.engine.index.builds());
  }

  /** Rows come in the order of the source: the same few intervals return again and again. */
  @Test void rowsWithScatteredDatesShareTheirInterval()throws Exception{
    var f=dated(40,60,300);
    var reader=reader(f);
    int before=reader.engine.index.builds(),row=0;
    var days=List.of("2001-01-02","2001-05-02","2001-01-12","2001-06-02","2001-03-02","2001-07-02");
    for(var o:f.at("/evidence/observations")){
      var input=o.required("input").deepCopy();
      ((ObjectNode)input.get(0)).put("original","riga "+row);
      ((ObjectNode)input.get(1)).put("original",days.get(row++%days.size()));
      reader.resolve(input);
    }
    assertEquals(300,row);
    assertTrue(reader.engine.index.builds()-before<=6,"builds "+(reader.engine.index.builds()-before));
  }
}
