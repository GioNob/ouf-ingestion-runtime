package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

class CsvKeyPathTest {
  @TempDir Path dir;
  private static JsonNode vectors()throws Exception{
    return parse(Files.readAllBytes(Path.of("contracts/ouf.csv-key.v1/vectors.json")));
  }
  @TestFactory List<DynamicTest> paths()throws Exception{
    var doc=vectors();
    var tests=new ArrayList<DynamicTest>();
    for(var c:doc.required("cases"))for(boolean bulk:List.of(false,true))
      tests.add(DynamicTest.dynamicTest(str(c,"id")+" bulk="+bulk,
          ()->exercise(doc.required("plans").required(str(c,"plan")),c,bulk,null)));
    assertEquals(106,tests.size());
    return tests;
  }

  @Test void onlyExcludedContent()throws Exception{
    var plan=(ObjectNode)vectors().at("/plans/other-incomplete");
    ((ObjectNode)plan.at("/groups/1")).putArray("when");
    ((ObjectNode)plan.at("/leaves/3")).put("action","EXCLUDE");
    var c=sample(arr().add(arr().addNull().addNull().addNull().add("outside"))
        .add(arr().add("A").add("1").add("a")).add(arr().add("A").add("2").add("a")),0);
    for(boolean bulk:List.of(false,true))exercise(plan,c,bulk,null);
  }
  private static ObjectNode sample(ArrayNode rows,int... held){
    var c=obj();
    c.set("rows",rows);
    c.putObject("expect").put("outcome","PASS").set("held",JSON.valueToTree(held));
    return c;
  }
  @Test void hiddenConfirmation()throws Exception{
    var plan=vectors().at("/plans/roles-separate");
    var missing=arr().add("A").add("1");
    var good=arr().add("A").add("2").add("a");
    var rows=arr().add(missing).add(missing).add(good);
    var approval=arr().add("!NODE_KEY_MISSING").add("!NODE_KEY_MISSING").add("A");
    for(boolean bulk:List.of(false,true)){
      exercise(plan,sample(rows,0,1),bulk,approval);
      exercise(plan,sample(rows,0,1),bulk,arr().add("!KEY_REPEATED").add("!KEY_REPEATED").add("A"));
      var singleton=arr().add(missing).add(good).add(good).add(arr().add("A").add("4").add("b"));
      exercise(plan,sample(singleton,0,1,2),bulk,
          arr().add("!NODE_KEY_MISSING").add("!KEY_REPEATED").add("!KEY_REPEATED").add("A"));
      exercise(plan,sample(rows.deepCopy().add(good),0,1),bulk,approval.deepCopy().add("!IDENTICAL_COPY"));
      for(var wrong:List.of(approval.deepCopy().add("!KEY_REPEATED").add("!KEY_REPEATED"),
          approval.deepCopy().add("!KEY_MISSING").add("!KEY_MISSING"))){
        var more=arr().add("A").add("3");
        assertThrows(CsvKeys.Difference.class,()->exercise(plan,sample(rows.deepCopy().add(more).add(more)),bulk,wrong));
      }
    }
  }

  // The key contract supplies plans, not publications. Supply the lot envelope and projections from a CSV fixture.
  private static LotBulkFile.Source source(JsonNode plan,byte[] bytes,ArrayNode labels,ArrayNode hashes){
    String hash=digest(bytes);
    var config=Map.<String,Object>of("expectedHash",hash,"expectedSize",bytes.length,"maxRows",labels.size(),
        "maxColumns",plan.required("leaves").size(),"maxCellChars",128,"identityFields",List.of(plan.at("/leaves/0/field").asText()),"csvDelimiter",";");
    var execution=new ExecutionBundle("bundle","1",hash,"source","INTERNAL_MANAGED_CSV","object:fixture",config);
    var b=(ObjectNode)LotVectors.fixture("esempi/bundle-liste");
    var archive=LotVectors.archive("liste",b);
    var p=new MappingPlan(b,archive,execution);
    ((ObjectNode)archive.model()).set("plan",plan);
    ((ObjectNode)p.source.required("observed")).put("fileHash",hash).put("rowCount",labels.size());
    b=(ObjectNode)p.bundle;
    b.set("groups",plan.required("groups"));
    b.set("nodes",plan.required("nodes"));
    var include=b.putArray("include");
    p.fields.clear();
    p.columns.clear();
    for(var leaf:plan.required("leaves"))if("INCLUDE".equals(str(leaf,"action"))){
      var field=str(leaf,"field");
      var copy=((ObjectNode)leaf).deepCopy().put("dataAccessLabel","OPEN");
      include.add(copy);
      p.fields.put(field,copy);
      p.columns.put(field,obj().put("type","string"));
    }
    var projections=b.withArray("projections");
    for(var node:plan.required("nodes")){
      String id=str(node,"id");
      p.nodes.put(id,node);
      for(int i=1;i<=node.required("path").size();i++)
        projections.add(((ObjectNode)projections.get(0)).deepCopy().put("node",id).put("step",i));
    }
    var lot=CsvVectors.lot(p);
    var asset=obj().put("fileHash",hash);
    asset.set("unitProfileRef",p.source.required("unitProfileRef"));
    asset.set("rowGroups",labels);
    asset.set("rowHashes",hashes);
    return new LotBulkFile.Source(lot,p,MappingExchange.position(p,lot),asset,Map.of(),"lake://"+UUID.nameUUIDFromBytes(bytes));
  }

  private void exercise(JsonNode plan,JsonNode c,boolean bulk,ArrayNode approval)throws Exception{
    var rows=c.required("rows");
    var expected=c.required("expect");
    var fields=CsvKeys.names(vectors().at("/conventions/header"));
    var csv=new StringBuilder(String.join(";",fields)+"\n");
    var hashes=arr();
    var check=approval==null?new CsvKeys(plan,rows.size(),false):CsvKeys.forFile(obj().set("plan",plan),approval);
    for(int i=0;i<rows.size();i++){
      var row=obj();
      var line=new StringJoiner(";");
      for(int j=0;j<fields.size();j++){
        var value=rows.get(i).path(j).asText(null);
        line.add(value==null?"":value);
        row.put(fields.get(j),value);
      }
      csv.append(line).append('\n');
      check.add(i,row,null,has(c.path("notRecords"),JSON.valueToTree(i))?"!NOT_A_RECORD":approval==null?null:approval.get(i).asText());
      for(var leaf:plan.required("leaves"))if("EXCLUDE".equals(str(leaf,"action")))row.remove(str(leaf,"field"));
      hashes.add(h(row));
    }
    var result=check.finish();
    assertEquals(expected.path("code").textValue(),result.code());
    ArrayNode labels=approval==null?JSON.valueToTree(result.labels()):approval;
    byte[] bytes=csv.toString().getBytes(StandardCharsets.UTF_8);
    var src=source(plan,bytes,labels,hashes);
    try(var pool=Executors.newFixedThreadPool(2)){
      if(!"PASS".equals(str(expected,"outcome"))){
        var refused=src;
        assertThrows(CsvKeys.Difference.class,()->read(refused,bytes,bulk,0,0,pool));
        return;
      }
      int mid=rows.size()/2;
      var file=Files.createTempFile(dir,"trace",".json");
      Files.write(file,canonical(read(src,bytes,bulk,0,mid,pool)));
      src=source(plan,bytes,labels,hashes);
      var all=(ArrayNode)parse(Files.readAllBytes(file));
      all.addAll(read(src,bytes,bulk,mid,rows.size(),pool));
      var quality=new LotQuality.Rows(src.plan().bundle,src.lot(),bulk);
      var items=new LotBulkItems();
      var held=arr();
      var copies=arr();
      int entered=0;
      for(int i=0;i<rows.size();i++){
        var record=all.required(i);
        var trace=record.required("trace");
        assertFalse(trace.has("block"),trace::toString);
        quality.add(trace);
        var label=labels.get(i).asText();
        if(CsvKeys.held(str(trace,"group")))held.add(i);
        if("!IDENTICAL_COPY".equals(str(trace,"group")))copies.add(i);
        for(var item:record.required("items"))items.add(item);
        assertEquals(label,str(trace,"group"));
        boolean delivered=!MappingAuthority.csvCode(label);
        assertEquals(delivered,!record.required("sent").isEmpty());
        if(delivered)entered++;
        for(var occurrence:record.required("sent")){
          assertEquals(i,occurrence.required("ordinal").asInt());
          assertEquals(label,str(occurrence,"group"));
        }
      }
      assertEquals(expected.required("held"),held);
      var expectedCopies=arr();
      if(approval!=null)for(int i=0;i<approval.size();i++)if("!IDENTICAL_COPY".equals(approval.get(i).textValue()))expectedCopies.add(i);
      assertEquals(expectedCopies,copies);
      var out=quality.finish(items.size(),items.hash(),new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj());
      assertEquals(entered,out.required("represented").asInt());
      assertEquals("COMPLETE",str(out,"status"),()->out.path("blocks").toString());
      if(bulk){
        // Delivery reconstructs the file and serializes only the rows with elements.
        var group=new LotBulkGroup();
        var expectedRows=arr();
        for(int i=0;i<all.size();i++)if(!all.get(i).required("sent").isEmpty())expectedRows.add(i);
        try(var fileRows=new LotBulkFile(src,bytes,0,false,i->true,pool,2)){
          for(var r=fileRows.next();r!=null;r=fileRows.next()){
            assertEquals(all.get(r.ordinal()).required("items"),JSON.valueToTree(r.elements().stream().map(LotBulkFile.Element::item).toList()));
            if(!r.elements().isEmpty())group.add(r);
          }
        }
        var body=parse(group.body(str(src.lot(),"lotId"),str(group.declared(),"itemsHash")));
        var delivered=arr();
        body.required("rows").forEach(row->delivered.add(row.required("ordinal")));
        assertEquals(expectedRows,delivered);
      }
    }
  }
  private static ArrayNode read(LotBulkFile.Source src,byte[] bytes,boolean bulk,int from,int end,ExecutorService pool){
    var records=arr();
    var p=src.plan();
    if(bulk){
      try(var file=new LotBulkFile(src,bytes,from,true,i->true,pool,2)){
        for(int i=from;i<end;i++){
          var row=file.next();
          var record=records.addObject();
          record.set("trace",row.trace());
          var sent=record.putArray("sent");
          var items=record.putArray("items");
          for(var e:row.elements()){
            items.add(e.item());
            sent.add(parse(e.json()).at("/payload/lotOccurrence"));
          }
        }
      }
    }else new ManagedTabularAdapter.Reading(p,src.asset(),from).run(()->{
      var adapter=ManagedTabularAdapter.csvV2((ref,size,digest)->bytes);
      try(var cursor=adapter.open(p.execution,new AdapterSpi.Checkpoint(Map.of("ordinal",from)))){
        for(int i=from;i<end;i++){
          var raw=MappingInput.selected(p.fields.keySet(),cursor.next().orElseThrow().payload());
          var row=new LotCells(p,Map.of()).read(raw).put("ordinal",i);
          row.set("position",src.position());
          var record=records.addObject();
          record.set("trace",row);
          var sent=record.putArray("sent");
          var items=record.putArray("items");
          for(var part:row.path("contributions")){
            var message=LotHandoff.build(p,src.lot(),row,part,MappingExchange.metadata(src.lot(),row,part)).message();
            items.add(message.required("item"));
            sent.add(message.at("/payload/lotOccurrence"));
          }
        }
      }
      return null;
    });
    return records;
  }
}
