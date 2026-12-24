package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.junit.jupiter.api.Test;

class CodelistV2ScaleTest {
  private static String key(int index){return Integer.toString(100000+index);}
  static ObjectNode synthetic(int size)throws Exception{return synthetic(size,"Synthetic");}
  /** Another name gives another published index, with no page in common. */
  static ObjectNode synthetic(int size,String label)throws Exception{
    var fixture=CodelistV2Test.read("vectors/01-lexical.json");
    var base=CodelistV2Test.read("index.json");
    var manifest=base.withObject("/manifest");
    var prototype=without(base.at("/pages/0"),"concepts");
    var pages=fixture.putArray("pages");
    var references=manifest.putArray("pages");
    var projection=obj();
    for(String k:List.of("schemeIri","edition","revisionId"))projection.set(k,manifest.get(k));
    var all=projection.putArray("concepts");
    var rule=fixture.withObject("/published/rule");
    var target=rule.get("target");
    for(int start=0;start<size;start+=256){
      int n=pages.size();
      var page=prototype.deepCopy().put("number",n);
      pages.add(page);
      var concepts=page.putArray("concepts");
      for(int i=start;i<Math.min(size,start+256);i++){
        var c=concepts.addObject().put("iri","urn:synthetic:"+key(i));
        all.add(c);
        c.putArray("types").add(target.get("rangeIri"));
        c.putArray("branches");
        c.putArray("levels");
        if(target.hasNonNull("branchIri"))c.withArray("branches").add(target.get("branchIri"));
        if(target.hasNonNull("level"))c.withArray("levels").add(target.get("level"));
        c.putArray("notations").add(key(i));
        c.putArray("labels").addObject().put("kind","PREF").putNull("language").put("value",label+" "+key(i));
        c.putArray("identifiers");
        c.putArray("identities");
        c.putArray("intervals").addObject().putNull("from").putNull("until");
      }
      references.addObject().put("number",n).put("conceptCount",concepts.size()).put("pageHash",h(page));
    }
    manifest.put("conceptCount",size).put("snapshotHash",h(projection));
    manifest.putObject("anomalies").put("emptyIntervals",0).put("invalidIntervals",0).put("multiplePositive",0);
    manifest.put("indexHash",h(without(manifest,"indexHash")));
    fixture.set("manifest",manifest);
    rule.set("indexHash",manifest.get("indexHash"));
    rule.set("snapshotHash",manifest.get("snapshotHash"));
    var receipt=fixture.withObject("/receipt");
    receipt.set("indexHash",manifest.get("indexHash"));
    receipt.put("status","VERIFIED");
    for(String k:List.of("rows","distinct")){
      var counts=receipt.withObject("/"+k);
      counts.fieldNames().forEachRemaining(name->counts.put(name,0));
      counts.put("matched",1).put("total",1);
    }
    fixture.withObject("/evidence").putArray("observations").addObject().put("frequency",1)
        .putArray("input").addObject().put("field",str(rule,"field")).put("original",key(0));
    seal(fixture);
    return fixture;
  }
  static void seal(ObjectNode fixture){
    var published=fixture.withObject("/published");
    var receipt=fixture.withObject("/receipt");
    published.put("ruleHash",h(published.get("rule")));
    receipt.put("ruleHash",str(published,"ruleHash")).put("evidenceHash",h(fixture.get("evidence")));
    published.withObject("/verification").put("receiptHash",h(receipt));
  }
  private static long heap(){
    System.gc();
    return java.lang.management.ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }
  static final class Artifacts extends org.springframework.jdbc.core.JdbcTemplate {
    final java.util.Map<String,byte[]> stored=new java.util.HashMap<>();
    int reads;
    Artifacts(JsonNode fixture){
      for(var value:List.of(fixture.get("receipt"),fixture.get("evidence"),without(fixture.get("manifest"),"indexHash")))
        stored.put(h(value),canonical(value));
      for(var page:fixture.get("pages"))stored.put(h(page),canonical(page));
    }
    @Override @SuppressWarnings("unchecked")
    public <T> List<T> query(String sql,org.springframework.jdbc.core.RowMapper<T> mapper,Object... args){
      assertTrue(sql.startsWith("select content from ouf_ingestion.codelist_artifact"));
      reads++;
      var value=stored.get(args[2]);
      return value==null?List.of():List.of((T)value);
    }
    @Override @SuppressWarnings("unchecked")
    public <T> T queryForObject(String sql,Class<T> type,Object... args){
      assertTrue(sql.contains("count(distinct digest) from ouf_ingestion.codelist_artifact"));
      return (T)Integer.valueOf((int)java.util.Arrays.stream(((String)args[2]).split(",")).filter(stored::containsKey).count());
    }
  }

  @Test void tenThousandDeliveriesReverifyNoObservationsOnCacheHit()throws Exception{
    var f=synthetic(5000);
    var published=f.withObject("/published");
    var pin=CodelistV2RuntimeTest.pin(published.get("rule"));
    var receipt=f.withObject("/receipt");
    var observations=f.withObject("/evidence").putArray("observations");
    for(int i=0;i<5000;i++)observations.addObject().put("frequency",2).putArray("input")
        .addObject().put("field",str(published.get("rule"),"field")).put("original",key(i));
    for(String name:List.of("rows","distinct")){
      int n=name.equals("rows")?10000:5000;
      receipt.withObject("/"+name).put("matched",n).put("total",n);
    }
    seal(f);
    var db=new Artifacts(f);
    var cache=new CodelistIndexCache(db,true);
    cache.v2=true;
    String tenant=str(receipt,"tenant"),source=str(receipt,"sourceId");
    java.util.function.Supplier<CodelistV2> compile=()->cache.compileV2(tenant,source,published,pin,null,null);
    long start=System.nanoTime();
    var first=compile.get();
    int cold=db.reads;
    assertEquals(3+f.get("pages").size(),cold);
    for(int i=0;i<10000;i++){
      var resolver=compile.get();
      assertSame(first,resolver);
      assertTrue(resolver.resolve(observations.get(i%5000).get("input")).has("iri"));
    }
    assertEquals(cold,db.reads);
    System.out.printf("V2 deliveries=10000 tuples=5000 coldReads=%d totalReads=%d elapsedMs=%d%n",
        cold,db.reads,(System.nanoTime()-start)/1000000);
    assertThrows(IllegalArgumentException.class,()->cache.compileV2(tenant,source,published,pin,obj(),obj()));
    assertThrows(IllegalArgumentException.class,()->cache.compileV2(tenant,source,published,pin.deepCopy().put("definitionSha256","0".repeat(64)),null,null));
    published.withObject("/verification").put("receiptHash",h(arr()));
    assertThrows(LotRuntime.Transient.class,compile::get);
    seal(f);
    published.withObject("/rule").put("ruleVersion",2);
    assertThrows(IllegalArgumentException.class,compile::get);
  }
  @Test void sharedIndexAndNewOccurrences()throws Exception{
    var fixture=synthetic(35700);
    var manifest=fixture.get("manifest");
    var pages=fixture.get("pages");
    assertEquals(140,pages.size());
    long baseline=heap(),start=System.nanoTime();
    long limit=64L*1024*1024;
    var weight=new long[1];
    var index=VocabularyMemory.held(new CodelistV2Index(manifest,(i,d)->pages.get(i),bytes->weight[0]=bytes));
    long built=System.nanoTime(),retained=heap()-baseline;
    var first=new CodelistV2(fixture.get("published"),fixture.get("receipt"),fixture.get("evidence"),index,false);
    fixture.withObject("/published/rule").put("ruleVersion",2);
    seal(fixture);
    var second=new CodelistV2(fixture.get("published"),fixture.get("receipt"),fixture.get("evidence"),index,false);
    var input=arr();
    var cell=input.addObject().put("field",fixture.at("/published/rule/field").textValue());
    long begin=System.nanoTime();
    int matched=0;
    for(int i=0;i<100000;i++){
      String lexical=key(i%35700);
      cell.put("original",lexical);
      for(var resolver:List.of(first,second)){
        var result=resolver.resolve(input);
        if(("urn:synthetic:"+lexical).equals(result.path("iri").textValue()))matched++;
      }
    }
    long elapsed=System.nanoTime()-begin;
    assertEquals(200000,matched);
    assertTrue(weight[0]<=limit);
    System.out.printf("V2 entries=35700 pages=140 rows=100000 rules=2 matched=%d weightBytes=%d heapDeltaBytes=%d buildMs=%d resolveMs=%d%n",
        matched,weight[0],retained,(built-start)/1000000,elapsed/1000000);
    java.lang.ref.Reference.reachabilityFence(fixture);
    java.lang.ref.Reference.reachabilityFence(index);
  }
}
