package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.junit.jupiter.api.Test;

class CodelistV2ScaleTest {
  private static String key(int index){return Integer.toString(100000+index);}
  static ObjectNode synthetic(int size)throws Exception{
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
        c.putArray("labels").addObject().put("kind","PREF").putNull("language").put("value","Synthetic "+key(i));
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
  @Test void sharedIndexAndNewOccurrences()throws Exception{
    var fixture=synthetic(35700);
    var manifest=fixture.get("manifest");
    var pages=fixture.get("pages");
    assertEquals(140,pages.size());
    var cache=new CodelistV2Cache();
    long baseline=heap(),start=System.nanoTime();
    long limit=64L*1024*1024;
    String hash=str(manifest,"indexHash");
    var index=cache.get("tenant","source",hash,limit,()->new CodelistV2Index(manifest,(i,d)->pages.get(i),limit));
    long built=System.nanoTime(),retained=heap()-baseline;
    var first=new CodelistV2(fixture.get("published"),fixture.get("receipt"),fixture.get("evidence"),index,false);
    fixture.withObject("/published/rule").put("ruleVersion",2);
    seal(fixture);
    var reused=cache.get("tenant","source",hash,limit,()->fail("duplicate index"));
    assertSame(index,reused);
    var second=new CodelistV2(fixture.get("published"),fixture.get("receipt"),fixture.get("evidence"),reused,false);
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
    assertTrue(cache.bytes()<=limit);
    System.out.printf("V2 entries=35700 pages=140 rows=100000 rules=2 matched=%d cacheBytes=%d heapDeltaBytes=%d buildMs=%d resolveMs=%d%n",
        matched,cache.bytes(),retained,(built-start)/1000000,elapsed/1000000);
    java.lang.ref.Reference.reachabilityFence(fixture);
    java.lang.ref.Reference.reachabilityFence(cache);
  }
}
