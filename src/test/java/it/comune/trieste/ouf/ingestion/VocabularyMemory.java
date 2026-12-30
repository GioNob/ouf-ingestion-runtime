package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.util.*;
import java.util.function.Function;
import org.springframework.jdbc.core.*;

/** Synthetic vocabularies as rich as the published ones, and the program that compiles them for many sources. */
final class VocabularyMemory {
  private static final String[] FIRST={"San","Castel","Monte","Villa","Borgo","Rocca","Torre","Pieve"};
  private static final String[] SECOND={"Giovanni","Franco","Rosso","Vecchio","Marina","Superiore","Lupo","Bianco","Secco","Fiorito"};
  private static final String[] THIRD={"al Fiume","in Colle","sul Mare","di Sopra","della Valle","Ligure","Veneto"};
  private static final String BASE="https://example.invalid/";
  private VocabularyMemory(){}

  static String code(int i){return Integer.toString(100000+i);}
  static String name(int i,String salt){
    return FIRST[i%8]+" "+SECOND[i/8%10]+" "+THIRD[i/80%7]+" "+Integer.toString(i/560,36)+salt;
  }
  /** Two notations, two identifiers, three labels, one period, two parents and one identity for each concept. */
  static ObjectNode rich(int size,String salt)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(size,salt);
    var manifest=f.withObject("/manifest");
    var projection=obj();
    for(String k:List.of("schemeIri","edition","revisionId"))projection.set(k,manifest.get(k));
    var all=projection.putArray("concepts");
    int i=0;
    for(var page:f.withArray("pages")){
      for(var concept:page.get("concepts")){
        var c=(ObjectNode)concept;
        String code=code(i),name=name(i,salt);
        c.put("iri",BASE+"controlled-vocabulary/territorial/cities/"+code+"-(1871-01-15)");
        c.withArray("types").add(BASE+"onto/CLV/City").add(BASE+"core#Concept");
        c.withArray("levels").add("3");
        c.withArray("notations").add("0"+code.substring(1));
        for(var id:Map.of("Codice catastale","H"+code.substring(2),"Codice ISTAT","0"+code.substring(1)).entrySet())
          c.withArray("identifiers").addObject().put("value",id.getValue()).putObject("identifierType")
              .put("predicate",BASE+"onto/CLV/hasIdentifierType").put("value",id.getKey()).put("language","it");
        var labels=c.putArray("labels");
        labels.addObject().put("kind","PREF").put("language","it").put("value",name);
        labels.addObject().put("kind","PREF").put("language","en").put("value",name);
        labels.addObject().put("kind","ALT").put("language","it").put("value",name.toUpperCase(Locale.ROOT));
        c.withArray("intervals").removeAll().addObject().put("from",(1861+i%100)+"-01-01")
            .put("until",i%4==3?(1990+i%30)+"-01-01":null);
        c.withArray("identities").addObject().put("predicate",BASE+"owl#sameAs").put("source",BASE+"anpr")
            .put("iri",BASE+"anpr/"+code);
        c.putArray("parents").add(BASE+"provinces/"+i%107).add(BASE+"regions/"+i%20);
        all.add(c);
        i++;
      }
      manifest.withObject("/pages/"+page.get("number")).put("pageHash",h(page));
    }
    var rule=f.withObject("/published/rule");
    manifest.put("snapshotHash",h(projection));
    manifest.put("indexHash",h(without(manifest,"indexHash")));
    rule.set("snapshotHash",manifest.get("snapshotHash"));
    for(var pinned:List.of(rule,f.withObject("/receipt")))pinned.set("indexHash",manifest.get("indexHash"));
    return f;
  }
  /** The second route of the only field: the name, compared by the frozen engine. */
  static ObjectNode named(ObjectNode f)throws Exception{
    CodelistV3Test.upgrade(f);
    var rule=f.withObject("/published/rule");
    var route=rule.withArray("routes").addObject().put("field",str(rule,"field")).put("criterion","LABEL").put("comparison","G14");
    route.putObject("normalization").put("algorithm","G14").put("version",1).put("unicodeVersion","15.0.0");
    route.putArray("placeholders");
    var policy=route.putObject("labelPolicy");
    policy.putArray("languages").add("it");
    policy.putArray("kinds").add("PREF").add("ALT");
    CodelistV2ScaleTest.seal(f);
    return f;
  }
  /** The proofs of one source. The index stays the same object. */
  static ObjectNode source(ObjectNode f,String source){
    var mine=obj();
    for(String k:List.of("published","receipt","evidence"))mine.set(k,f.get(k).deepCopy());
    for(String k:List.of("manifest","pages"))mine.set(k,f.get(k));
    mine.withObject("/evidence/context").put("sourceId",source);
    mine.withObject("/receipt").put("sourceId",source);
    CodelistV2ScaleTest.seal(mine);
    return mine;
  }

  /** codelist_artifact as the database answers: one content for each digest, one right for each source. */
  static final class Artifacts extends JdbcTemplate {
    final Map<String,byte[]> contents=new HashMap<>();
    final Set<String> owned=Collections.synchronizedSet(new HashSet<>());
    final List<String> read=Collections.synchronizedList(new ArrayList<>());
    static String right(Object source,Object digest){return source+" "+digest;}
    void add(JsonNode f){
      String source=str(f.get("receipt"),"sourceId");
      var all=new ArrayList<JsonNode>(List.of(f.get("receipt"),f.get("evidence"),without(f.get("manifest"),"indexHash")));
      f.get("pages").forEach(all::add);
      for(var value:all){
        String digest=h(value);
        contents.computeIfAbsent(digest,k->canonical(value));
        owned.add(right(source,digest));
      }
    }
    @Override @SuppressWarnings("unchecked")
    public <T> List<T> query(String sql,RowMapper<T> mapper,Object... args){
      if(!sql.startsWith("select content from ouf_ingestion.codelist_artifact"))throw new AssertionError(sql);
      read.add(right(args[1],args[2]));
      return owned.contains(right(args[1],args[2]))?List.of((T)contents.get(args[2])):List.of();
    }
    @Override @SuppressWarnings("unchecked")
    public <T> T queryForObject(String sql,Class<T> type,Object... args){
      if(!sql.contains("count(distinct digest) from ouf_ingestion.codelist_artifact"))throw new AssertionError(sql);
      return (T)Integer.valueOf((int)Arrays.stream(((String)args[2]).split(",")).filter(d->owned.contains(right(args[1],d))).count());
    }
  }

  /** A vocabulary that stays in memory, for the tests that need no budget. */
  static CodelistV2.Vocabulary held(CodelistV2Index index){
    var searches=new HashMap<String,CodelistV3.Search>();
    return new CodelistV2.Vocabulary(){
      public <R> R index(Function<CodelistV2Index,R> call){return call.apply(index);}
      public <R> R search(String key,JsonNode request,Function<CodelistV3.Search,R> call){
        return call.apply(searches.computeIfAbsent(key,k->new CodelistV3.Search(request,index,bytes->{})));
      }
    };
  }
  static CodelistV2Index index(JsonNode f){
    return new CodelistV2Index(f.get("manifest"),(i,d)->f.get("pages").get(i),bytes->{});
  }

  static long heap(){
    // Soft references and finished contexts of other tests leave over several collections.
    long used=Long.MAX_VALUE;
    for(int stable=0,i=0;stable<3 && i<40;i++){
      System.gc();
      java.util.concurrent.locks.LockSupport.parkNanos(20_000_000);
      long now=ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
      stable=used-now<(16<<10)?stable+1:0;
      used=Math.min(used,now);
    }
    return used;
  }
  static CodelistIndexCache cache(JdbcTemplate db){
    var cache=new CodelistIndexCache(db,true);
    cache.v2=cache.v3=true;
    return cache;
  }
  static CodelistV2 compile(CodelistIndexCache cache,JsonNode f){
    var receipt=f.get("receipt");
    return cache.compileV2(str(receipt,"tenant"),str(receipt,"sourceId"),f.get("published"),
        CodelistV2RuntimeTest.pin(f.at("/published/rule")),null,null);
  }
  static JsonNode cell(JsonNode f,String original){
    var input=arr();
    input.addObject().set("field",f.at("/published/rule/field"));
    ((ObjectNode)input.get(0)).put("original",original);
    return input;
  }

  /** Every source has its own proofs of the same vocabulary. */
  static List<ObjectNode> approve(Artifacts db,ObjectNode f,int sources){
    var mine=new ArrayList<ObjectNode>();
    for(int i=0;i<sources;i++){
      var one=source(f,"source-"+i);
      db.add(one);
      one.remove(List.of("manifest","pages"));
      mine.add(one);
    }
    return mine;
  }

  /** Arguments: concepts, sources. Every source approves the same vocabulary and then reads some cells. */
  public static void main(String[] args)throws Exception{
    int concepts=Integer.parseInt(args[0]),sources=Integer.parseInt(args[1]);
    var db=new Artifacts();
    var mine=approve(db,named(rich(concepts,"x")),sources);
    long base=heap();
    System.out.printf("START concepts=%d max=%d base=%d%n",concepts,Runtime.getRuntime().maxMemory(),base);
    var cache=cache(db);
    long start=System.nanoTime();
    for(int i=0;i<sources;i++){
      long begin=System.nanoTime();
      var resolver=compile(cache,mine.get(i));
      for(int n=0;n<200;n++)
        if(!resolver.resolve(cell(mine.get(i),name(n*7%concepts,"x"))).has("reason"))throw new AssertionError();
      if(i<12 || i==sources-1)System.out.printf("SOURCE %d ms=%d heldBytes=%d%n",i+1,(System.nanoTime()-begin)/1000000,heap()-base);
    }
    System.out.printf("DONE sources=%d ms=%d%n",sources,(System.nanoTime()-start)/1000000);
    Reference.reachabilityFence(cache);
  }
}
