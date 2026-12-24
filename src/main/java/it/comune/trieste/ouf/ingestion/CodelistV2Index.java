package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistV2.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.security.*;
import java.util.*;
import java.util.function.BiFunction;

/**
 * One immutable search space for all the rules of an Ente pinned to this index, whatever their source.
 * It keeps what the rules read, not the pages: equal parts of the concepts are one object.
 */
final class CodelistV2Index {
  record Period(String from,String until){
    boolean covers(String date){
      return (from==null || from.compareTo(date)<=0) && (until==null || date.compareTo(until)<0);
    }
  }
  record Concept(String iri,List<String> types,List<String> branches,List<String> levels,
                 Period period,boolean timeless,List<Identity> identities){
    boolean accepts(JsonNode target){
      return types.contains(target.get("rangeIri").textValue())
          && (target.get("branchIri").isNull() || branches.contains(target.get("branchIri").textValue()))
          && (target.get("level").isNull() || levels.contains(target.get("level").textValue()));
    }
  }
  record Identity(String predicate,String source,String iri){}
  record Key(String criterion,String lexical,JsonNode identifierType){}
  record Hit(Concept concept,String language,String kind){}
  private final Map<Key,List<Hit>> keys=new HashMap<>();
  final Map<String,CodelistV3.Entry> entries=new LinkedHashMap<>();
  // Where a period begins or ends. Between two of them the search gives the same concepts.
  private final TreeSet<String> cuts=new TreeSet<>();
  String interval(String date){return cuts.floor(date);}
  final boolean third;
  private final JsonNode manifest;
  private int empty,invalidIntervals,multiple;
  /** The artifacts of codelist_artifact this index was read from. */
  final Set<String> digests=new HashSet<>();
  List<Hit> lookup(Key key){return keys.getOrDefault(key,List.of());}

  static final class Integrity extends IllegalArgumentException {
    Integrity(String code){super(code);}
  }
  static void integrity(boolean valid,String code){if(!valid)throw new Integrity(code);}

  static void checkManifest(JsonNode manifest){
    schema("manifest",manifest);
    integrity(h(without(manifest,"indexHash")).equals(str(manifest,"indexHash")),"CODELIST_INDEX_HASH");
    long remaining=manifest.get("conceptCount").longValue();
    int number=0;
    for(var ref:manifest.get("pages")){
      int count=ref.get("conceptCount").intValue();
      check(ref.get("number").longValue()==number++ && count==Math.min(256,remaining),"CODELIST_INCOMPLETE");
      remaining-=count;
    }
    check(remaining==0,"CODELIST_INCOMPLETE");
  }

  static void checkPage(JsonNode manifest,int number,JsonNode page){
    shape(manifest,page);
    integrity(h(page).equals(str(manifest.get("pages").get(number),"pageHash")),"CODELIST_PAGE_HASH");
    place(manifest,number,page);
  }
  private static void shape(JsonNode manifest,JsonNode page){
    check(page!=null && page.isObject(),"CODELIST_INCOMPLETE");
    schema("page",page,third(manifest));
  }
  private static void place(JsonNode manifest,int number,JsonNode page){
    check(page.get("number").longValue()==number
        && page.get("concepts").size()==manifest.get("pages").get(number).get("conceptCount").intValue(),"CODELIST_INCOMPLETE");
    same(manifest,page,"indexRef","revisionId","generation");
  }
  boolean bind(JsonNode rule){
    require(third==rule.has("engineHash"));
    same(manifest,rule,"indexHash","snapshotHash","publicationSetId","generation","indexRef","revisionId","edition");
    same(manifest,rule.required("target"),"schemeIri");
    return third;
  }

  /** Equal values become one object. Counts the bytes of what is kept. */
  static final class Pool {
    private final Map<Object,Object> known=new HashMap<>();
    long bytes;
    @SuppressWarnings("unchecked")
    <T> T one(T value,long weight){
      var prior=known.putIfAbsent(value,value);
      if(prior!=null)return (T)prior;
      bytes+=weight;
      return value;
    }
    String text(JsonNode value){
      String s=value.textValue();
      return s==null?null:one(s,HeapWeight.text(s));
    }
    List<String> texts(JsonNode values){return list(values.valueStream().map(this::text).toList());}
    <T> List<T> list(List<T> values){return one(values,HeapWeight.list(values.size()));}
  }

  /** fetch answers with the content of that digest. The hash of the snapshot covers again every concept of every page. */
  CodelistV2Index(JsonNode doc,BiFunction<Integer,String,JsonNode> fetch,CodelistMemory.Charge charge){
    checkManifest(doc);
    third=CodelistV2.third(doc);
    manifest=doc.deepCopy();
    var pool=new Pool();
    digests.add(str(manifest,"indexHash"));
    for(var ref:manifest.get("pages"))digests.add(str(ref,"pageHash"));
    pool.bytes=HeapWeight.tree(manifest)+48L*digests.size();
    long expected=0,done=0,total=manifest.get("conceptCount").longValue();
    // Feed the canonical projection incrementally. Never retain the page trees or concatenate a second index.
    var projection=obj();
    for(String k:List.of("schemeIri","edition","revisionId"))projection.set(k,manifest.get(k));
    MessageDigest digest;
    try{digest=MessageDigest.getInstance("SHA-256");}
    catch(NoSuchAlgorithmException impossible){throw new IllegalStateException();}
    digest.update("{\"concepts\":[".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    String previous=null;
    int number=0;
    for(var ref:manifest.get("pages")){
      var page=fetch.apply(number,str(ref,"pageHash"));
      shape(manifest,page);
      place(manifest,number++,page);
      for(var c:page.get("concepts")){
        String iri=str(c,"iri");
        if(previous!=null){
          check(previous.compareTo(iri)<0,"CODELIST_ORDER");
          digest.update((byte)',');
        }
        digest.update(canonical(c));
        previous=iri;
        add(c,pool);
        done++;
      }
      if(pool.bytes>expected)charge.expect(expected=pool.bytes/done*total/20*21);
      charge.upTo(pool.bytes);
    }
    digest.update((byte)']');
    digest.update((byte)',');
    byte[] tail=canonical(projection);
    digest.update(tail,1,tail.length-1);
    check(("sha256:"+HexFormat.of().formatHex(digest.digest())).equals(str(manifest,"snapshotHash")),"CODELIST_SNAPSHOT_HASH");
    var anomalies=manifest.get("anomalies");
    check(anomalies.get("emptyIntervals").longValue()==empty && anomalies.get("invalidIntervals").longValue()==invalidIntervals
        && anomalies.get("multiplePositive").longValue()==multiple,"CODELIST_ANOMALIES");
    keys.replaceAll((key,hits)->List.copyOf(hits));
  }

  private Period period(JsonNode intervals){
    Period single=null;
    int positives=0;
    boolean invalid=false;
    for(var interval:intervals){
      String from=interval.get("from").textValue(),until=interval.get("until").textValue();
      if(from!=null && !date(from) || until!=null && !date(until)
          || from!=null && until!=null && until.compareTo(from)<0){
        invalidIntervals++;
        invalid=true;
      }else if(from!=null && from.equals(until))empty++;
      else{
        positives++;
        single=new Period(from,until);
      }
    }
    if(positives>1)multiple++;
    return invalid || positives!=1?null:single;
  }
  // Entries of the two maps, with their part of the table.
  private static final long KEY=24+32+12,ENTRY=40+12;
  private void add(JsonNode c,Pool pool){
    String iri=pool.text(c.get("iri"));
    var types=pool.texts(c.get("types"));
    var branches=pool.texts(c.get("branches"));
    var levels=pool.texts(c.get("levels"));
    var period=period(c.get("intervals"));
    boolean timeless=c.get("intervals").isEmpty();
    if(third){
      entries.put(iri,CodelistV3.entry(c,iri,types,branches,levels,period,timeless,pool));
      pool.bytes+=ENTRY;
      if(period!=null)for(String cut:Arrays.asList(period.from,period.until))if(cut!=null && cuts.add(cut))
        pool.bytes+=40+HeapWeight.text(cut);
      return;
    }
    var identities=pool.list(c.get("identities").valueStream().map(i->pool.one(new Identity(pool.text(i.get("predicate")),
        pool.text(i.get("source")),pool.text(i.get("iri"))),24)).toList());
    var span=period==null?null:pool.one(period,24+HeapWeight.text(period.from)+HeapWeight.text(period.until));
    var value=new Concept(iri,types,branches,levels,span,timeless,identities);
    var hit=new Hit(value,null,null);
    pool.bytes+=40+24;
    for(var n:c.get("notations"))put(new Key("NOTATION",pool.text(n),null),hit,pool);
    for(var i:c.get("identifiers")){
      var type=i.get("identifierType").<JsonNode>deepCopy();
      put(new Key("IDENTIFIER",pool.text(i.get("value")),pool.one(type,HeapWeight.tree(type))),hit,pool);
    }
    for(var l:c.get("labels")){
      String text=normalize(l.get("value").textValue());
      put(new Key("LABEL",pool.one(text,HeapWeight.text(text)),null),
          new Hit(value,pool.text(l.get("language")),pool.text(l.get("kind"))),pool);
      pool.bytes+=24;
    }
  }
  private void put(Key key,Hit hit,Pool pool){
    var hits=keys.computeIfAbsent(key,k->{
      pool.bytes+=KEY+HeapWeight.list(1);
      return new ArrayList<>(1);
    });
    hits.add(hit);
    pool.bytes+=8;
  }
}
