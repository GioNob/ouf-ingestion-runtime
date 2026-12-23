package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistV2.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.security.*;
import java.util.*;
import java.util.function.BiFunction;

/** One private, immutable search space for all rules pinned to this index. */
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
  final boolean third;
  private final JsonNode manifest;
  private long bytes;
  private int empty,invalidIntervals,multiple;
  long bytes(){return bytes;}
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
    check(page!=null && page.isObject(),"CODELIST_INCOMPLETE");
    schema("page",page,third(manifest));
    var ref=manifest.get("pages").get(number);
    integrity(h(page).equals(str(ref,"pageHash")),"CODELIST_PAGE_HASH");
    check(page.get("number").longValue()==number && page.get("concepts").size()==ref.get("conceptCount").intValue(),
        "CODELIST_INCOMPLETE");
    same(manifest,page,"indexRef","revisionId","generation");
  }
  void bind(JsonNode rule){
    require(third==rule.has("engineHash"));
    same(manifest,rule,"indexHash","snapshotHash","publicationSetId","generation","indexRef","revisionId","edition");
    same(manifest,rule.required("target"),"schemeIri");
  }

  CodelistV2Index(JsonNode doc,BiFunction<Integer,String,JsonNode> fetch,long limit){
    checkManifest(doc);
    third=CodelistV2.third(doc);
    manifest=doc.deepCopy();
    bytes=canonical(manifest).length;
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
      checkPage(manifest,number++,page);
      bytes+=canonical(page).length;
      if(bytes>limit)throw new LotRuntime.Transient(null);
      for(var c:page.get("concepts")){
        String iri=str(c,"iri");
        if(previous!=null){
          check(previous.compareTo(iri)<0,"CODELIST_ORDER");
          digest.update((byte)',');
        }
        digest.update(canonical(c));
        previous=iri;
        add(c,iri);
      }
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
    if(bytes>limit)throw new LotRuntime.Transient(null);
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
  private static List<String> strings(JsonNode items){return items.valueStream().map(JsonNode::textValue).toList();}
  private void add(JsonNode c,String iri){
    if(third){
      entries.put(iri,new CodelistV3.Entry(iri,c.deepCopy(),period(c.get("intervals"))));
      return;
    }
    var identities=c.get("identities").valueStream().map(i->new Identity(str(i,"predicate"),str(i,"source"),str(i,"iri"))).toList();
    var value=new Concept(iri,strings(c.get("types")),strings(c.get("branches")),strings(c.get("levels")),
        period(c.get("intervals")),c.get("intervals").isEmpty(),identities);
    var hit=new Hit(value,null,null);
    for(var n:c.get("notations"))put(new Key("NOTATION",n.textValue(),null),hit);
    for(var i:c.get("identifiers"))put(new Key("IDENTIFIER",i.get("value").textValue(),i.get("identifierType").deepCopy()),hit);
    for(var l:c.get("labels"))put(new Key("LABEL",normalize(l.get("value").textValue()),null),
        new Hit(value,l.get("language").textValue(),str(l,"kind")));
  }
  private void put(Key key,Hit hit){keys.computeIfAbsent(key,k->new ArrayList<>()).add(hit);}
}
