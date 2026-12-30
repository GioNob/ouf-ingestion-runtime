package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.LocalDate;
import java.util.*;
import ouf.codelist.bounds.CellIndex;
import ouf.codelist.v3.*;
import ouf.codelist.v3.Projection.*;

final class CodelistV3 {
  static final String PROFILE="ouf.codelist.v3",VALUE="ouf.codelist.value.v3";
  private static byte[] resource(String name){
    try(var in=CodelistV3.class.getResourceAsStream("/contracts/ouf.codelist.v3/"+name)){
      if(in!=null)return in.readAllBytes();
    }catch(java.io.IOException unavailable){throw new LotRuntime.Transient(null);}
    throw new LotRuntime.Transient(null);
  }
  static final JsonNode SCHEMA=parse(resource(PROFILE+".schema.json"));
  private static byte[] lists;
  private static G14.Tables tables;
  static synchronized void verify(JsonNode rule){
    if(tables!=null)return; // The schema pins both constants on every publication.
    var engine=parse(resource("manifest.json")).required("engine");
    require(engine.size()==4 && h(engine).equals(SCHEMA.at("/$defs/rule/properties/engineHash/enum/0").textValue()));
    for(String name:List.of("G14.java","Neighbors.java","Projection.java","RowIndex.java"))
      require(digest(resource("engine/"+name)).equals(str(engine,name)));
    lists=resource("g14.txt");
    require(digest(lists).equals(str(rule,"listsHash")));
    tables=G14.tables(lists);
  }
  private static LocalDate day(String date){return date==null?null:LocalDate.parse(date);}
  private static RowIndex.Period period(CodelistV2Index.Period p){
    return new RowIndex.Period(day(p.from()),day(p.until()));
  }
  /** What the engine reads of a concept. A concept with no interval at all is timeless. */
  record Entry(Item item,boolean timeless,List<Identity> identities){
    Item at(boolean intervalRequired){
      if(item.period()!=null || intervalRequired || !timeless)return item;
      return new Item(item.iri(),item.types(),item.branches(),item.levels(),item.notations(),item.identifiers(),
          item.labels(),item.parents(),new RowIndex.Period(null,null));
    }
  }
  static Entry entry(JsonNode c,String iri,List<String> types,List<String> branches,List<String> levels,
      CodelistV2Index.Period period,boolean timeless,CodelistV2Index.Pool pool){
    var labels=new ArrayList<Label>();
    for(var l:c.get("labels"))labels.add(new Label(pool.text(l.get("kind")),pool.text(l.get("language")),pool.text(l.get("value"))));
    var ids=new ArrayList<Identifier>();
    for(var id:c.get("identifiers")){
      var type=id.get("identifierType");
      ids.add(new Identifier(pool.one(new IdentifierType(pool.text(type.path("predicate")),pool.text(type.path("value")),
          pool.text(type.path("language")),pool.text(type.path("datatype"))),32),pool.text(id.get("value"))));
    }
    var links=new ArrayList<Identity>();
    for(var l:c.get("identities"))
      links.add(new Identity(pool.text(l.get("predicate")),pool.text(l.get("source")),pool.text(l.get("iri"))));
    var item=new Item(iri,types,branches,levels,pool.texts(c.get("notations")),List.copyOf(ids),List.copyOf(labels),
        pool.texts(c.path("parents")),period==null?null:pool.one(period(period),24+2*24));
    pool.bytes+=24+48+24L*(ids.size()+labels.size()+links.size())
        +HeapWeight.list(ids.size())+HeapWeight.list(labels.size())+HeapWeight.list(links.size());
    return new Entry(item,timeless,List.copyOf(links));
  }
  private static List<String> list(JsonNode values) {
    var result=new ArrayList<String>();
    for (var value:values) result.add(value.textValue());
    return result;
  }

  private static IdentifierType type(JsonNode t) {
    return new IdentifierType(t.path("predicate").textValue(),t.path("value").textValue(),
        t.path("language").textValue(),t.path("datatype").textValue());
  }

  /**
   * The search a rule needs: its routes, target, validity and columns, these by position. Two rules of the same Ente
   * that differ only in the names of their columns have the same request, and share one search.
   * The engine of a large vocabulary keeps one interval ready. clock keeps apart the rules that would alternate them:
   * it is the interval of a fixed date, or the proof of the only source when the date is in a column.
   */
  private static ObjectNode request(JsonNode rule,CodelistV2Index.Period validity,Set<String> optional,List<String> columns,
      String clock){
    var out=obj().put("clock",clock).put("from",validity.from()).put("until",validity.until())
        .put("requireInterval",rule.at("/validity/requireInterval").asBoolean())
        .put("primary",columns.indexOf(str(rule,"field")));
    var target=rule.get("target");
    for(String k:List.of("rangeIri","branchIri","level"))out.set(k,target.get(k));
    var free=out.putArray("optional");
    for(int i=0;i<columns.size();i++)if(optional.contains(columns.get(i)))free.add(i);
    var routes=out.putArray("routes");
    for(var r:rule.get("routes")){
      var route=routes.addObject().put("column",columns.indexOf(str(r,"field")));
      for(String k:List.of("criterion","placeholders","identifierType","labelPolicy"))if(r.has(k))route.set(k,r.get(k));
    }
    return out;
  }

  /** One request against one vocabulary, with the decisions already taken. Nothing here names a source. */
  static final class Search {
    // Decisions kept for the repeated cells, by number and by bytes.
    private static final int OUTCOMES=8192;
    private static final long OUTCOME_BYTES=4L<<20;
    private record Cells(List<String> values,LocalDate day){}
    private record Decision(RowIndex.Outcome outcome,long bytes){}
    final CellIndex index;
    /** The artifacts of the vocabulary. */
    final Set<String> digests;
    private final LinkedHashMap<Cells,Decision> cache=new LinkedHashMap<>(128,.75f,true);
    private long cached;

    Search(JsonNode request,CodelistV2Index vocabulary,CodelistMemory.Charge charge){
      digests=vocabulary.digests;
      var filters=new ArrayList<Filter>();
      for(var r:request.get("routes")){
        var route=new RowIndex.Route(r.get("column").asText(),RowIndex.Criterion.valueOf(r.get("criterion").asText()),
            list(r.get("placeholders")));
        filters.add(new Filter(route,type(r.path("identifierType")),list(r.at("/labelPolicy/languages")),list(r.at("/labelPolicy/kinds"))));
      }
      var routes=filters.stream().map(Filter::route).toList();
      var target=new Target(request.get("rangeIri").asText(),request.get("branchIri").textValue(),request.get("level").textValue());
      boolean required=request.get("requireInterval").asBoolean();
      var concepts=Projection.project(target,filters,vocabulary.entries.values().stream().map(e->e.at(required)).toList());
      // The engine fills what it needs later, cell by cell: charge the most it can reach.
      charge.upTo(weight(routes,concepts));
      var optional=new HashSet<String>();
      for(var column:request.get("optional"))optional.add(column.asText());
      index=new CellIndex(tables,lists,request.get("primary").asText(),routes,Set.copyOf(optional),
          new RowIndex.Period(day(request.get("from").textValue()),day(request.get("until").textValue())),concepts);
    }
    synchronized RowIndex.Outcome lookup(List<String> values,LocalDate day){
      var cells=new Cells(values,day);
      var known=cache.get(cells);
      if(known!=null)return known.outcome;
      var originals=new HashMap<String,String>();
      for(int i=0;i<values.size();i++)originals.put(Integer.toString(i),values.get(i));
      var outcome=index.resolve(originals,day);
      long bytes=280+HeapWeight.list(values.size())+HeapWeight.list(5)+48L*outcome.routesUsed().size();
      for(var value:values)bytes+=HeapWeight.text(value);
      cache.put(cells,new Decision(outcome,bytes));
      cached+=bytes;
      while(cache.size()>OUTCOMES || cached>OUTCOME_BYTES)cached-=cache.pollFirstEntry().getValue().bytes;
      return outcome;
    }

    // The intervals that CellIndex keeps ready.
    private static int intervals(List<RowIndex.Concept> concepts){
      var cuts=new HashSet<LocalDate>();
      for(var c:concepts)if(c.period()!=null){
        cuts.add(c.period().from());
        cuts.add(c.period().until());
      }
      return Math.min(cuts.size()+1,Math.clamp(12000/Math.max(1,concepts.size()),1,16));
    }
    private static final java.util.regex.Pattern SPLIT=java.util.regex.Pattern.compile("[^\\p{L}\\p{N}\\p{M}]+");
    // One posting list for each character and for each pair of adjacent ones.
    private static void grams(String text,Set<Long> grams){
      long previous=-1;
      for(int i=0;i<text.length();i++){
        long c=text.charAt(i);
        grams.add(c);
        if(previous>=0)grams.add(previous+1<<21|c);
        previous=c;
      }
    }
    /**
     * The most that the projection, CellBounds and the ready RowIndexes with their G14 can take.
     * The numbers are the sizes of their objects. CodelistMemoryTest compares them with the heap really taken.
     */
    static long weight(List<RowIndex.Route> routes,List<RowIndex.Concept> concepts){
      long fixed=OUTCOME_BYTES+(1<<18),engine=1<<16;
      for(var c:concepts){
        fixed+=168;
        for(var values:c.keys().values())fixed+=48+HeapWeight.list(values.size());
      }
      for(int i=0;i<routes.size();i++){
        boolean labels=routes.get(i).criterion()==RowIndex.Criterion.LABEL;
        var known=new HashSet<String>();
        var words=new HashSet<String>();
        var grams=new HashSet<Long>();
        var wordGrams=new HashSet<Long>();
        for(var c:concepts){
          var mine=new HashSet<String>();
          for(String value:c.keys().getOrDefault(i,List.of())){
            if(!labels){
              fixed+=124;
              if(mine.add(value))engine+=150;
              continue;
            }
            String key=value.toLowerCase(Locale.ROOT);
            var parts=SPLIT.split(key);
            long length=key.length();
            fixed+=240+5*length+180L*parts.length;
            if(!mine.add(key))continue;
            engine+=230+32L*c.parents().size();
            if(!known.add(key))continue;
            engine+=750+18*length+64L*parts.length;
            grams(key,grams);
            for(String word:parts)if(words.add(word)){
              engine+=270+16L*word.length();
              grams(word,wordGrams);
            }
          }
        }
        engine+=80L*(grams.size()+wordGrams.size());
      }
      return fixed+engine*intervals(concepts);
    }
  }

  private final CodelistV2.Vocabulary vocabulary;
  private final JsonNode policy;
  private final List<String> columns=new ArrayList<>(),fields=new ArrayList<>();
  final ObjectNode request;
  private final String key;

  CodelistV3(JsonNode rule,CodelistV2.Vocabulary vocabulary,CodelistV2Index.Period validity,Set<String> optional,
      String clock){
    this.vocabulary=vocabulary;
    policy=rule.get("identityPolicy");
    for(var r:rule.get("routes")){
      String field=str(r,"field");
      fields.add(field);
      if(!columns.contains(field))columns.add(field);
    }
    request=request(rule,validity,optional,columns,clock);
    key=h(request);
  }
  <R> R search(java.util.function.Function<Search,R> call){return vocabulary.search(key,request,call);}

  private void stable(ObjectNode out,String iri) {
    if (policy==null) return;
    vocabulary.index(index->Projection.stable(index.entries.get(iri).identities(),policy.get("predicate").asText(),
        policy.get("source").asText(),policy.get("authority").asText()))
        .ifPresent(id->out.put("stableIri",id.iri()).put("stablePredicate",id.predicate()).put("stableSource",id.source()));
  }

  ObjectNode resolve(ObjectNode out,Map<String,String> values,String raw){
    var day=CodelistV2.date(raw)?day(raw):null;
    if (day==null) return out.putNull("referenceDate").put("class","NEGATIVE")
        .put("reason",raw==null || raw.isEmpty()?"REFERENCE_DATE_MISSING":"REFERENCE_DATE_INVALID");
    out.put("referenceDate",raw);
    var cells=new ArrayList<String>();
    for(String column:columns)cells.add(values.get(column));
    var resolution=search(s->s.lookup(cells,day));
    var result=resolution.result();
    out.put("class",result.kind().name()).put("reason",result.reason().name());
    var used=out.putArray("routesUsed");
    for(var proof:resolution.routesUsed())
      used.addObject().put("field",fields.get(proof.route())).put("route",proof.route()).put("criterion",proof.criterion().name());
    if (result.kind()==G14.Kind.DOUBT) out.set("alternatives",JSON.valueToTree(result.alternatives()));
    if (result.iri()!=null) stable(out.put("iri",result.iri()),result.iri());
    return out;
  }

  // Bind the transport projection locally. The frozen lot schema stays unchanged.
  static void validateOutcome(ObjectNode out){
    var base=LotQuality.baseOutcome(out).deepCopy();
    for(var measure:base.required("measures")){
      var summary=((ObjectNode)measure).remove("summary");
      if(summary==null)continue;
      require(summary.size()==7 && "ouf.codelist.summary.v3".equals(str(summary,"contract"))
          && Set.of("VERIFIED","VERIFIED_PARTIAL").contains(str(summary,"status")));
      for(String k:List.of("route","meaning","explanation"))str(summary,k);
      for(String k:List.of("rows","distinct"))CodelistV2.schema("counts",summary.required(k),true);
    }
    for(var warning:base.required("anomalies"))
      if("DOUBT".equals(str(warning,"code")))((ObjectNode)warning).put("code","UNRESOLVED_CODE");
    CONTRACTS.validate(CodelistResolver.BASE+"lot-outcome.v1.codelist-v1.schema.json",base);
  }

  static final class Counts {
    long positive,negative,doubt,missing;
    void add(JsonNode result,long n){
      if("FIELD_MISSING".equals(str(result,"reason")))missing=Math.addExact(missing,n);
      else switch(str(result,"class")){
        case "POSITIVE" -> positive=Math.addExact(positive,n);
        case "NEGATIVE" -> negative=Math.addExact(negative,n);
        case "DOUBT" -> doubt=Math.addExact(doubt,n);
        default -> throw invalid();
      }
    }
    ObjectNode json(){
      return obj().put("positive",positive).put("negative",negative).put("doubt",doubt).put("missing",missing)
          .put("total",Math.addExact(Math.addExact(positive,negative),Math.addExact(doubt,missing)));
    }
  }
}
