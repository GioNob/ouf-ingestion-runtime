package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.LocalDate;
import java.util.*;
import ouf.codelist.bounds.CellBounds;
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
  private static G14.Tables tables;
  static synchronized void verify(JsonNode rule){
    if(tables!=null)return; // The schema pins both constants on every publication.
    var engine=parse(resource("manifest.json")).required("engine");
    require(engine.size()==4 && h(engine).equals(str(rule,"engineHash")));
    for(String name:List.of("G14.java","Neighbors.java","Projection.java","RowIndex.java"))
      require(digest(resource("engine/"+name)).equals(str(engine,name)));
    byte[] lists=resource("g14.txt");
    require(digest(lists).equals(str(rule,"listsHash")));
    tables=G14.tables(lists);
  }
  private static LocalDate day(String date){return date==null?null:LocalDate.parse(date);}
  private static RowIndex.Period period(CodelistV2Index.Period p){
    return new RowIndex.Period(day(p.from()),day(p.until()));
  }
  record Entry(String iri,JsonNode concept,CodelistV2Index.Period period){}
  private static List<String> list(JsonNode values) {
    var result=new ArrayList<String>();
    for (var value:values) result.add(value.textValue());
    return result;
  }

  private static IdentifierType type(JsonNode t) {
    return new IdentifierType(t.path("predicate").textValue(),t.path("value").textValue(),
        t.path("language").textValue(),t.path("datatype").textValue());
  }

  private static Item item(Entry entry,boolean required) {
    var c=entry.concept();
    var labels=new ArrayList<Label>();
    for (var l:c.get("labels")) labels.add(new Label(l.get("kind").asText(),l.get("language").textValue(),l.get("value").asText()));
    var ids=new ArrayList<Identifier>();
    for (var id:c.get("identifiers")) ids.add(new Identifier(type(id.get("identifierType")),id.get("value").asText()));
    var time=entry.period()!=null?period(entry.period()):
        !required && c.get("intervals").isEmpty()?new RowIndex.Period(null,null):null;
    return new Item(entry.iri(),list(c.get("types")),list(c.get("branches")),list(c.get("levels")),
        list(c.get("notations")),ids,labels,list(c.path("parents")),time);
  }


  private final JsonNode rule;
  private final List<RowIndex.Concept> concepts;
  private final List<RowIndex.Route> routes;
  private final RowIndex.Period range;
  private final Set<String> optional;
  private final Map<String,Entry> entries;
  private RowIndex index;
  private CellBounds bounds;
  int builds;
  private final Map<Map<String,String>,RowIndex.Outcome> cache=new LinkedHashMap<>(128,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Map<String,String>,RowIndex.Outcome> eldest){return size()>8192;}
  };

  CodelistV3(JsonNode rule,Map<String,Entry> entries,CodelistV2Index.Period validity,Set<String> optional){
    this.rule=rule;
    this.entries=entries;
    this.optional=Set.copyOf(optional);
    range=period(validity);
    var filters=new ArrayList<Filter>();
    for (var r:rule.get("routes")) {
      String field=r.get("field").asText();
      var route=new RowIndex.Route(field,RowIndex.Criterion.valueOf(r.get("criterion").asText()),list(r.get("placeholders")));
      filters.add(new Filter(route,type(r.path("identifierType")),list(r.at("/labelPolicy/languages")),list(r.at("/labelPolicy/kinds"))));
    }
    routes=filters.stream().map(Filter::route).toList();
    var t=rule.get("target");
    var target=new Target(t.get("rangeIri").asText(),t.get("branchIri").textValue(),t.get("level").textValue());
    boolean required=rule.at("/validity/requireInterval").asBoolean();
    concepts=Projection.project(target,filters,entries.values().stream().map(e->item(e,required)).toList());
  }

  private void stable(ObjectNode out,String iri) {
    var policy=rule.get("identityPolicy");
    if (policy==null) return;
    var links=new ArrayList<Identity>();
    for (var l:entries.get(iri).concept().get("identities"))
      links.add(new Identity(l.get("predicate").asText(),l.get("source").asText(),l.get("iri").asText()));
    Projection.stable(links,policy.get("predicate").asText(),policy.get("source").asText(),policy.get("authority").asText())
        .ifPresent(id->out.put("stableIri",id.iri()).put("stablePredicate",id.predicate()).put("stableSource",id.source()));
  }

  // Cache only the decision. Each occurrence keeps its own ordered originals.
  private synchronized RowIndex.Outcome lookup(Map<String,String> values,LocalDate day){
    return cache.computeIfAbsent(values,key->{
      try{
        if(index==null || !index.covers(day)){
          builds++;
          index=new RowIndex(tables,str(rule,"field"),routes,optional,range,concepts,day);
        }
        return index.resolve(key,day);
      }catch(IllegalArgumentException stop){
        if(!CellBounds.limit(stop))throw stop;
        if(bounds==null)bounds=new CellBounds(tables,resource("g14.txt"),str(rule,"field"),routes,range,concepts);
        return bounds.resolve(key,day);
      }
    });
  }
  ObjectNode resolve(ObjectNode out,Map<String,String> values,String raw){
    var day=CodelistV2.date(raw)?day(raw):null;
    if (day==null) return out.putNull("referenceDate").put("class","NEGATIVE")
        .put("reason",raw==null || raw.isEmpty()?"REFERENCE_DATE_MISSING":"REFERENCE_DATE_INVALID");
    out.put("referenceDate",raw);
    var resolution=lookup(values,day);
    var result=resolution.result();
    out.put("class",result.kind().name()).put("reason",result.reason().name());
    out.set("routesUsed",JSON.valueToTree(resolution.routesUsed()));
    if (result.kind()==G14.Kind.DOUBT) out.set("alternatives",JSON.valueToTree(result.alternatives()));
    if (result.iri()!=null) stable(out.put("iri",result.iri()),result.iri());
    return out;
  }

  // Bind the transport projection locally. The frozen lot schema stays unchanged.
  static void validateOutcome(ObjectNode out){
    var base=out.deepCopy();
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
