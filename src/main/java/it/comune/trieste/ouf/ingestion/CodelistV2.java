package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistV2Index.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import ouf.codelist.bounds.CellBounds;
import java.net.URI;
import java.text.Normalizer;
import java.time.LocalDate;
import java.time.DateTimeException;
import java.util.*;
import java.util.function.Function;
import java.util.regex.Pattern;

/** Frozen rule. Identity authorization is supplied independently of the untrusted descriptor. */
final class CodelistV2 {
  static final String PROFILE="ouf.codelist.v2";
  static final String UNSUPPORTED="CODELIST_VERSION_UNSUPPORTED";
  static final JsonNode SCHEMA=load();
  private static final Pattern SPACE=Pattern.compile("\\p{IsWhite_Space}+");
  private static final List<String> ORDER=List.of("NOTATION","IDENTIFIER","LABEL");
  private static final List<String> FAILURES=List.of("OUT_OF_PERIOD","INVALID_INTERVAL","PLACEHOLDER","NOT_FOUND","FIELD_MISSING");

  private static JsonNode load(){
    try(var in=CodelistV2.class.getResourceAsStream("/contracts/ouf.codelist.v2/ouf.codelist.v2.schema.json")){
      return JSON.readTree(in);
    }catch(java.io.IOException bad){throw new IllegalStateException("ING_CODELIST_SCHEMA");}
  }
  static boolean third(JsonNode node){return node.path("contract").asText().endsWith(".v3");}
  static void schema(String name,JsonNode node){schema(name,node,third(node));}
  static void schema(String name,JsonNode node,boolean third){
    if("evidence".equals(name) && node.path("observations").size()>100000)
      throw new CodelistExchange.Refusal(422,"LIMIT");
    try{CONTRACTS.exchange(third?CodelistV3.SCHEMA:SCHEMA,name,node);}
    catch(FrozenContractValidator.ContractViolation bad){throw new IllegalArgumentException("SCHEMA");}
  }
  static String negotiate(JsonNode message,String stage,String pinned,boolean supportsV2){
    return negotiate(message,stage,pinned,supportsV2,false);
  }
  static String negotiate(JsonNode message,String stage,String pinned,boolean supportsV2,boolean supportsV3){
    boolean v3=CodelistV3.PROFILE.equals(pinned);
    try{schema("negotiation",message,v3);}
    catch(IllegalArgumentException bad){return UNSUPPORTED;}
    return stage.equals(str(message,"stage")) && arr().add(pinned).equals(message.get("extensions"))
        && (v3?supportsV3:supportsV2 || CodelistResolver.PROFILE.equals(pinned))?"ACCEPT":UNSUPPORTED;
  }
  static void check(boolean valid,String code){if(!valid)throw new IllegalArgumentException(code);}
  static void same(JsonNode a,JsonNode b,String... keys){
    for(String k:keys)check(a.required(k).equals(b.get(k)),"CODELIST_BINDING");
  }
  static boolean date(String s){
    if(s==null || s.length()!=10)return false;
    try{LocalDate.parse(s);return true;}
    catch(DateTimeException invalid){return false;}
  }
  static String normalize(String s){
    String folded=SPACE.matcher(Normalizer.normalize(s,Normalizer.Form.NFC)).replaceAll(" ");
    var out=new StringBuilder();
    int start=folded.startsWith(" ")?1:0,end=folded.length()-(folded.endsWith(" ")?1:0);
    for(int i=start;i<end;){
      int cp=folded.codePointAt(i);
      out.appendCodePoint(Character.toLowerCase(cp));
      i+=Character.charCount(cp);
    }
    return out.toString();
  }
  private record Route(int number,String criterion,JsonNode type,JsonNode labels,Set<String> placeholders){
    String lexical(String original){return "LABEL".equals(criterion)?normalize(original):original;}
    boolean accepts(Hit hit){
      return labels==null || has(labels.get("kinds"),JSON.valueToTree(hit.kind()))
          && has(labels.get("languages"),JSON.valueToTree(hit.language()));
    }
  }
  private final Map<String,List<Route>> fields=new LinkedHashMap<>();
  private final Set<String> optional=new HashSet<>();
  private final JsonNode target,identity;
  private final Period validity;
  private final boolean requireInterval;
  private final String dateField,fixed;
  private final ObjectNode template;
  /** The compiled vocabulary, lent for one call. Whoever is called must not keep it. */
  interface Vocabulary {
    <R> R index(Function<CodelistV2Index,R> call);
    <R> R search(String key,JsonNode request,Function<CodelistV3.Search,R> call);
    /** What a cell of this rule reads, as named in the shared memory. */
    default Set<Object> used(){return Set.of();}
  }
  private final Vocabulary vocabulary;
  Set<Object> used(){return vocabulary.used();}
  private final boolean third;
  final JsonNode receipt;
  final CodelistV3 engine;
  private final List<String> inputFields=new ArrayList<>();

  static JsonNode publication(JsonNode published){
    schema("published",published);
    var rule=published.get("rule");
    if(third(published))CodelistV3.verify(rule);
    check(h(rule).equals(str(published,"ruleHash")),"CODELIST_RULE_HASH");
    require(str(rule,"valueMapRef").endsWith("@"+str(rule,"publicationSetId")));
    return rule;
  }
  CodelistV2(JsonNode published,JsonNode receipt,JsonNode evidence,Vocabulary vocabulary,boolean identityAuthorized){
    var rule=publication(published).deepCopy();
    this.vocabulary=vocabulary;
    this.receipt=receipt;
    third=vocabulary.index(index->index.bind(rule));
    schema("receipt",receipt,third);
    schema("evidence",evidence,third);
    check(h(receipt).equals(published.at("/verification/receiptHash").textValue()),"CODELIST_RECEIPT_HASH");
    check(h(evidence).equals(str(receipt,"evidenceHash")),"CODELIST_EVIDENCE");
    same(receipt,published.get("verification"),"assessmentRef");
    same(receipt,rule,"field","generation","indexHash");
    same(receipt,published,"ruleHash");
    var context=evidence.get("context");
    context.fieldNames().forEachRemaining(k->same(receipt,context,k));
    require(date(str(context,"observedDate")));
    target=rule.get("target");
    identity=rule.get("identityPolicy");
    require(identity==null || identityAuthorized);
    if(identity!=null){
      String authority=str(identity,"authority");
      check(authority.equals(origin(authority)),"CODELIST_AUTHORITY");
    }
    var clock=rule.get("validity");
    requireInterval=clock.get("requireInterval").booleanValue();
    if(clock.has("observedDate"))same(clock,context,"sourceCurrent","observedDate");
    dateField=clock.path("field").textValue();
    fixed=clock.has("date")?str(clock,"date"):clock.path("observedDate").textValue();
    String from=clock.get("from").textValue(),until=clock.get("until").textValue();
    require((from==null || date(from)) && (until==null || date(until))
        && (from==null || until==null || from.compareTo(until)<0) && (fixed==null || date(fixed)));
    validity=new Period(from,until);
    int number=0;
    for(var r:rule.get("routes")){
      var route=new Route(number++,str(r,"criterion"),r.get("identifierType"),r.get("labelPolicy"),new HashSet<>());
      for(var p:r.get("placeholders"))route.placeholders.add(route.lexical(p.textValue()));
      fields.computeIfAbsent(str(r,"field"),k->new ArrayList<>()).add(route);
    }
    fields.values().forEach(routes->routes.sort(Comparator.comparingInt(r->ORDER.indexOf(r.criterion))));
    String main=str(rule,"field");
    var deps=new HashSet<>(fields.keySet());
    require(deps.remove(main));
    for(var f:rule.at("/combination/ignoreEmpty"))require(deps.contains(f.asText()) && optional.add(f.asText()));
    if(dateField!=null)require(!main.equals(dateField) && deps.add(dateField));
    inputFields.add(main);
    for(var dep:rule.get("dependsOn")){
      require(deps.remove(dep.textValue()));
      inputFields.add(dep.textValue());
    }
    require(deps.isEmpty());
    engine=third?new CodelistV3(rule,vocabulary,validity,optional,dateField!=null?h(receipt):
        vocabulary.index(index->index.interval(fixed))):null;
    template=obj().put("contract",third?CodelistV3.VALUE:"ouf.codelist.value.v2").put("ruleHash",str(published,"ruleHash"));
    for(String k:List.of("ruleId","ruleVersion","indexHash","revisionId","target","dependsOn"))template.set(k,rule.get(k));
    verifyCounts(receipt,evidence);
  }

  private static final class Counts {
    long matched,missing,unmatched,ambiguous,conflicting,outside;
    void add(JsonNode result,long n){
      switch(result.path("reason").asText("")){
        case "" -> matched=Math.addExact(matched,n);
        case "FIELD_MISSING" -> missing=Math.addExact(missing,n);
        default -> {
          unmatched=Math.addExact(unmatched,n);
          switch(str(result,"reason")){
            case "AMBIGUOUS" -> ambiguous+=n;
            case "CONFLICTING_EVIDENCE" -> conflicting+=n;
            case "OUT_OF_PERIOD","RULE_OUT_OF_PERIOD" -> outside+=n;
          }
        }
      }
    }
    void verify(JsonNode counts){
      require(counts.get("matched").longValue()==matched && counts.get("unmatched").longValue()==unmatched
          && counts.get("missing").longValue()==missing && counts.get("total").longValue()==matched+unmatched+missing
          && counts.get("ambiguous").longValue()==ambiguous && counts.get("conflicting").longValue()==conflicting
          && counts.get("outOfPeriod").longValue()==outside);
    }
  }
  private String reference(JsonNode input){
    for(var pair:input)if(dateField.equals(str(pair,"field")))return pair.path("original").asText("");
    return "";
  }
  private void verifyCounts(JsonNode receipt,JsonNode evidence){
    var rows=new Counts();
    var distinct=new Counts();
    var rows3=new CodelistV3.Counts();
    var distinct3=new CodelistV3.Counts();
    var seen=new HashSet<Map<String,String>>();
    var observations=evidence.get("observations").valueStream();
    // The engine keeps one index per interval. Adjacent dates share it, whatever the order of the source.
    if(engine!=null && dateField!=null)observations=observations.sorted(Comparator.comparing(o->reference(o.get("input"))));
    for(var obs:(Iterable<JsonNode>)observations::iterator){
      var input=obs.get("input");
      var full=tuple(input);
      // In v3 an omitted dependency and an explicit null identify the same observation.
      if(engine!=null)full.values().removeIf(Objects::isNull);
      require(seen.add(full));
      // The evidence schema already validated these pairs. Only the rule inputs drive resolution.
      var projected=arr();
      var values=new HashMap<String,String>();
      for(var field:inputFields)values.put(field,full.get(field));
      for(var pair:input)if(values.containsKey(str(pair,"field")))projected.add(pair);
      var result=resolve(projected,values);
      if(engine!=null){
        rows3.add(result,obs.get("frequency").longValue());
        distinct3.add(result,1);
        continue;
      }
      rows.add(result,obs.get("frequency").longValue());
      distinct.add(result,1);
    }
    if(engine!=null){
      require(h(rows3.json()).equals(h(receipt.get("rows"))) && h(distinct3.json()).equals(h(receipt.get("distinct"))));
      require(rows3.positive>0 && (rows3.negative+rows3.doubt==0?"VERIFIED":"VERIFIED_PARTIAL").equals(str(receipt,"status")));
      return;
    }
    rows.verify(receipt.get("rows"));
    distinct.verify(receipt.get("distinct"));
    require(rows.matched>0 && (rows.unmatched==0?"VERIFIED":"VERIFIED_PARTIAL").equals(str(receipt,"status")));
  }

  boolean third(){return engine!=null;}
  List<String> inputs(){return List.copyOf(inputFields);}
  JsonNode resolve(Function<String,JsonNode> get){
    var input=arr();
    for(var field:inputFields){
      var original=get.apply(field);
      if(!original.isMissingNode())input.addObject().put("field",field).set("original",original);
    }
    return resolve(input);
  }
  private static Map<String,String> tuple(JsonNode input){
    var values=new HashMap<String,String>();
    for(var pair:input){
      String field=str(pair,"field");
      require(!values.containsKey(field));
      String value=pair.get("original").textValue();
      require(value==null || value.codePoints().noneMatch(cp->cp>=0xd800 && cp<=0xdfff));
      values.put(field,value);
    }
    return values;
  }
  /** The v3 proof cannot carry an original beyond the contract. The cell keeps it in the private trace. */
  static boolean oversize(JsonNode input){
    return input.valueStream().anyMatch(pair->CellBounds.oversize(pair.path("original").textValue()));
  }
  JsonNode resolve(JsonNode input){
    if(engine!=null && oversize(input)){
      var shape=input.deepCopy();
      for(var pair:shape)if(CellBounds.oversize(pair.path("original").textValue()))((ObjectNode)pair).putNull("original");
      schema("input",shape,true);
    }else schema("input",input,third);
    var values=tuple(input);
    require(inputFields.containsAll(values.keySet()));
    if(engine!=null)for(var field:inputFields)values.putIfAbsent(field,null);
    return resolve(input,values);
  }
  private static ObjectNode failed(ObjectNode result,String reason,String field){
    if(field!=null)result.put("failedField",field);
    return result.put("status","UNRESOLVED").put("reason",reason);
  }
  private JsonNode resolve(JsonNode input,Map<String,String> values){
    var result=template.deepCopy();
    result.set("originals",input.deepCopy());
    result.putArray("routesUsed");
    String date=dateField==null?fixed:values.get(dateField);
    if(engine!=null)return engine.resolve(result,values,date);
    result.putNull("referenceDate");
    if(date==null || date.isEmpty())return failed(result,"REFERENCE_DATE_MISSING",dateField);
    if(!date(date))return failed(result,"REFERENCE_DATE_INVALID",dateField);
    result.put("referenceDate",date);
    if(!validity.covers(date))return failed(result,"RULE_OUT_OF_PERIOD",null);
    return vocabulary.index(index->lexical(index,result,values,date));
  }
  private ObjectNode lexical(CodelistV2Index index,ObjectNode result,Map<String,String> values,String date){
    var used=(com.fasterxml.jackson.databind.node.ArrayNode)result.get("routesUsed");
    Map<String,Concept> common=null;
    var proofs=new LinkedHashMap<String,Map<String,Route>>();
    for(var entry:fields.entrySet()){
      String field=entry.getKey(),original=values.get(field);
      if(original==null || original.isEmpty()){
        if(optional.contains(field))continue;
        return failed(result,"FIELD_MISSING",field);
      }
      var routes=new HashMap<String,Route>();
      var candidates=new HashMap<String,Concept>();
      int reason=4;
      for(var route:entry.getValue()){
        String key=route.lexical(original);
        if(key.isEmpty())continue;
        if(route.placeholders.contains(key)){reason=Math.min(reason,2);continue;}
        reason=Math.min(reason,3);
        for(var hit:index.lookup(new Key(route.criterion,key,route.type))){
          var c=hit.concept();
          if(!route.accepts(hit) || !c.accepts(target))continue;
          if(c.period()==null && (requireInterval || !c.timeless())){reason=Math.min(reason,1);continue;}
          if(c.period()!=null && !c.period().covers(date)){reason=0;continue;}
          candidates.put(c.iri(),c);
          routes.putIfAbsent(c.iri(),route);
        }
      }
      if(candidates.isEmpty()){
        if(reason==4 && optional.contains(field))continue;
        return failed(result,FAILURES.get(reason),field);
      }
      proofs.put(field,routes);
      if(common==null)common=candidates;
      else common.keySet().retainAll(candidates.keySet());
    }
    if(common==null || common.isEmpty())return failed(result,"CONFLICTING_EVIDENCE",null);
    if(common.size()!=1)return failed(result,"AMBIGUOUS",null);
    var found=common.values().iterator().next();
    proofs.forEach((field,routes)->{
      var route=routes.get(found.iri());
      used.addObject().put("field",field).put("route",route.number).put("criterion",route.criterion);
    });
    if(identity!=null)stable(result,found);
    return result.put("status","RESOLVED").put("iri",found.iri());
  }
  private static String origin(String value){
    try{
      var uri=URI.create(value);
      if(uri.getHost()!=null && uri.getRawUserInfo()==null)return uri.getScheme()+"://"+uri.getRawAuthority();
    }catch(IllegalArgumentException invalidOrigin){ /* The period remains authoritative. */ }
    return null;
  }
  private void stable(ObjectNode result,Concept found){
    String predicate=str(identity,"predicate"),source=str(identity,"source");
    var direct=new HashSet<String>();
    for(var i:found.identities())if(predicate.equals(i.predicate()) && source.equals(i.source()))direct.add(i.iri());
    if(direct.size()!=1)return;
    String iri=direct.iterator().next();
    if(str(identity,"authority").equals(origin(iri)))
      result.put("stableIri",iri).put("stablePredicate",predicate).put("stableSource",source);
  }
}
