package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;

/** Compiled from one authenticated publication. No network, mutable catalog or wall clock during lookup. */
final class CodelistResolver {
  static final String BASE="/contracts/ouf.codelist.v1/ouf.";
  static final String PROFILE="ouf.codelist.v1";
  private record Candidate(String spelling,JsonNode concept){}
  private final Map<String,List<Candidate>> lookup=new HashMap<>();
  final JsonNode rule;
  private final JsonNode match,validity,normalization;
  private final String hash;

  CodelistResolver(JsonNode published,JsonNode descriptor,JsonNode index,JsonNode local){
    CONTRACTS.validate(BASE+"codelist.rule.v1.schema.json",published);
    CONTRACTS.validateDefinition(BASE+"mapping-bundle.v1.codelist-v1.schema.json","valueMap",descriptor);
    CONTRACTS.validate(BASE+"codelist.index.v1.schema.json",index);
    rule=published.required("rule").deepCopy();
    hash=h(rule);
    match=rule.required("match");
    validity=rule.required("validity");
    interval(validity);
    if(validity.has("date"))date(validity.get("date"));
    normalization=rule.required("normalization");
    require(normalization.has("width")=="PAD_LEFT".equals(normalization.path("leadingZeros").textValue()));
    var vocabulary=rule.required("vocabulary");
    var def=descriptor.required("definition");
    String suffix="@"+str(rule,"publicationSetId");
    require(hash.equals(str(published,"ruleHash")) && "INDEX_REF".equals(str(def,"kind"))
        && def.size()==4 && h(def).substring(7).equals(str(descriptor,"definitionSha256"))
        && str(rule,"valueMapRef").equals(str(descriptor,"valueMapRef")) && str(rule,"valueMapRef").endsWith(suffix)
        && (str(vocabulary,"schemeIri")+suffix).equals(str(def,"targetVocabulary"))
        && str(def,"targetVocabulary").equals(str(descriptor,"targetVocabulary"))
        && str(vocabulary,"indexHash").equals(h(index))
        && str(rule,"publicationSetId").equals(str(index,"publicationSetId"))
        && index.required("complete").asBoolean() && index.required("conceptCount").longValue()==index.required("concepts").size());
    same(index,vocabulary,"schemeIri","edition","revisionId","indexRef");
    same(def,vocabulary,"indexHash","indexRef");
    var concepts=new HashMap<String,JsonNode>();
    for(var concept:index.required("concepts")){
      interval(concept.required("validity"));
      require(concepts.put(str(concept,"iri"),concept)==null);
      if(!match.has("localMapRef"))for(var notation:concept.required("notations"))add(notation.textValue(),concept);
    }
    if(match.has("localMapRef")){
      require(local!=null && h(local).equals(str(match,"localMapHash")) && local.path("entries").isArray());
      same(local,index,"schemeIri","edition","revisionId");
      for(var entry:local.required("entries")){
        var concept=concepts.get(str(entry,"concept"));
        require(concept!=null);
        add(str(entry,"code"),concept);
      }
    }
  }
  private static void same(JsonNode a,JsonNode b,String... keys){
    for(var k:keys)require(a.required(k).equals(b.required(k)));
  }
  private void add(String spelling,JsonNode concept){
    if(!has(concept.required("branches"),rule.required("branchIri")))return;
    String key=CodelistNormalization.apply(normalization,spelling);
    if(key!=null)lookup.computeIfAbsent(key,k->new ArrayList<>()).add(new Candidate(spelling,concept));
  }
  private static LocalDate date(JsonNode n){
    if(!n.isTextual() || n.textValue().length()!=10)throw new DateTimeException("INVALID_DATE");
    return LocalDate.parse(n.textValue());
  }
  private static void interval(JsonNode v){
    var from=v.hasNonNull("from")?date(v.get("from")):null;
    var until=v.hasNonNull("until")?date(v.get("until")):null;
    require(from==null || until==null || from.isBefore(until));
  }
  private static boolean future(JsonNode v,LocalDate d){
    return v.hasNonNull("from") && d.isBefore(date(v.get("from")));
  }
  private static boolean current(JsonNode v,LocalDate d){
    return !future(v,d) && (!v.hasNonNull("until") || d.isBefore(date(v.get("until"))));
  }
  private static ObjectNode unresolved(ObjectNode out,String reason){
    return out.put("status","unresolved").put("reason",reason);
  }
  ObjectNode resolve(JsonNode original,String observedAt,java.util.function.Function<String,JsonNode> context){
    require(original.isTextual() || original.isIntegralNumber() || original.isBoolean());
    var out=obj().put("contract","ouf.codelist.value.v1").put("ruleHash",hash);
    for(String k:List.of("field","propertyIri","ruleId","ruleVersion"))out.set(k,rule.required(k));
    out.set("original",original);
    out.putNull("referenceDate");
    LocalDate d;
    try{
      if(validity.has("field") || validity.has("date")){
        var raw=validity.has("field")?context.apply(str(validity,"field")):validity.get("date");
        if(raw==null || raw.isNull() || raw.isMissingNode() || raw.asText().isEmpty())return unresolved(out,"REFERENCE_DATE_MISSING");
        d=date(raw);
      }else{
        if(observedAt==null)return unresolved(out,"REFERENCE_DATE_MISSING");
        d=OffsetDateTime.parse(observedAt).withOffsetSameInstant(ZoneOffset.UTC).toLocalDate();
      }
    }catch(DateTimeException invalid){return unresolved(out,"REFERENCE_DATE_INVALID");}
    out.put("referenceDate",d.toString());
    if(!current(validity,d))return unresolved(out,"RULE_OUT_OF_PERIOD");
    String key=CodelistNormalization.apply(normalization,original.asText());
    if(key==null)return unresolved(out,"INVALID_CODE_FORMAT");
    var candidates=lookup.get(key);
    if(candidates==null)return unresolved(out,match.has("localMapRef")?"LOCAL_MAPPING_MISSING":"CODE_NOT_FOUND");
    var selected=new ArrayList<Candidate>();
    boolean level=false,later=false;
    for(var c:candidates){
      if(match.has("level") && !has(c.concept.required("levels"),match.get("level")))continue;
      level=true;
      var period=c.concept.required("validity");
      later|=future(period,d);
      if(current(period,d))selected.add(c);
    }
    if(!level)return unresolved(out,"LEVEL_MISMATCH");
    if(selected.isEmpty())return unresolved(out,later?"CONCEPT_NOT_YET_VALID":"CONCEPT_EXPIRED");
    if(match.has("descriptionField")){
      var desc=context.apply(str(match,"descriptionField"));
      if(desc==null || !desc.isTextual() || desc.asText().isEmpty())return unresolved(out,"DESCRIPTION_MISSING");
      selected.removeIf(c->!label(c.concept,desc));
      if(selected.isEmpty())return unresolved(out,"DESCRIPTION_MISMATCH");
    }
    if(selected.stream().map(Candidate::spelling).distinct().count()>1)return unresolved(out,"NORMALIZATION_COLLISION");
    if(selected.stream().map(c->c.concept.get("iri")).distinct().count()>1)return unresolved(out,"AMBIGUOUS_CODE");
    return out.put("status","resolved").put("iri",str(selected.getFirst().concept,"iri"));
  }
  private boolean label(JsonNode concept,JsonNode desc){
    for(var label:concept.required("labels"))
      if(label.get("language").equals(match.get("language")) && label.get("text").equals(desc))return true;
    return false;
  }
}
