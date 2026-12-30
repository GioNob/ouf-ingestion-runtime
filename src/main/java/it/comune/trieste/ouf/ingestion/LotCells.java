package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.*;

/** One occurrence per actual array index. The returned trace is private, not the UDP payload. */
final class LotCells {
  private final MappingPlan plan;
  private final Set<String> numbers=new HashSet<>();
  private final ObjectNode row=obj();
  private final ArrayNode cells=row.putArray("cells");
  private final Map<String,String> listChanges;
  private boolean cardinality=true;
  private String observedAt;
  private JsonNode input;

  LotCells(MappingPlan plan,Map<String,String> changes){
    this.plan=plan;
    listChanges=Map.copyOf(changes);
    changes.forEach((f,v)->require(plan.fields.containsKey(f) && Set.of("LIST_MISSING","LIST_CHANGED").contains(v)));
  }
  static ObjectNode blocked(String code){return obj().put("block",code);}

  // CsvKeys verified the approval on the whole file before this projection. Replay uses that same ordinal.
  ObjectNode csv(byte[] raw,String acquired,JsonNode asset,int ordinal,boolean unreadable){
    require(plan.csv);
    String approved=asset.required("rowGroups").required(ordinal).textValue();
    boolean coded=approved!=null && (MappingAuthority.csvCode(approved)
        || asset.has("version") && CsvVersion.AMBIGUOUS.equals(approved));
    require(approved!=null && (!approved.startsWith("!") || coded));
    if(unreadable!=MappingAuthority.unreadable(approved))
      throw new CsvKeys.Difference();
    var trace=read(raw,false,acquired,coded?approved:null);
    if(trace.has("original")){
      if(!trace.required("rawHash").equals(asset.required("rowHashes").required(ordinal))
          || !approved.equals(trace.path("group").textValue()))throw new CsvKeys.Difference();
      if(unreadable)trace.put("unreadable",true);
      if(!coded && asset.has("version"))for(var link:asset.at("/version/identityPlan/nodes")){
        if(!link.has("singlePerParent") || link.path("singlePerParent").booleanValue())continue;
        for(var part:trace.path("contributions")){
          var projection=part.required("projection");
          require(!link.required("node").equals(projection.path("node"))
              || !link.required("step").equals(projection.path("step")));
        }
      }
    }
    return trace;
  }

  ObjectNode read(byte[] raw){return read(raw,false);}
  ObjectNode read(byte[] raw,boolean apiItem){return read(raw,apiItem,null);}
  ObjectNode read(byte[] raw,boolean apiItem,String acquired){
    // The single-delivery forecast converts each record immediately after cursor.next().
    var reading=plan.csv?ManagedTabularAdapter.Reading.current(plan):null;
    if(reading!=null)return csv(raw,acquired,reading.asset,reading.last(),reading.unreadable(reading.last()));
    return read(raw,apiItem,acquired,null);
  }
  private ObjectNode read(byte[] raw,boolean apiItem,String acquired,String code){
    observedAt=acquired;
    try(var parser=JSON.createParser(raw)){
      require(parser.nextToken()==JsonToken.START_OBJECT);
      input=token(parser,"");
      require(parser.nextToken()==null);
      if(plan.csv){
        var selected=obj();
        require(!apiItem && numbers.isEmpty());
        for(String f:plan.fields.keySet()){
          var cell=input.path(f);
          require(cell.isMissingNode() || cell.isTextual() || cell.isNull()
              || cell.isObject() && cell.size()==1 && "OVERSIZED_TEXT".equals(cell.path("cellType").textValue()));
          if(!cell.isMissingNode())selected.set(f,cell);
        }
        input=selected;
      }else{
        if(apiItem){
          var item=input;
          if("DELETE".equals(str(item,"op"))){
            row.put("tombstone",true);
            // The occurrence requires a stable group label. A delete has no presence predicates.
            var groups=plan.bundle.required("groups");
            String label=groups.valueStream().filter(g->"INCLUDE".equals(str(g,"action")))
                .map(g->str(g,"id")).min(String::compareTo).orElseGet(()->str(groups.required(0),"id"));
            row.put("group",label).put("rootId",str(item,"id"))
                .put("rawHash",digest(raw)).put("raw",Base64.getEncoder().encodeToString(raw));
            var contributions=row.putArray("contributions");
            for(var p:plan.bundle.path("projections"))if("record".equals(str(p,"node")) && p.required("step").asInt()==0){
              var c=contributions.addObject();
              c.set("projection",p);
              c.putArray("index");
            }
            require(contributions.size()==1);
            return row;
          }
          require(numbers.stream().allMatch(k->k.equals("/revision") || k.startsWith("/properties/")));
          var paths=numbers.stream().filter(k->k.startsWith("/properties/")).map(k->k.substring(11)).toList();
          numbers.clear();
          numbers.addAll(paths);
          observedAt=item.path("changedAt").textValue();
          input=item.required("properties");
          require(input.isObject());
          row.put("rootId",str(item,"id"));
        }
        checkProjection(input,"",plan.source.at("/projection/document"));
      }
      row.set("original",input);
      row.put("rawHash",plan.csv?h(input):digest(raw));
      // Preserve the typed marker for the approval, journal replay and recordHash.
      // No reader or key may consume it as data.
      if(plan.csv && input.valueStream().anyMatch(JsonNode::isObject)){
        var values=shallow(input);
        input.properties().forEach(e->{if(e.getValue().isObject())values.putNull(e.getKey());});
        input=values;
      }
      CsvKeys.Attribution attribution=null;
      if(plan.csv && !"!NOT_A_RECORD".equals(code)){
        attribution=CsvKeys.attribute(plan.bundle.path("groups"),input,plan.fields.keySet(),MappingAuthority.unreadable(code));
        if(attribution.global())row.put("unattributed",true);
        else if(code!=null)row.put("recordScope",attribution.group().path("scope").asText());
      }
      if(code!=null)return row.put("group",code).put("excluded",code);
      if(!plan.csv)row.put("raw",Base64.getEncoder().encodeToString(raw));
      JsonNode group=plan.csv?attribution.group():null;
      if(!plan.csv)for(var g:plan.bundle.path("groups")){
        boolean matches=true;
        for(var test:g.path("when"))matches&=has(test.path("in"),get(str(test,"field"),List.of()));
        if(matches){require(group==null);group=g;}
      }
      require(group!=null);
      row.put("group",str(group,"id"));
      if("EXCLUDE".equals(str(group,"action")))return row.put("excluded",str(group,"reason"));
      var identity=plan.csv?csvIdentity(group,plan.bundle.path("nodes"),input):Set.<String>of();
      for(String f:plan.fields.keySet()){
        for(var index:indices(plan.csv?"":MappingPlan.context(f)))readCell(f,index,identity.contains(f));
      }
      var key=plan.csv?csvGroupKey(input,group.path("key")):key(group.path("key"),List.of());
      if(key.size()!=group.path("key").size() || plan.csv && !usableIdentity(cells,identity))
        return row.put("block","UNUSABLE_IDENTITY");
      if(!key.isEmpty() && plan.localKey){
        var fields=CsvKeys.names(group.path("key"));
        var readers=new HashMap<String,String>();
        for(String field:fields)readers.put(field,plan.fields.get(field).path("reader").asText("IDENTITY"));
        var typed=CsvKeys.tuple(input,fields,readers,new HashSet<>());
        if(typed==null)return row.put("block","UNUSABLE_IDENTITY");
        row.put("keyHash",CsvLocalKey.digest(plan.bundle.required("scope"),group,typed));
      }else if(!key.isEmpty())row.put("keyHash",h(arr().add(group.path("id")).add(key)));
      row.put("cardinality",cardinality);
      project();
      return row;
    }catch(IOException|IllegalArgumentException malformed){
      return blocked("INCOMPATIBLE_DRIFT");
    }
  }

  private JsonNode token(JsonParser p,String path)throws IOException{
    if(p.currentToken()==JsonToken.START_OBJECT){
      var object=obj();
      while(p.nextToken()!=JsonToken.END_OBJECT){
        String name=p.currentName();
        p.nextToken();
        object.set(name,token(p,path+"/"+escape(name)));
      }
      return object;
    }
    if(p.currentToken()==JsonToken.START_ARRAY){
      var array=arr();
      while(p.nextToken()!=JsonToken.END_ARRAY)array.add(token(p,path+"/"+array.size()));
      return array;
    }
    if(p.currentToken().isNumeric()){numbers.add(path);return TextNode.valueOf(p.getText());}
    return switch(p.currentToken()){
      case VALUE_NULL -> NullNode.instance;
      case VALUE_STRING -> TextNode.valueOf(p.getText());
      case VALUE_TRUE,VALUE_FALSE -> BooleanNode.valueOf(p.getBooleanValue());
      default -> throw invalid();
    };
  }
  private static String escape(String s){return s.replace("~","~0").replace("/","~1");}
  private void checkProjection(JsonNode value,String field,JsonNode schema){
    if(plan.fields.containsKey(field)){
      require(value.isValueNode());
      return;
    }
    require(plan.fields.keySet().stream().anyMatch(f->f.startsWith(field+"/")));
    if(value.isNull())return;
    if(value.isArray()){
      require("array".equals(str(schema,"type")));
      cardinality &= value.size()>=schema.path("minItems").asInt(0) && value.size()<=schema.path("maxItems").asInt(Integer.MAX_VALUE);
      for(var child:value)checkProjection(child,field+"/*",schema.path("items"));
    }else{
      require(value.isObject() && "object".equals(str(schema,"type")));
      value.fields().forEachRemaining(e->checkProjection(e.getValue(),field+"/"+escape(e.getKey()),
          schema.path("properties").path(e.getKey())));
    }
  }
  private static String path(String field,List<Integer> index){
    for(int i:index)field=field.replaceFirst("/\\*(?=/|$)","/"+i);
    return field;
  }
  private static ArrayNode indexes(List<Integer> index){
    var values=arr();
    for(int i:index)values.add(i);
    return values;
  }
  private JsonNode get(String field,List<Integer> index){
    return plan.csv?input.path(field):input.at(path(field,index));
  }
  private List<List<Integer>> indices(String portion){
    List<List<Integer>> indexes=List.of(List.of());
    for(int start=portion.indexOf("/*");start>=0;start=portion.indexOf("/*",start+2)){
      if(start+2<portion.length() && portion.charAt(start+2)!='/')continue;
      List<List<Integer>> next=new ArrayList<>();
      for(var index:indexes){
        var array=get(portion.substring(0,start),index);
        for(int i=0;i<array.size();i++){
          var child=new ArrayList<>(index);
          child.add(i);
          next.add(child);
        }
      }
      indexes=next;
    }
    return indexes;
  }
  // A complete original tuple is not proof that UDP will receive all typed properties.
  static Set<String> csvIdentity(JsonNode group,JsonNode nodes,JsonNode input){
    var required=new HashSet<>(CsvKeys.names(group.path("key")));
    for(var node:nodes)for(var step:node.path("path")){
      var fields=CsvKeys.names(step.path("key"));
      if(step.path("optionalKey").asBoolean() && !step.has("recordGroup")
          && fields.stream().allMatch(f->CsvKeyPart.blank(input.path(f))))continue;
      required.addAll(fields);
    }
    return required;
  }
  static boolean usableIdentity(JsonNode cells,Set<String> identity){
    var remaining=new HashSet<>(identity);
    for(var cell:cells)if(!missing(cell.path(cell.has("resolution")?"original":"value")))remaining.remove(str(cell,"field"));
    return remaining.isEmpty();
  }
  // The trace and the technical digest bind the spelling. Quality compares the typed components.
  static ArrayNode csvGroupKey(JsonNode input,JsonNode fields){
    var values=arr();
    for(var field:fields){
      var original=input.path(field.asText());
      if(!original.isTextual())continue;
      String value=CellWhitespace.trim(original.textValue());
      if(!value.isEmpty())values.add(value);
    }
    return values;
  }
  private ArrayNode key(JsonNode fields,List<Integer> index){
    var values=arr();
    for(var f:fields)for(var cell:cells){
      if(f.equals(cell.path("field")) && cell.path("index").equals(indexes(index)) && (cell.has("value") || cell.has("resolution"))){
        var v=cell.path(cell.has("resolution")?"original":"value");
        // A code can carry an outcome for an empty cell. That is no key, in UDP too.
        if(!missing(v))values.add(v.isTextual()?TextNode.valueOf(CellWhitespace.trim(v.asText())):v);
      }
    }
    return values;
  }
  // A blank original is content only if its rule found something, as in UDP. A negative found nothing.
  private static boolean answered(JsonNode proof){
    return CodelistV3.VALUE.equals(proof.path("contract").asText())
        && !"NEGATIVE".equals(proof.path("class").asText());
  }
  private void project(){
    var projections=row.putArray("contributions");
    for(var p:plan.bundle.path("projections")){
      String id=str(p,"node");
      var node=plan.nodes.get(id);
      int step=p.path("step").intValue();
      for(var index:indices(node==null?"":node.path("portion").asText())){
        var item=obj();
        item.set("projection",p);
        item.set("index",indexes(index));
        var values=item.putObject("values");
        boolean content=node==null;
        for(var cell:cells){
          var f=cell.path("field").asText();
          if(CsvLocalKey.technical(plan.fields.get(f)))continue;
          String owner=plan.fields.get(f).path("target").path("node").asText();
          boolean same=owner.equals(id);
          while(!owner.equals(id) && plan.nodes.containsKey(owner))owner=str(plan.nodes.get(owner),"parent");
          if(!owner.equals(id) || !prefix(index,cell.path("index")))continue;
          if(cell.has("comparison") || answered(cell.path("resolution")))content=true;
          if(same && (node==null || step==node.path("path").size()) && cell.has("value")){
            require(!values.has(f));
            values.set(f,cell.get("value"));
          }
        }
        if(node!=null){
          var part=node.path("path").get(step-1);
          var key=key(part.path("key"),index);
          if(key.size()!=part.path("key").size() && !(key.isEmpty() && part.path("optionalKey").asBoolean() && !(plan.csv && part.has("recordGroup")))){
            row.put("block","UNUSABLE_IDENTITY");
            projections.removeAll();
            return;
          }
          item.set("key",key);
          if(!content && key.isEmpty())continue;
        }
        projections.add(item);
      }
    }
  }
  private static boolean prefix(List<Integer> index,JsonNode actual){
    if(index.size()>actual.size())return false;
    for(int i=0;i<index.size();i++)if(index.get(i)!=actual.get(i).intValue())return false;
    return true;
  }
  private boolean numeric(String field,List<Integer> index){
    return !numbers.isEmpty() && numbers.contains(plan.csv?"/"+escape(field):path(field,index));
  }
  private void readCell(String f,List<Integer> index,boolean csvIdentity){
    var leaf=plan.fields.get(f);
    var schema=plan.columns.get(f);
    var raw=get(f,index);
    var cell=cells.addObject().put("field",f);
    cell.set("index",indexes(index));
    var warnings=cell.putArray("warnings");
    boolean missing=missing(raw);
    if(!raw.isMissingNode())cell.set("original",raw);
    if(missing && plan.required.contains(f))warnings.add("REQUIRED");
    var v2=plan.v2Resolvers.get(f);
    if(v2!=null){
      boolean third=CodelistV2.third(leaf.path("codelist"));
      if(!third && (raw.isMissingNode() || raw.isNull() || raw.isTextual() && raw.textValue().isEmpty()))return;
      var proof=v2.resolve(k->{
        require(!numeric(k,index));
        return get(k,index);
      });
      // In v3 the proof of a missing cell keeps its original, which is still no content for the node.
      if(raw.isTextual() && !(third && missing))cell.set("comparison",raw);
      cell.set("resolution",proof);
      if(proof.has("iri"))cell.set("value",proof.get("iri"));
      else if(third){
        if("DOUBT".equals(proof.path("class").asText()))warnings.add("DOUBT");
      }
      else if("FIELD_MISSING".equals(proof.path("reason").asText())){
        if(!f.equals(proof.path("failedField").asText()))warnings.add("REQUIRED");
      }
      else warnings.add("UNRESOLVED_CODE");
      return;
    }
    if(missing && !leaf.has("constructor"))return;
    String reader=str(leaf,"reader");
    String text=CellWhitespace.trim(raw.asText());
    boolean numeric=numeric(f,index);
    boolean type=missing || switch(str(schema,"type")){
      case "string" -> raw.isTextual() && !numeric;
      case "integer","number" -> numeric;
      case "boolean" -> raw.isBoolean();
      default -> false;
    };
    if(!missing)cell.set("comparison",raw.isTextual()?TextNode.valueOf(text):raw);
    if(!type)warnings.add("TYPE");
    var resolver=plan.resolvers.get(f);
    if(resolver!=null){
      require(type);
      JsonNode original=numeric?parse(raw.asText().getBytes(java.nio.charset.StandardCharsets.UTF_8)):raw;
      var proof=resolver.resolve(original,observedAt,k->get(k,index));
      cell.set("original",original);
      cell.set("comparison",original);
      cell.set("resolution",proof);
      if(proof.has("iri"))cell.set("value",proof.get("iri"));
      else warnings.add("UNRESOLVED_CODE");
      return;
    }
    try{
      JsonNode scalar=numeric?decimal(new BigDecimal(text)):raw;
      if(schema.has("enum") && !has(schema.get("enum"),numeric?scalar:cell.path("comparison")))warnings.add("ENUM");
      if("VALUE_MAP_V2".equals(reader) || "VALUE_MAP_V1".equals(reader)){
        var code=type?plan.maps.get(str(leaf,"valueMapRef")).get(text):null;
        if(code==null && "VALUE_MAP_V1".equals(reader))throw invalid();
        if(code!=null)cell.put("value",code);
        else warnings.add("UNRESOLVED_CODE");
        if(has(leaf.at("/codelist/sentinels"),cell.path("comparison")))cell.put("sentinel",true);
        if(code==null)cell.put("review",listChanges.getOrDefault(f,"UNRESOLVED_CODE"));
        else if(listChanges.containsKey(f))cell.put("listNotice",listChanges.get(f));
      }else if(type && leaf.has("nativeList")){
        var n=leaf.path("nativeList");
        boolean list="LIST".equals(str(n,"kind"));
        String producer=list?f:str(n,"listField");
        var scheme=get(producer,index);
        if(missing(scheme) || !scheme.isTextual() || numeric(producer,index)){
          cell.put("review","LIST_MISSING");
          warnings.add("UNRESOLVED_CODE");
        }else{
          JsonNode scope=plan.fields.get(producer).at("/nativeList/scope");
          var k=arr().add(scope.isMissingNode()?arr().add("FIELD").add(producer):arr().add("SCOPE").add(scope)).add(CellWhitespace.trim(scheme.asText()));
          cell.set("value",list?k:arr().add(k).add(text));
          if(listChanges.containsKey(producer))cell.put("review",listChanges.get(producer));
        }
      }else if(type && leaf.has("constructor")){
        JsonNode value=construct(leaf.path("constructor"),k->get(k,index));
        if(value!=null)cell.set("value",value);
      }else if(type){
        if(numeric){
          checkNumber(new BigDecimal(text),schema);
          cell.set("comparison",scalar);
        }
        if(leaf.has("transformations"))scalar=TextNode.valueOf(transform(text,leaf.get("transformations")));
        if(numeric && "IDENTITY".equals(reader))cell.set("value",scalar);
        else cell.set("value",readValue(reader,numeric?raw:scalar));
      }
    }catch(IllegalArgumentException|ArithmeticException bad){
      if("VALUE_MAP_V1".equals(reader) && !csvIdentity)throw invalid();
      warnings.add("FORMAT");
    }
  }
  private static boolean missing(JsonNode v){
    return v.isMissingNode() || v.isNull() || v.isTextual() && CellWhitespace.trim(v.asText()).isEmpty();
  }
  static JsonNode decimal(BigDecimal value){
    var d=value.stripTrailingZeros();
    require(d.scale()<=18 && (long)d.precision()-Math.min(0,d.scale())<=38);
    if(d.scale()<=0 && d.toBigIntegerExact().abs().bitLength()<=53)
      return d.toBigIntegerExact().bitLength()<32?IntNode.valueOf(d.intValueExact()):LongNode.valueOf(d.longValueExact());
    return obj().put("decimal",d.toPlainString());
  }
  private static BigDecimal number(JsonNode n){return new BigDecimal(n.isObject()?str(n,"decimal"):n.asText());}
  private static BigDecimal declared(JsonNode n){
    var value=number(n);
    require(decimal(value).equals(n));
    return value;
  }
  static void verifyNumbers(JsonNode schema){
    if(!"number".equals(schema.path("type").asText()))return;
    var c=schema.path("constraints");
    BigDecimal lo=null,hi=null;
    for(String k:List.of("minimum","exclusiveMinimum"))if(c.has(k)){
      var bound=declared(c.get(k));
      lo=lo==null?bound:lo.max(bound);
    }
    for(String k:List.of("maximum","exclusiveMaximum"))if(c.has(k)){
      var bound=declared(c.get(k));
      hi=hi==null?bound:hi.min(bound);
    }
    if(c.has("multipleOf"))require(declared(c.get("multipleOf")).signum()>0);
    if(lo!=null && hi!=null){
      require(lo.compareTo(hi)<=0);
      if(lo.compareTo(hi)==0)checkNumber(lo,schema);
    }
    var values=new TreeSet<BigDecimal>();
    for(var n:schema.path("enum")){
      if(n.isNull()){require(schema.path("nullable").asBoolean());continue;}
      var v=declared(n);
      require(values.add(v));
      checkNumber(v,schema);
    }
  }
  private static void checkNumber(BigDecimal value,JsonNode schema){
    if("integer".equals(str(schema,"type")))value.toBigIntegerExact();
    var c=schema.path("constraints");
    for(String k:List.of("minimum","maximum","exclusiveMinimum","exclusiveMaximum","multipleOf")){
      if(!c.has(k))continue;
      var limit=number(c.get(k));
      int cmp=value.compareTo(limit);
      require(switch(k){
        case "minimum" -> cmp>=0;
        case "maximum" -> cmp<=0;
        case "exclusiveMinimum" -> cmp>0;
        case "exclusiveMaximum" -> cmp<0;
        default -> limit.signum()>0 && value.remainder(limit).signum()==0;
      });
    }
  }
  private static JsonNode readValue(String reader,JsonNode raw){
    if("IDENTITY".equals(reader))return raw;
    Object value=ConfiguredValueTransform.resolve(reader).apply(raw.asText(),0);
    if(reader.startsWith("DECIMAL_"))return obj().put("decimal",number(decimal(new BigDecimal(value.toString()))).toPlainString());
    return JSON.valueToTree(value);
  }
  static JsonNode construct(JsonNode constructor,java.util.function.Function<String,JsonNode> get){
    var parts=new ArrayList<String>();
    var coordinates=new HashMap<String,JsonNode>();
    for(var in:constructor.path("inputs")){
      var raw=get.apply(str(in,"fieldName"));
      if(missing(raw))continue;
      require(raw.isTextual());
      var v=readValue(str(in,"reader"),raw);
      if("part".equals(str(in,"role")))parts.add(v.asText());
      else coordinates.put(str(in,"role"),v);
    }
    if("TEXT_JOIN_V1".equals(str(constructor,"constructorId")))
      return parts.isEmpty()?null:TextNode.valueOf(String.join(constructor.at("/params/separator").textValue(),parts));
    require(coordinates.size()==2 && number(coordinates.get("lat")).abs().compareTo(BigDecimal.valueOf(90))<=0
        && number(coordinates.get("lon")).abs().compareTo(BigDecimal.valueOf(180))<=0);
    return obj().put("type","Point").set("coordinates",arr().add(coordinates.get("lon")).add(coordinates.get("lat")));
  }
  static String transform(String text,JsonNode steps){
    for(var step:steps){
      var out=new StringBuilder();
      boolean space=false;
      for(char c:text.toCharArray()){
        switch(step.asText()){
          case "SPACES_V1" -> {
            if(CellWhitespace.contains(c)){space=out.length()>0;continue;}
            if(space)out.append(' ');
            space=false;
          }
          case "UPPER_ASCII_V1" -> {if(c>='a' && c<='z')c-=32;}
          case "LOWER_ASCII_V1" -> {if(c>='A' && c<='Z')c+=32;}
          default -> throw invalid();
        }
        out.append(c);
      }
      text=out.toString();
    }
    return text;
  }
}
