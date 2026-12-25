package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.*;
import it.comune.trieste.ouf.ingestion.CompiledSchema.Dialect;
import java.io.IOException;
import java.math.*;
import java.nio.file.*;
import java.util.*;
import java.util.regex.Pattern;
import org.junit.jupiter.api.*;

/**
 * The compiled schemas answer exactly as the interpreter they replace: same verdict, same code, same path. The seeds are
 * fixed, so that a difference can be repeated.
 */
class CompiledSchemaTest {
  private static final ObjectMapper JSON=new ObjectMapper();
  private static final JsonNodeFactory NODES=JsonNodeFactory.instance;
  private static final InterpretedContractValidator INTERPRETED=new InterpretedContractValidator(JSON);
  private static final FrozenContractValidator COMPILED=new FrozenContractValidator(JSON);

  @FunctionalInterface private interface Call{void run();}
  /** Null when the value is accepted. */
  private static String answer(Call call){
    try{call.run();return null;}
    catch(FrozenContractValidator.ContractViolation wrong){return wrong.getMessage()+" "+wrong.safeCode()+" "+wrong.paths();}
    catch(InterpretedContractValidator.ContractViolation wrong){return wrong.getMessage()+" "+wrong.safeCode()+" "+wrong.paths();}
    catch(RuntimeException other){return other.getClass().getName()+" "+other.getMessage();}
  }
  private static final class Tally {
    int valid,refused;
    final Set<String> answers=new HashSet<>();
    void add(String answer){
      if(answer==null)valid++;else refused++;
      answers.add(answer);
    }
    @Override public String toString(){return "valid="+valid+" refused="+refused+" answers="+answers.size();}
  }

  /** A schema that the application uses, by the same method that uses it. */
  private record Contract(String name,JsonNode schema,JsonNode root,Compared compared){
    interface Compared{void validate(Object validator,JsonNode value);}
    String compare(JsonNode value,Tally tally){
      String expected=answer(()->compared.validate(INTERPRETED,value)),actual=answer(()->compared.validate(COMPILED,value));
      if(!Objects.equals(expected,actual))fail(name+"\nexpected "+expected+"\nactual   "+actual+"\nvalue    "+value);
      tally.add(expected);
      return expected;
    }
  }
  private static List<Path> files(String... folders)throws IOException{
    var files=new ArrayList<Path>();
    for(String folder:folders)try(var walk=Files.walk(Path.of(folder))){
      walk.filter(p->p.toString().endsWith(".json")).sorted().forEach(files::add);
    }
    return files;
  }
  private static List<Contract> contracts()throws IOException{
    var contracts=new ArrayList<Contract>();
    for(var file:files("contracts","src/main/resources")){
      var schema=JSON.readTree(file.toFile());
      if(!schema.has("$schema") && !schema.has("$defs"))continue;
      String resource="/"+Path.of(file.startsWith("contracts")?"":"src/main/resources").relativize(file).toString().replace('\\','/');
      contracts.add(new Contract(resource,schema,schema,(v,value)->{
        if(v instanceof FrozenContractValidator c)c.validate(resource,value);
        else ((InterpretedContractValidator)v).validate(resource,value);
      }));
      schema.path("$defs").fieldNames().forEachRemaining(name->contracts.add(
          new Contract(resource+"#"+name,schema.at("/$defs/"+name),schema,(v,value)->{
            if(v instanceof FrozenContractValidator c)c.validateDefinition(resource,name,value);
            else ((InterpretedContractValidator)v).validateDefinition(resource,name,value);
          })));
    }
    var kept=new LinkedHashMap<String,JsonNode>();
    kept.put("exchange",CodelistExchange.SCHEMA);
    kept.put("v2",CodelistV2.SCHEMA);
    kept.put("v3",CodelistV3.SCHEMA);
    kept.put("exchange v2",CodelistV2Exchange.Wire.SCHEMA);
    kept.put("exchange v3",CodelistV2Exchange.ThirdWire.SCHEMA);
    kept.forEach((title,schema)->schema.required("$defs").fieldNames().forEachRemaining(name->contracts.add(
        new Contract(title+"#"+name,schema.at("/$defs/"+name),schema,(v,value)->{
          if(v instanceof FrozenContractValidator c)c.exchange(schema,name,value);
          else ((InterpretedContractValidator)v).exchange(schema,name,value);
        }))));
    var responses=JSON.readTree(Path.of("contracts/ouf.lot-bulk.v1/responses.schema.json").toFile());
    responses.required("$defs").fieldNames().forEachRemaining(name->contracts.add(
        new Contract("responses#"+name,responses.at("/$defs/"+name),responses,(v,value)->{
          if(v instanceof FrozenContractValidator c)c.document(responses,name,value);
          else ((InterpretedContractValidator)v).document(responses,name,value);
        })));
    return contracts;
  }

  /** The objects, lists and texts of all the fixtures, one for each shape and a few more. */
  private static final class Samples {
    final List<JsonNode> values=new ArrayList<>();
    final List<String> texts=new ArrayList<>();
    private final Map<String,Integer> shapes=new HashMap<>();
    private final Set<String> seen=new HashSet<>();
    Samples()throws IOException{
      for(var file:files("contracts","src/main/resources","src/test/resources"))collect(JSON.readTree(file.toFile()));
      texts.sort(null);
    }
    private void collect(JsonNode node){
      if(node.isTextual()){
        if(node.textValue().length()<=4000 && seen.add("t"+node.textValue()))texts.add(node.textValue());
        return;
      }
      if(!node.isContainerNode())return;
      var shape=new StringBuilder(node.isArray()?"[":"{");
      node.fieldNames().forEachRemaining(n->shape.append(n).append(node.get(n).getNodeType()).append(','));
      if(node.isArray())shape.append(node.isEmpty()?"":node.get(0).getNodeType()+(node.get(0).has("contract")?"c":""));
      for(String mark:List.of("contract","kind","status","operation","mode"))shape.append(node.path(mark).asText()).append(';');
      if(shapes.merge(shape.toString(),1,Integer::sum)<=2){
        String text=node.toString();
        if(text.length()<200_000 && seen.add(text))values.add(node);
      }
      node.forEach(this::collect);
    }
  }

  /** A value that the schema may accept: it need not succeed always, only often. */
  private static final class Inventor {
    private final Random random;
    private final Samples samples;
    private final Map<String,List<String>> matching=new HashMap<>();
    Inventor(Random random,Samples samples){
      this.random=random;
      this.samples=samples;
    }
    JsonNode value(JsonNode schema,JsonNode root,int depth){
      if(schema.isBoolean())return NODES.textNode("any");
      if(schema.has("$ref")){
        String reference=schema.get("$ref").asText();
        var target=reference.startsWith("#/")?root.at(reference.substring(1)):MissingNode.getInstance();
        return target.isMissingNode()?NODES.objectNode():value(target,root,depth+1);
      }
      if(schema.has("const"))return schema.get("const").deepCopy();
      if(schema.has("enum"))return schema.get("enum").get(random.nextInt(schema.get("enum").size())).deepCopy();
      if(schema.has("oneOf") || schema.has("anyOf")){
        var options=schema.has("oneOf")?schema.get("oneOf"):schema.get("anyOf");
        var chosen=value(options.get(random.nextInt(options.size())),root,depth+1);
        if(!(chosen instanceof ObjectNode object) || !schema.has("properties"))return chosen;
        var merged=object(schema,root,depth);
        object.properties().forEach(e->merged.set(e.getKey(),e.getValue()));
        return merged;
      }
      var type=schema.path("type");
      String name=type.isArray()?type.get(random.nextInt(type.size())).asText():type.asText(schema.has("properties")?"object":"string");
      return switch(name){
        case "object" -> object(schema,root,depth);
        case "array" -> {
          var array=NODES.arrayNode();
          int least=schema.path("minItems").asInt(),size=least+(depth>12?0:random.nextInt(3));
          for(int i=0;i<Math.min(size,schema.path("maxItems").asInt(size));i++)
            array.add(schema.has("items")?value(schema.get("items"),root,depth+1):NODES.textNode("x"+i));
          yield array;
        }
        case "integer","number" -> NODES.numberNode(schema.path("minimum").asInt()+random.nextInt(3));
        case "boolean" -> NODES.booleanNode(random.nextBoolean());
        case "null" -> NODES.nullNode();
        default -> NODES.textNode(text(schema));
      };
    }
    private ObjectNode object(JsonNode schema,JsonNode root,int depth){
      var object=NODES.objectNode();
      var required=new HashSet<String>();
      schema.path("required").forEach(r->required.add(r.asText()));
      schema.path("properties").properties().forEach(e->{
        if(required.contains(e.getKey()) || depth<12 && random.nextInt(3)==0)object.set(e.getKey(),value(e.getValue(),root,depth+1));
      });
      for(String name:required)if(!object.has(name))object.put(name,"x");
      if(object.isEmpty() && schema.has("minProperties"))for(int i=0;i<schema.get("minProperties").asInt();i++){
        var member=schema.path("patternProperties").elements();
        object.set("urn:name:"+i,member.hasNext()?value(member.next(),root,depth+1):NODES.textNode("x"));
      }
      return object;
    }
    private String text(JsonNode schema){
      if("date-time".equals(schema.path("format").asText()))return "2026-01-0"+(1+random.nextInt(9))+"T10:00:00Z";
      if("date".equals(schema.path("format").asText()))return "2026-01-0"+(1+random.nextInt(9));
      if("ouf-source-url".equals(schema.path("format").asText()))return "https://example.org/"+random.nextInt(9);
      if(!schema.has("pattern"))return "x".repeat(Math.max(1,schema.path("minLength").asInt()))+random.nextInt(9);
      var texts=matching.computeIfAbsent(schema.get("pattern").asText(),p->{
        var pattern=Pattern.compile(p);
        return samples.texts.stream().filter(t->pattern.matcher(t).find()).limit(200).toList();
      });
      return texts.isEmpty()?"x":texts.get(random.nextInt(texts.size()));
    }
  }

  private static final List<String> TEXTS=List.of("",""+(char)0,"a","\n","x\n","é","e\u0301","𝒳","𝒳".repeat(64),"\ud800","true","null","1",
      "2026-01-01","2026-02-30","0000-01-01","2026-01-01T00:00:00Z","2026-01-01T00:00:00","2026-01-01T00:00:00.1234567891Z",
      "https://example.org/a?b=c","https://user@example.org/","UPSERT","TOMBSTONE","sha256:"+"0".repeat(64),
      "sha256:"+"0".repeat(64)+"\n","SHA256:"+"0".repeat(64));
  private static JsonNode scalar(Random random){
    return switch(random.nextInt(16)){
      case 0 -> NODES.nullNode();
      case 1 -> NODES.booleanNode(random.nextBoolean());
      case 2 -> NODES.numberNode(random.nextInt(4)-1);
      case 3 -> NODES.numberNode((long)random.nextInt(4)-1);
      case 4 -> NODES.numberNode(Long.MAX_VALUE-random.nextInt(2));
      case 5 -> NODES.numberNode(new BigInteger("9223372036854775808"));
      case 6 -> NODES.numberNode(random.nextInt(3)+(random.nextBoolean()?0.0:0.5));
      case 7 -> NODES.numberNode(new BigDecimal("1.00"));
      case 8 -> NODES.arrayNode();
      case 9 -> NODES.objectNode();
      case 10 -> NODES.numberNode((short)1);
      case 11 -> NODES.numberNode(1.5f);
      default -> NODES.textNode(TEXTS.get(random.nextInt(TEXTS.size())));
    };
  }
  private static void containers(JsonNode node,List<ContainerNode<?>> found){
    if(node instanceof ContainerNode<?> container)found.add(container);
    node.forEach(child->containers(child,found));
  }
  /** Changes one place of the value, chosen among all its levels. */
  private static JsonNode altered(JsonNode original,Random random,Samples samples){
    if(!original.isContainerNode())return scalar(random);
    var value=original.deepCopy();
    var places=new ArrayList<ContainerNode<?>>();
    containers(value,places);
    if(places.get(random.nextInt(places.size())) instanceof ObjectNode object){
      var names=new ArrayList<String>();
      object.fieldNames().forEachRemaining(names::add);
      String name=names.isEmpty()?"":names.get(random.nextInt(names.size()));
      switch(names.isEmpty()?1:random.nextInt(7)){
        case 0 -> object.remove(name);
        case 1 -> object.set(random.nextBoolean()?"unexpected":TEXTS.get(random.nextInt(TEXTS.size())),scalar(random));
        case 2 -> object.set(name+(random.nextBoolean()?"X":" "),object.remove(name));
        case 3 -> object.set(name,scalar(random));
        case 4 -> object.set(name,edited(object.get(name),random));
        case 5 -> object.set(name,samples.values.get(random.nextInt(samples.values.size())).deepCopy());
        default -> {
          // The same members in another order: valid, but the first violation can be another one.
          var member=object.remove(name);
          object.set(name,member);
          if(random.nextBoolean())object.set(names.getFirst(),scalar(random));
        }
      }
    }else{
      var array=(ArrayNode)places.stream().filter(JsonNode::isArray).skip(random.nextInt((int)places.stream()
          .filter(JsonNode::isArray).count())).findFirst().orElseThrow();
      switch(random.nextInt(5)){
        case 0 -> array.removeAll();
        case 1 -> {if(!array.isEmpty())array.add(array.get(random.nextInt(array.size())).deepCopy());}
        case 2 -> array.add(scalar(random));
        case 3 -> {if(!array.isEmpty())array.set(random.nextInt(array.size()),scalar(random));}
        default -> {if(!array.isEmpty())array.remove(random.nextInt(array.size()));}
      }
    }
    return value;
  }
  private static JsonNode edited(JsonNode node,Random random){
    if(!node.isTextual())return scalar(random);
    String text=node.textValue();
    return NODES.textNode(switch(random.nextInt(7)){
      case 0 -> text+"\n";
      case 1 -> text+"x".repeat(1<<random.nextInt(13));
      case 2 -> text.isEmpty()?"":text.substring(1);
      case 3 -> " "+text;
      case 4 -> text.toUpperCase(Locale.ROOT);
      case 5 -> text+"𝒳";
      default -> text.replace('0','9');
    });
  }

  /** Some patterns go deeper with every character. Where the stack ends is not part of the answer. */
  @Test @Timeout(900) void everyContractAnswersAsBefore()throws Exception{
    var failure=new java.util.concurrent.atomic.AtomicReference<Throwable>();
    var thread=new Thread(null,()->{
      try{compareContracts();}catch(Throwable thrown){failure.set(thrown);}
    },"contracts",512L<<20);
    thread.start();
    thread.join();
    if(failure.get()!=null)throw new AssertionError(failure.get());
  }
  private static void compareContracts()throws IOException{
    var samples=new Samples();
    var random=new Random(480);
    var inventor=new Inventor(random,samples);
    var total=new Tally();
    var never=new ArrayList<String>();
    int contracts=0;
    for(var contract:contracts()){
      contracts++;
      var valid=new ArrayList<JsonNode>();
      var tally=new Tally();
      // The value of one contract is, for the others, a value with many violations at once.
      for(var value:samples.values)if(contract.compare(value,tally)==null && valid.size()<40)valid.add(value);
      for(int i=0;i<200;i++){
        var value=inventor.value(contract.schema,contract.root,0);
        if(contract.compare(value,tally)==null && valid.size()<80)valid.add(value);
      }
      for(String text:TEXTS)contract.compare(NODES.textNode(text),tally);
      for(int i=0;i<30;i++)contract.compare(scalar(random),tally);
      if(valid.isEmpty())never.add(contract.name);
      for(int i=0;i<400 && !valid.isEmpty();i++){
        var value=valid.get(random.nextInt(valid.size()));
        contract.compare(value,tally);
        for(int changes=random.nextInt(3);changes>=0;changes--)value=altered(value,random,samples);
        contract.compare(value,tally);
      }
      total.valid+=tally.valid;
      total.refused+=tally.refused;
      total.answers.addAll(tally.answers);
    }
    System.out.println("CONTRACTS "+contracts+" samples="+samples.values.size()+" "+total+" neverValid="+never);
    assertTrue(total.valid>50_000 && total.refused>50_000,total::toString);
    // The others need parts that agree with each other, and no fixture has them. Their refusals are compared all the same.
    assertTrue(never.size()*20<contracts,never::toString);
  }

  /** Small schemas with every keyword, also in the combinations that no contract has today. */
  private static final class Schemas {
    private static final List<String> NAMES=List.of("a","b","c","ab");
    private static final List<String> TYPES=List.of("object","array","string","number","integer","boolean","null","unknown");
    private final Random random;
    Schemas(Random random){this.random=random;}
    private boolean one(int in){return random.nextInt(in)==0;}
    private <T> T of(List<T> values){return values.get(random.nextInt(values.size()));}
    /** @param from the first definition that can be named here: a reference that consumes no value only goes forward */
    JsonNode schema(int depth,int from,boolean extended){
      if(one(12))return NODES.booleanNode(!one(3));
      var schema=NODES.objectNode();
      if(extended && one(10))schema.set("not",schema(depth+1,from,extended));
      if(one(6) && from<3 || one(30)){
        schema.put("$ref",one(8)?"#/$defs/absent":one(8)?"absent.json":one(4)?"other.json":from<3?"#/$defs/d"+(from+random.nextInt(3-from)):"absent.json");
        if(one(2))return schema;
      }
      if(depth<4)for(String k:List.of("oneOf","anyOf","allOf"))if(one(9)){
        var options=schema.putArray(k);
        for(int i=random.nextInt(3);i>=0;i--)options.add(schema(depth+1,from,extended));
      }
      if(one(2)){
        if(one(3))schema.putArray("type").add(of(TYPES)).add(of(TYPES));
        else schema.put("type",of(TYPES));
      }
      if(one(12))schema.set("const",value(2));
      if(one(9))schema.putArray("enum").add(value(3)).add(value(3)).add(value(2));
      if(one(8))schema.put("minLength",random.nextInt(3));
      if(one(8))schema.put("maxLength",random.nextInt(3));
      if(one(8))schema.put("pattern",of(List.of("^a","^[ab]+$","b$","^$")));
      if(one(12))schema.put("format",of(List.of("date-time","date","ouf-source-url","uri")));
      if(one(8))schema.set("minimum",of(List.<JsonNode>of(NODES.numberNode(0),NODES.numberNode(1L),NODES.numberNode(0.5))));
      if(one(8))schema.set("maximum",of(List.<JsonNode>of(NODES.numberNode(0),NODES.numberNode(1L),NODES.numberNode(0.5))));
      if(one(8))schema.put("minProperties",random.nextInt(3));
      if(one(8))schema.put("maxProperties",random.nextInt(3));
      if(one(4))schema.putArray("required").add(of(NAMES)).add(of(NAMES));
      if(one(8))schema.putObject("dependentRequired").putArray(of(NAMES)).add(of(NAMES));
      if(one(8))schema.putArray("items");
      if(one(8))schema.put("minItems",random.nextInt(3));
      if(one(8))schema.put("maxItems",random.nextInt(3));
      if(one(6))schema.put("uniqueItems",!one(4));
      if(depth<4){
        if(one(2)){
          var properties=schema.putObject("properties");
          for(int i=random.nextInt(3);i>=0;i--)properties.set(of(NAMES),schema(depth+1,0,extended));
        }
        if(one(8))schema.putObject("patternProperties").set(of(List.of("^a","b$")),schema(depth+1,0,extended));
        if(one(8))schema.set("propertyNames",schema(depth+1,from,extended));
        if(one(3))schema.set("additionalProperties",one(2)?NODES.booleanNode(one(3)):schema(depth+1,0,extended));
        if(one(4))schema.set("items",schema(depth+1,0,extended));
        if(one(8))schema.set("contains",schema(depth+1,0,extended));
        if(one(7)){
          schema.set("if",schema(depth+1,from,extended));
          if(!one(3))schema.set("then",schema(depth+1,from,extended));
          if(!one(3))schema.set("else",schema(depth+1,from,extended));
        }
      }
      return schema;
    }
    JsonNode value(int depth){
      if(depth>=4 || one(3))return switch(random.nextInt(9)){
        case 0 -> NODES.nullNode();
        case 1 -> NODES.booleanNode(one(2));
        case 2 -> NODES.numberNode(random.nextInt(3)-1);
        case 3 -> NODES.numberNode((long)random.nextInt(3)-1);
        case 4 -> NODES.numberNode((random.nextInt(5)-2)/2.0);
        case 5 -> NODES.textNode(of(List.of("2026-01-01","2026-01-01T00:00:00Z","https://example.org/","𝒳𝒳")));
        default -> NODES.textNode(of(List.of("","a","b","ab","abc")));
      };
      if(one(3)){
        var array=NODES.arrayNode();
        for(int i=random.nextInt(4);i>0;i--)array.add(value(depth+1));
        return array;
      }
      var object=NODES.objectNode();
      for(int i=random.nextInt(4);i>0;i--)object.set(of(NAMES),value(depth+1));
      return object;
    }
  }

  @Test @Timeout(600) void everyKeywordAnswersAsBeforeInEveryDialect(){
    var folders=Map.of(Dialect.BASE,"/contracts/fuzz/",Dialect.EXTENDED,"/ondata2/",Dialect.CODELIST,"/contracts/ouf.codelist.v1/");
    folders.forEach((dialect,folder)->{
      var random=new Random(480+dialect.ordinal());
      var schemas=new Schemas(random);
      var tally=new Tally();
      for(int round=0;round<6000;round++){
        boolean extended=dialect.extended();
        var root=(ObjectNode)NODES.objectNode().set("$defs",NODES.objectNode());
        for(int d=2;d>=0;d--)root.withObject("/$defs").set("d"+d,schemas.schema(0,d+1,extended));
        // The other document is reached without consuming a value, so it must not come back.
        var other=(ObjectNode)NODES.objectNode().put("type",random.nextBoolean()?"object":"string");
        other.putArray("required").add("a");
        InterpretedContractValidator.SCHEMAS.put(folder+"root.json",root);
        InterpretedContractValidator.SCHEMAS.put(folder+"other.json",other);
        var compiled=new CompiledSchema(root,dialect,name->{
          if(!name.equals("other.json"))throw new IOException("missing");
          return new CompiledSchema(other,dialect,n->{throw new IOException("missing");});
        });
        for(int i=0;i<20;i++){
          var value=schemas.value(0);
          String name="d"+random.nextInt(3);
          String expected=answer(()->INTERPRETED.validateDefinition(folder+"root.json",name,value));
          String actual=answer(()->{
            var wrong=compiled.validate(name,value);
            if(wrong!=null)throw new FrozenContractValidator.ContractViolation(
                wrong.unavailable()?"ING_CONTRACT_REF_UNAVAILABLE":"ING_CONTRACT_INVALID",List.of("$"+wrong.path()));
          });
          if(!Objects.equals(expected,actual))fail(dialect+" "+name+"\nexpected "+expected+"\nactual   "+actual
              +"\nvalue    "+value+"\nschema   "+root);
          tally.add(expected);
        }
      }
      InterpretedContractValidator.SCHEMAS.remove(folder+"root.json");
      InterpretedContractValidator.SCHEMAS.remove(folder+"other.json");
      System.out.println("KEYWORDS "+dialect+" "+tally);
      assertTrue(tally.valid>10_000 && tally.refused>10_000 && tally.answers.size()>50,tally::toString);
      assertTrue(tally.answers.stream().anyMatch(a->a!=null && a.contains("REF_UNAVAILABLE")));
    });
  }

  /** A tree is used without a copy only when the copy would be equal. */
  @Test void theClassesOfNumbersAndTheSpecialNodesCountAsBefore(){
    var special=new ArrayList<JsonNode>(List.of(NODES.numberNode((short)1),NODES.numberNode(1),NODES.numberNode(1L),
        NODES.numberNode(BigInteger.ONE),NODES.numberNode(1.0),NODES.numberNode(1.0f),NODES.numberNode(new BigDecimal("1.00")),
        NODES.numberNode(new BigDecimal("1E+2")),NODES.numberNode(Double.NaN),NODES.numberNode(Double.POSITIVE_INFINITY),
        NODES.pojoNode("text"),NODES.pojoNode(1),NODES.pojoNode(Map.of("a",1)),NODES.pojoNode(null),NODES.pojoNode(NODES.numberNode(1)),
        NODES.rawValueNode(new com.fasterxml.jackson.databind.util.RawValue("1")),NODES.binaryNode(new byte[]{1,2}),
        MissingNode.getInstance(),NODES.nullNode(),NODES.textNode("1"),NODES.booleanNode(true)));
    var nested=new ArrayList<JsonNode>();
    for(var node:special){
      nested.add(NODES.arrayNode().add(node));
      nested.add(NODES.arrayNode().add(1).add(node));
      nested.add(NODES.objectNode().set("a",node));
    }
    special.addAll(nested);
    var options=NODES.arrayNode();
    // Each verdict says which class the value has after the conversion.
    for(var value:List.of(NODES.numberNode(1),NODES.numberNode(1L),NODES.numberNode(BigInteger.ONE),NODES.numberNode(1.0),
        NODES.numberNode(1.0f),NODES.numberNode(BigDecimal.ONE),NODES.nullNode(),NODES.textNode("1"),NODES.booleanNode(true),
        NODES.binaryNode(new byte[]{1,2}),NODES.arrayNode())){
      for(var place:List.of(value,NODES.arrayNode().add(value),NODES.objectNode().set("a",value)))
        options.add(NODES.objectNode().set("const",place));
    }
    for(String type:List.of("integer","number","string","object","array","null","boolean"))options.addObject().put("type",type);
    options.addObject().put("minimum",1);
    options.addObject().put("uniqueItems",true);
    options.addObject().putObject("properties").putObject("a").put("minimum",1).put("type","number");
    options.addObject().putArray("required").add("a");
    var mappers=List.of(new ObjectMapper(),LotJson.JSON,
        JsonMapper.builder().enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS).build(),
        JsonMapper.builder().enable(DeserializationFeature.USE_LONG_FOR_INTS).build(),
        JsonMapper.builder().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).build(),
        JsonMapper.builder().disable(com.fasterxml.jackson.databind.cfg.JsonNodeFeature.WRITE_NULL_PROPERTIES).build(),
        JsonMapper.builder().enable(com.fasterxml.jackson.databind.cfg.JsonNodeFeature.WRITE_PROPERTIES_SORTED).build());
    int accepted=0,refused=0;
    for(int i=0;i<options.size();i++){
      String resource="/ondata2/class-"+i+".json";
      InterpretedContractValidator.SCHEMAS.put(resource,options.get(i));
      for(var mapper:mappers){
        var interpreted=new InterpretedContractValidator(mapper);
        var validator=new FrozenContractValidator(mapper);
        var compiled=new CompiledSchema(options.get(i),Dialect.EXTENDED,n->{throw new IOException("missing");});
        for(var value:special){
          String expected=answer(()->interpreted.validate(resource,value));
          String actual=answer(()->{
            var wrong=compiled.validate(validator.tree(value));
            if(wrong!=null)throw new FrozenContractValidator.ContractViolation("ING_CONTRACT_INVALID",List.of("$"+wrong.path()));
          });
          assertEquals(expected,actual,()->resource+" "+value.getClass()+" "+value);
          if(expected==null)accepted++;else refused++;
        }
      }
      InterpretedContractValidator.SCHEMAS.remove(resource);
    }
    System.out.println("CLASSES valid="+accepted+" refused="+refused);
    var converted=JSON.<JsonNode>valueToTree(NODES.numberNode((short)1));
    assertEquals(converted,COMPILED.tree(NODES.numberNode((short)1)));
    var plain=NODES.objectNode().put("a",1).put("b",1L).put("c","x");
    assertSame(plain,COMPILED.tree(plain));
  }

  @Test void theSameTextsAreInstants(){
    var random=new Random(480);
    var compiled=new CompiledSchema(NODES.objectNode().put("format","date-time"),Dialect.BASE,n->{throw new IOException("missing");});
    int valid=0,refused=0;
    for(int i=0;i<200_000;i++){
      var text=new StringBuilder("%04d-%02d-%02dT%02d:%02d:%02d".formatted(random.nextInt(10_000),random.nextInt(14),random.nextInt(33),
          random.nextInt(26),random.nextInt(62),random.nextInt(62)));
      if(random.nextBoolean())text.append('.').append("0123456789012".substring(random.nextInt(3),3+random.nextInt(10)));
      text.append(List.of("Z","Z","Z","z","","+01:00","ZZ").get(random.nextInt(7)));
      if(random.nextInt(4)==0)text.setCharAt(random.nextInt(text.length()),"0123456789-:TZ. /\u0660".charAt(random.nextInt(18)));
      boolean expected;
      try{
        java.time.OffsetDateTime.parse(text);
        expected=true;
      }catch(java.time.format.DateTimeParseException invalid){expected=false;}
      assertEquals(expected,compiled.validate(NODES.textNode(text.toString()))==null,text::toString);
      if(expected)valid++;else refused++;
    }
    assertTrue(valid>10_000 && refused>10_000);
  }

  @Test void aDeepValueIsReadAsBefore()throws Exception{
    var contract=contracts().stream().filter(c->c.name.equals("/contracts/rc3/canonical-data-envelope-v1.json")).findFirst().orElseThrow();
    for(int depth:List.of(10,500,999,1001,1500)){
      JsonNode deep=NODES.textNode("x");
      for(int i=0;i<depth;i++)deep=i%2==0?NODES.arrayNode().add(deep):NODES.objectNode().set("a",deep);
      contract.compare(deep,new Tally());
      contract.compare(NODES.objectNode().set("payload",deep),new Tally());
    }
  }

  @Test void schemasOutsideThePackageAnswerAsBefore()throws Exception{
    var samples=new Samples();
    var tally=new Tally();
    for(var file:files("contracts/rc3"))for(var value:samples.values)if(value.size()>3){
      String expected=answer(()->INTERPRETED.validate(file,value));
      assertEquals(expected,answer(()->COMPILED.validate(file,value)),()->file+" "+value);
      tally.add(expected);
    }
    System.out.println("FILES "+tally);
    assertTrue(tally.valid>0 && tally.refused>0);
    for(String missing:List.of("contracts/rc3/absent.json","absent.json"))
      assertEquals(answer(()->INTERPRETED.validate(Path.of(missing),Map.of())),answer(()->COMPILED.validate(Path.of(missing),Map.of())));
  }

  @Test void whatIsMissingIsReportedAsBefore(){
    var value=NODES.objectNode();
    assertEquals(answer(()->INTERPRETED.validate("/contracts/absent.json",value)),answer(()->COMPILED.validate("/contracts/absent.json",value)));
    assertEquals(answer(()->INTERPRETED.validateDefinition("/contracts/absent.json","a",value)),
        answer(()->COMPILED.validateDefinition("/contracts/absent.json","a",value)));
    String responses="/contracts/ouf.lot-bulk.v1/responses.schema.json";
    assertEquals(answer(()->INTERPRETED.validateDefinition(responses,"absent",value)),
        answer(()->COMPILED.validateDefinition(responses,"absent",value)));
    assertEquals(answer(()->INTERPRETED.validateDefinition("/contracts/rc3/job-status-v1.json","absent",value)),
        answer(()->COMPILED.validateDefinition("/contracts/rc3/job-status-v1.json","absent",value)));
  }

  /** The grammar of the paths as the contract writes it, alone in a schema. */
  private static CompiledSchema path()throws IOException{
    var node=JSON.readTree(Path.of("contracts/ouf.codelist-exchange.v1/exchange.schema.json").toFile())
        .at("/$defs/bundle/$defs/node/properties/portion");
    assertTrue(node.has("pattern"));
    var root=NODES.objectNode();
    root.putObject("$defs").set("path",node);
    return new CompiledSchema(root,Dialect.BASE,n->{throw new IOException("missing");});
  }
  @Test void aLongPathIsReadLikeAShortOne()throws Exception{
    var schema=path();
    for(String path:List.of("/"+"a".repeat(200_000),"/a~1b".repeat(50_000),"/".repeat(200_000))){
      assertNull(schema.validate("path",NODES.textNode(path)));
      assertNotNull(schema.validate("path",NODES.textNode(path+"~2")));
    }
  }
  @Test void theGrammarOfThePathsIsTheOneOfTheContract()throws Exception{
    var schema=path();
    var published=Pattern.compile("^(?:/(?:[^~/]|~[01])*)*$");
    var texts=new ArrayList<>(List.of(""));
    int accepted=0;
    for(int length=1,start=0;length<=6;length++){
      int end=texts.size();
      for(int i=start;i<end;i++)for(char c:"/~02a\n".toCharArray())texts.add(texts.get(i)+c);
      start=end;
    }
    assertTrue(texts.size()>50_000);
    for(String text:texts){
      boolean expected=published.matcher(text).find();
      if(expected)accepted++;
      assertEquals(expected,schema.validate("path",NODES.textNode(text))==null,text);
    }
    assertTrue(accepted>1_000);
  }

  /** The first values of a new process arrive on many threads, when nothing is compiled yet. */
  @Test void manyThreadsCompileTheSameSchema()throws Exception{
    var samples=new Samples();
    var expected=new ArrayList<String>();
    var contract=contracts().stream().filter(c->c.name.equals("exchange v3#preflight")).findFirst().orElseThrow();
    for(var value:samples.values)expected.add(answer(()->INTERPRETED.exchange(contract.root,"preflight",value)));
    for(int round=0;round<20;round++){
      var fresh=new CompiledSchema(contract.root,Dialect.CODELIST,n->{throw new IOException("missing");});
      var start=new java.util.concurrent.CountDownLatch(1);
      try(var pool=java.util.concurrent.Executors.newFixedThreadPool(8)){
        var futures=new ArrayList<java.util.concurrent.Future<?>>();
        for(int t=0;t<8;t++)futures.add(pool.submit(()->{
          start.await();
          for(int i=0;i<samples.values.size();i++){
            var wrong=fresh.validate("preflight",samples.values.get(i));
            String actual=wrong==null?null:"ING_CONTRACT_INVALID ING_CONTRACT_INVALID [$"+wrong.path()+"]";
            assertEquals(expected.get(i),actual);
          }
          return null;
        }));
        start.countDown();
        for(var future:futures)future.get();
      }
    }
  }
}
