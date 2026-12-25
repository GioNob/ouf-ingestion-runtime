package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.*;
import java.time.OffsetDateTime;
import java.util.*;

/**
 * The validator as it was before the schemas were compiled, kept as the oracle of {@link CompiledSchemaTest}. It reads
 * each keyword again for every value. Do not correct or speed up this copy: what it answers is the frozen behaviour.
 */
final class InterpretedContractValidator {
  // The patterns come only from the packaged schemas, never from data. A national list applies them to 35,000 entries.
  private static final Map<String,java.util.regex.Pattern> PATTERNS=new java.util.concurrent.ConcurrentHashMap<>();
  private static final Map<String,com.fasterxml.jackson.core.JsonPointer> POINTERS=new java.util.concurrent.ConcurrentHashMap<>();
  // A packaged schema never changes and the validator never modifies it. A lot validates hundreds of thousands of elements.
  static final Map<String,JsonNode> SCHEMAS=new java.util.concurrent.ConcurrentHashMap<>();
  private JsonNode schema(String resource)throws IOException{
    var known=SCHEMAS.get(resource);
    if(known!=null)return known;
    try(InputStream in=getClass().getResourceAsStream(resource)){
      if(in==null)throw new IOException("missing");
      var read=json.readTree(in);
      SCHEMAS.put(resource,read);
      return read;
    }
  }
  private static java.util.regex.Pattern pattern(String text){
    return PATTERNS.computeIfAbsent(text,java.util.regex.Pattern::compile);
  }

  private final ObjectMapper json;
  InterpretedContractValidator(ObjectMapper json){this.json=json;}

  /** Valida il JSON originale, prima che eventuali chiavi duplicate vengano perse. */
  public void validateJson(String classpathResource,String value){
    JsonNode node;
    try {
      node=json.readerFor(JsonNode.class).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(value);
    } catch (IOException invalid) {
      throw new ContractViolation("ING_CONTRACT_INVALID",List.of("$"));
    }
    validate(classpathResource,node);
  }

  private record SchemaDocument(JsonNode root,Path base,String resourceBase){}

  void exchange(JsonNode schema,String name,JsonNode value){
    verify(schema.required("$defs").required(name),value,new SchemaDocument(schema,null,"/contracts/ouf.codelist-exchange.v1/"));
  }
  /** A definition of a schema that refers only to itself. */
  void document(JsonNode schema,String name,JsonNode value){
    verify(schema.required("$defs").required(name),value,new SchemaDocument(schema,null,"/contracts/ouf.lot-bulk.v1/"));
  }
  private static boolean codelist(SchemaDocument document){
    return "/contracts/ouf.codelist.v1/".equals(document.resourceBase())
        || "/contracts/ouf.codelist-exchange.v1/".equals(document.resourceBase());
  }
  void validateDefinition(String resource,String name,JsonNode value){
    try{
      JsonNode schema=schema(resource);
      verify(schema.required("$defs").required(name),value,
          new SchemaDocument(schema,null,resource.substring(0,resource.lastIndexOf('/')+1)));
    }catch(IOException e){throw new ContractViolation("ING_CONTRACT_SCHEMA_UNAVAILABLE",List.of("$"));}
  }

  public void validate(Path schemaPath,Object value){
    try{
      JsonNode schema=json.readTree(schemaPath.toFile());
      verify(schema,json.valueToTree(value),new SchemaDocument(schema,schemaPath.getParent(),null));
    }
    catch(IOException e){throw new ContractViolation("ING_CONTRACT_SCHEMA_UNAVAILABLE",List.of("$"));}
  }
  public void validate(String classpathResource,Object value){
    try{
      JsonNode schema=schema(classpathResource);
      verify(schema,json.valueToTree(value),new SchemaDocument(schema,null,classpathResource.substring(0,classpathResource.lastIndexOf('/')+1)));
    }catch(IOException e){throw new ContractViolation("ING_CONTRACT_SCHEMA_UNAVAILABLE",List.of("$"));}
  }

  private void verify(JsonNode schema,JsonNode value,SchemaDocument document){
    try{validateNode(schema,value,"$",document);}
    catch(ContractViolation e){throw e.traced();}
  }

  private void validateNode(JsonNode schema,JsonNode value,String path,SchemaDocument document){
    boolean profile=codelist(document);
    boolean extended=profile || "/ondata2/".equals(document.resourceBase());
    if(extended && schema.isBoolean()){if(!schema.booleanValue())fail(path);return;}
    if(extended && schema.has("not")&&isValid(schema.get("not"),value,path,document))fail(path);
    if(schema.has("$ref")){
      String reference=schema.get("$ref").asText();
      if(reference.startsWith("#/")){
        JsonNode target=document.root().at(POINTERS.computeIfAbsent(reference,p->com.fasterxml.jackson.core.JsonPointer.compile(p.substring(1))));
        if(target.isMissingNode())throw new ContractViolation("ING_CONTRACT_REF_UNAVAILABLE",List.of(path));
        validateNode(target,value,path,document);
        return;
      }
      SchemaDocument target=referencedDocument(reference,path,document);
      validateNode(target.root(),value,path,target);
      return;
    }
    if(schema.has("oneOf")){
      int valid=0;for(JsonNode option:schema.get("oneOf"))try{validateNode(option,value,path,document);valid++;}catch(ContractViolation ignored){}
      if(valid!=1)fail(path);
      if(!extended)return;
    }
    if(schema.has("type")&&!matchesType(schema.get("type"),value))fail(path);
    if(schema.has("const")&&!schema.get("const").equals(value))fail(path);
    if(schema.has("enum")){boolean found=false;for(JsonNode item:schema.get("enum"))found|=item.equals(value);if(!found)fail(path);}
    if(value.isTextual()){
      String text=value.textValue();
      int length=text.codePointCount(0,text.length());
      if(schema.has("minLength")&&length<schema.get("minLength").intValue())fail(path);
      if(schema.has("maxLength")&&length>schema.get("maxLength").intValue())fail(path);
      if(schema.has("pattern")&&!pattern(schema.get("pattern").asText()).matcher(text).find())fail(path);
      switch(schema.path("format").asText()){
        case "date-time" -> {try{OffsetDateTime.parse(text);}catch(java.time.format.DateTimeParseException e){fail(path);}}
        case "date" -> {if(!RowProvenance.validDate(text))fail(path);}
        case "ouf-source-url" -> {if(!RowProvenance.validUrl(text))fail(path);}
        default -> { }
      }
    }
    if(value.isNumber()&&schema.has("minimum")&&value.decimalValue().compareTo(schema.get("minimum").decimalValue())<0)fail(path);
    if(extended && value.isNumber()&&schema.has("maximum")&&value.decimalValue().compareTo(schema.get("maximum").decimalValue())>0)fail(path);
    if(value.isObject())validateObject(schema,value,path,document);
    if(value.isArray())validateArray(schema,value,path,document);
    apply(schema.get("allOf"),value,path,document);
    if(schema.has("if")&&isValid(schema.get("if"),value,path,document)&&schema.has("then"))validateNode(schema.get("then"),value,path,document);
    if(schema.has("else") && profile && !isValid(schema.required("if"),value,path,document))
      validateNode(schema.get("else"),value,path,document);
    if(schema.has("anyOf")){boolean valid=false;for(JsonNode option:schema.get("anyOf"))valid|=isValid(option,value,path,document);if(!valid)fail(path);}
  }
  private SchemaDocument referencedDocument(String reference,String path,SchemaDocument document){
    try{
      if(document.base()!=null){
        Path ref=document.base().resolve(reference).normalize();
        return new SchemaDocument(json.readTree(ref.toFile()),ref.getParent(),null);
      }
      String ref=normalizeResource(document.resourceBase()+reference);
      return new SchemaDocument(schema(ref),null,ref.substring(0,ref.lastIndexOf('/')+1));
    }catch(IOException ignored){ /* La posizione riportata contiene solo il percorso previsto dallo schema. */ }
    throw new ContractViolation("ING_CONTRACT_REF_UNAVAILABLE",List.of(path));
  }

  private void validateObject(JsonNode schema,JsonNode value,String path,SchemaDocument document){
    if(schema.has("minProperties")&&value.size()<schema.get("minProperties").intValue())fail(path);
    if(schema.has("required"))for(JsonNode required:schema.get("required"))if(!value.has(required.asText()))fail(path+"."+required.asText());
    if(codelist(document)){
      if(schema.has("maxProperties") && value.size()>schema.path("maxProperties").asInt())fail(path);
      schema.path("dependentRequired").fields().forEachRemaining(e->{
        if(value.has(e.getKey()))for(var key:e.getValue())if(!value.has(key.asText()))fail(path);
      });
      value.fields().forEachRemaining(e->{
        if(schema.has("propertyNames"))validateNode(schema.get("propertyNames"),json.getNodeFactory().textNode(e.getKey()),path,document);
        boolean known=schema.path("properties").has(e.getKey());
        var patterns=schema.path("patternProperties").fields();
        while(patterns.hasNext()){
          var pattern=patterns.next();
          if(pattern(pattern.getKey()).matcher(e.getKey()).find()){
            known=true;
            validateNode(pattern.getValue(),e.getValue(),path+".*",document);
          }
        }
        if(!known && schema.has("additionalProperties"))validateNode(schema.get("additionalProperties"),e.getValue(),path,document);
      });
    }
    JsonNode properties=schema.get("properties");
    if(properties!=null){Iterator<String> names=properties.fieldNames();while(names.hasNext()){String n=names.next();if(value.has(n))validateNode(properties.get(n),value.get(n),path+"."+n,document);}}
    if(!codelist(document)&&schema.path("additionalProperties").isBoolean()&&!schema.get("additionalProperties").booleanValue()&&properties!=null){Iterator<String> names=value.fieldNames();while(names.hasNext()){String n=names.next();if(!properties.has(n))fail(path);}}
  }
  private void validateArray(JsonNode schema,JsonNode value,String path,SchemaDocument document){
    if(codelist(document)){
      if(schema.has("contains") && value.valueStream().noneMatch(n->isValid(schema.get("contains"),n,path,document)))fail(path);
      if(schema.has("maxItems") && value.size()>schema.get("maxItems").intValue())fail(path);
    }
    if("/ondata2/".equals(document.resourceBase())&&schema.has("maxItems")&&value.size()>schema.get("maxItems").intValue())fail(path);
    if(schema.has("minItems")&&value.size()<schema.get("minItems").intValue())fail(path);
    if(schema.path("uniqueItems").asBoolean(false)){Set<JsonNode> seen=new HashSet<>();for(JsonNode item:value)if(!seen.add(item))fail(path);}
    if(schema.has("items"))for(int i=0;i<value.size();i++)validateNode(schema.get("items"),value.get(i),path+'['+String.valueOf(i)+']',document);
  }
  private void apply(JsonNode alternatives,JsonNode value,String path,SchemaDocument document){if(alternatives!=null)for(JsonNode item:alternatives)validateNode(item,value,path,document);}
  private boolean isValid(JsonNode schema,JsonNode value,String path,SchemaDocument document){try{validateNode(schema,value,path,document);return true;}catch(ContractViolation e){return false;}}
  private static String normalizeResource(String resource){Deque<String> parts=new ArrayDeque<>();for(String part:resource.split("/")){if(part.isEmpty()||".".equals(part))continue;if("..".equals(part)){if(!parts.isEmpty())parts.removeLast();}else parts.addLast(part);}return "/"+String.join("/",parts);}
  private boolean matchesType(JsonNode type,JsonNode v){if(type.isArray()){for(JsonNode t:type)if(matches(t.asText(),v))return true;return false;}return matches(type.asText(),v);}
  private boolean matches(String t,JsonNode v){return switch(t){case "object"->v.isObject();case "array"->v.isArray();case "string"->v.isTextual();case "number"->v.isNumber();case "integer"->v.isIntegralNumber();case "boolean"->v.isBoolean();case "null"->v.isNull();default->false;};}
  // Most violations only answer no to one alternative of a schema. The trace, the costly part, belongs to those that leave.
  private static void fail(String path){throw new ContractViolation(List.of(path));}
  public static final class ContractViolation extends RuntimeException {
    private final String safeCode;private final List<String> paths;private boolean silent;
    private ContractViolation(List<String> paths){super("ING_CONTRACT_INVALID",null,false,false);safeCode="ING_CONTRACT_INVALID";this.paths=List.copyOf(paths);silent=true;}
    private ContractViolation traced(){return silent?new ContractViolation(safeCode,paths):this;}
    public ContractViolation(String safeCode,List<String> paths){super(safeCode);this.safeCode=safeCode;this.paths=List.copyOf(paths);}
    public String safeCode(){return safeCode;}public List<String> paths(){return paths;}
  }
}
