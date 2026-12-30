package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import it.comune.trieste.ouf.ingestion.CompiledSchema.Dialect;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

/** Small fail-closed validator for the JSON-Schema keywords used by the frozen rc3 contracts. */
@Component
public final class FrozenContractValidator {
  private static final String CODELIST="/contracts/ouf.codelist.v1/",EXCHANGE="/contracts/ouf.codelist-exchange.v1/",
      EXTENDED="/ondata2/",BULK="/contracts/ouf.lot-bulk.v1/";
  // A packaged schema never changes and the validator never modifies it. A lot validates hundreds of thousands of elements.
  private static final Map<String,CompiledSchema> PACKAGED=new ConcurrentHashMap<>();
  // The schemas that a class of this module keeps for its whole life. They are few, and never modified.
  private static final Map<Kept,CompiledSchema> KEPT=new ConcurrentHashMap<>();
  private record Kept(JsonNode schema,String folder){
    @Override public boolean equals(Object other){return other instanceof Kept k && k.schema==schema && k.folder.equals(folder);}
    @Override public int hashCode(){return System.identityHashCode(schema);}
  }

  private final ObjectMapper json;
  private volatile Boolean faithful;
  public FrozenContractValidator(ObjectMapper json){this.json=json;}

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

  /** @param schema a constant of its class: its rules are kept as long as the application */
  void exchange(JsonNode schema,String name,JsonNode value){
    verify(kept(schema,EXCHANGE).validate(name,value));
  }
  /** A definition of a schema that refers only to itself. The schema is a constant of its class. */
  void document(JsonNode schema,String name,JsonNode value){
    verify(kept(schema,BULK).validate(name,value));
  }
  void validateDefinition(String resource,String name,JsonNode value){
    verify(schema(resource).validate(name,value));
  }
  public void validate(String classpathResource,Object value){
    var schema=schema(classpathResource);
    verify(schema.validate(tree(value)));
  }
  /** A schema outside the package can change: it is read every time. */
  public void validate(Path schemaPath,Object value){
    CompiledSchema schema;
    try{schema=file(json,schemaPath);}
    catch(IOException e){throw new ContractViolation("ING_CONTRACT_SCHEMA_UNAVAILABLE",List.of("$"));}
    verify(schema.validate(tree(value)));
  }

  /**
   * The value as the mapper would write and read it. Texts, whole numbers, booleans and nulls come back equal, so a
   * tree made only of these is used as it is. The others can change class, and with it the equality with an enum.
   */
  JsonNode tree(Object value){
    return value instanceof JsonNode node && plain(node) && faithful()?node:json.valueToTree(value);
  }
  private static boolean plain(JsonNode node){
    return switch(node.getNodeType()){
      case STRING,BOOLEAN,NULL -> true;
      case NUMBER -> node.isInt() || node.isLong();
      case OBJECT,ARRAY -> {
        for(var child:node)if(!plain(child))yield false;
        yield true;
      }
      default -> false;
    };
  }
  /** A mapper can be configured to drop, reorder or widen even these values. */
  private boolean faithful(){
    var known=faithful;
    if(known==null){
      var factory=JsonNodeFactory.instance;
      var sample=factory.objectNode().put("text","").put("int",1).put("long",1L).put("boolean",true).putNull("absent");
      sample.putArray("empty");
      sample.putObject("object");
      JsonNode same=json.valueToTree(sample);
      faithful=known=same.equals(sample) && same.toString().equals(sample.toString());
    }
    return known;
  }

  private static void verify(CompiledSchema.Violation wrong){
    if(wrong!=null)throw new ContractViolation(wrong.unavailable()?"ING_CONTRACT_REF_UNAVAILABLE":"ING_CONTRACT_INVALID",
        List.of("$"+wrong.path()));
  }
  private CompiledSchema schema(String resource){
    try{return packaged(json,resource);}
    catch(IOException e){throw new ContractViolation("ING_CONTRACT_SCHEMA_UNAVAILABLE",List.of("$"));}
  }
  private static CompiledSchema packaged(ObjectMapper json,String resource)throws IOException{
    var known=PACKAGED.get(resource);
    if(known!=null)return known;
    try(InputStream in=FrozenContractValidator.class.getResourceAsStream(resource)){
      if(in==null)throw new IOException("missing");
      var read=compiled(json,json.readTree(in),resource.substring(0,resource.lastIndexOf('/')+1));
      PACKAGED.put(resource,read);
      return read;
    }
  }
  private CompiledSchema kept(JsonNode schema,String folder){
    var key=new Kept(schema,folder);
    var known=KEPT.get(key);
    if(known==null)KEPT.put(key,known=compiled(json,schema,folder));
    return known;
  }
  /** @param folder decides the keywords in use, and is where the documents named by the references are */
  private static CompiledSchema compiled(ObjectMapper json,JsonNode schema,String folder){
    var dialect=switch(folder){
      case CODELIST,EXCHANGE -> Dialect.CODELIST;
      case EXTENDED -> Dialect.EXTENDED;
      default -> Dialect.BASE;
    };
    return new CompiledSchema(schema,dialect,reference->packaged(json,normalizeResource(folder+reference)));
  }
  private static CompiledSchema file(ObjectMapper json,Path path)throws IOException{
    var folder=path.getParent();
    return new CompiledSchema(json.readTree(path.toFile()),Dialect.BASE,reference->{
      if(folder==null)throw new IOException("missing");
      return file(json,folder.resolve(reference).normalize());
    });
  }
  private static String normalizeResource(String resource){Deque<String> parts=new ArrayDeque<>();for(String part:resource.split("/")){if(part.isEmpty()||".".equals(part))continue;if("..".equals(part)){if(!parts.isEmpty())parts.removeLast();}else parts.addLast(part);}return "/"+String.join("/",parts);}

  public static final class ContractViolation extends RuntimeException {
    private final String safeCode;private final List<String> paths;
    public ContractViolation(String safeCode,List<String> paths){super(safeCode);this.safeCode=safeCode;this.paths=List.copyOf(paths);}
    public String safeCode(){return safeCode;}public List<String> paths(){return paths;}
  }
}
