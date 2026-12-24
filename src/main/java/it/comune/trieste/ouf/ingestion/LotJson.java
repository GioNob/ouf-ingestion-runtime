package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;

/** H is over the JSON value. Never pass an instance number through binary64. */
final class LotJson {
  private LotJson() {}
  static final ObjectMapper JSON = new ObjectMapper()
      .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
      .disable(JsonParser.Feature.INCLUDE_SOURCE_IN_LOCATION)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
  static final FrozenContractValidator CONTRACTS = new FrozenContractValidator(JSON);
  static JsonNode parse(byte[] bytes) {
    try {
      JsonNode n = JSON.readTree(bytes);
      canonical(n);
      return n;
    } catch(IOException bad){ throw invalid(); }
  }
  static IllegalArgumentException invalid(){ return new IllegalArgumentException("ING_MAPPING_BUNDLE_INVALID"); }
  static void require(boolean valid){ if(!valid)throw invalid(); }
  static ObjectNode obj(){return JSON.createObjectNode();}
  static ArrayNode arr(){return JSON.createArrayNode();}
  /** A new object with the same children, for content that is not modified below the first level. */
  static ObjectNode shallow(JsonNode object){
    var copy=obj();
    copy.setAll((ObjectNode)object);
    return copy;
  }
  static String str(JsonNode n,String key) {
    String value=n.path(key).textValue();
    require(value!=null && !value.isBlank());
    return value;
  }
  static boolean has(JsonNode array,JsonNode item){
    for(var n:array)if(n.equals(item))return true;
    return false;
  }
  static ObjectNode without(JsonNode node,String key){
    ObjectNode copy=node.deepCopy();
    copy.remove(key);
    return copy;
  }
  static byte[] canonical(JsonNode n){
    var out=new StringBuilder();
    append(n,out);
    return out.toString().getBytes(StandardCharsets.UTF_8);
  }
  static String h(JsonNode n){return digest(canonical(n));}
  static String digest(byte[] bytes){
    try{return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));}
    catch(NoSuchAlgorithmException impossible){throw new IllegalStateException(impossible);}
  }
  private static void append(JsonNode n,StringBuilder out){
    if(n.isObject()){
      var keys=new TreeSet<String>();
      n.fieldNames().forEachRemaining(keys::add);
      out.append('{');
      boolean first=true;
      for(String key:keys){
        if(!first)out.append(',');
        first=false;
        VerticalCanonicalJson.string(key,out);
        out.append(':');
        append(n.get(key),out);
      }
      out.append('}');
    }else if(n.isArray()){
      out.append('[');
      for(int i=0;i<n.size();i++){if(i>0)out.append(',');append(n.get(i),out);}
      out.append(']');
    }else if(n.isTextual())VerticalCanonicalJson.string(n.textValue(),out);
    else if(n.isIntegralNumber() && n.bigIntegerValue().abs().bitLength()<=53)out.append(n.asText());
    else if(n.isNull() || n.isBoolean())out.append(n.asText());
    else throw invalid();
  }
}
