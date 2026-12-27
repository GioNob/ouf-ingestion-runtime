package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.IOException;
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
  static byte[] canonical(JsonNode n){return new CanonicalBytes().append(n).toByteArray();}
  static String h(JsonNode n){
    var written=new CanonicalBytes().append(n);
    var digest=DIGEST.get();
    written.update(digest);
    return hash(digest);
  }
  // ouf.tls-identity.v1 for client leaves from authenticated TLS sessions only.
  static String tlsIdentity(java.security.cert.X509Certificate leaf)throws java.security.cert.CertificateException{
    leaf.checkValidity();
    var uses=leaf.getExtendedKeyUsage();
    require(uses!=null && uses.contains("1.3.6.1.5.5.7.3.2"));
    String identity=null;
    var names=leaf.getSubjectAlternativeNames();
    if(names!=null)for(var name:names){
      if(!Integer.valueOf(6).equals(name.getFirst()))continue;
      String uri=(String)name.get(1);
      if(!uri.startsWith("spiffe://"))continue;
      require(identity==null && uri.matches("spiffe://[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?/ouf/[a-z0-9][a-z0-9-]{0,62}"));
      identity=uri;
    }
    return digest(identity==null?leaf.getEncoded():identity.getBytes(java.nio.charset.StandardCharsets.US_ASCII))
        .substring("sha256:".length());
  }
  static String digest(byte[] bytes){
    var digest=DIGEST.get();
    digest.update(bytes);
    return hash(digest);
  }
  // digest() leaves it ready for the next hash, and nothing can fail between the update and it.
  private static final ThreadLocal<MessageDigest> DIGEST=ThreadLocal.withInitial(()->{
    try{return MessageDigest.getInstance("SHA-256");}
    catch(NoSuchAlgorithmException impossible){throw new IllegalStateException(impossible);}
  });
  private static String hash(MessageDigest digest){return "sha256:"+HexFormat.of().formatHex(digest.digest());}
}
