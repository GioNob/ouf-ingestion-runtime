package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistV2.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;

/** Local v2 binding of the existing transport. Never rewrite a message or the v1 validator. */
final class CodelistV2Exchange {
  private CodelistV2Exchange(){}
  static final int MAX_BYTES=2*1024*1024;
  static boolean terminal(int code){return code==400 || code==409 || code==410 || code==422;}
  private static final JsonNode EXTENSIONS=arr().add(PROFILE);
  static boolean selected(JsonNode message){return EXTENSIONS.equals(message.path("extensions"));}
  static boolean published(JsonNode c){return "ouf.codelist.rule.v2".equals(c.path("contract").textValue());}
  static boolean present(JsonNode leaves){return leaves.valueStream().anyMatch(l->published(l.path("codelist")));}
  static void supported(boolean valid){
    if(!valid)throw new CodelistExchange.Refusal(422,UNSUPPORTED);
  }
  static boolean check(JsonNode candidate,boolean enabled){
    var evidence=candidate.path("evidence");
    var publication=candidate.path("publication");
    var leaves=candidate.at("/mapping/include");
    var model=candidate.at("/evidence/model/plan/leaves");
    boolean v2=present(leaves) || present(model);
    if(v2 || evidence.has("extensions") || publication.has("extensions") || CodelistIndexCache.present(leaves)){
      String pinned=v2?PROFILE:CodelistResolver.PROFILE;
      for(var message:List.of(evidence,publication)){
        var version=obj().put("stage","CHECK");
        version.set("extensions",message.path("extensions"));
        supported("ACCEPT".equals(negotiate(version,"CHECK",pinned,enabled)));
      }
      for(var list:List.of(leaves,model)){
        supported(CodelistIndexCache.present(list));
        for(var l:list)if(l.at("/codelist/rule").isObject())supported(v2==published(l.get("codelist")));
      }
    }
    return v2;
  }

  private static final class Wire {
    static final JsonNode SCHEMA=compose();
    static JsonNode compose(){
      ObjectNode schema=CodelistExchange.load("exchange.schema.json").deepCopy();
      var defs=schema.withObject("/$defs");
      for(String name:List.of("nativeCsv","nativeApi","proof","preflight","checkINGESTION_RUNTIME",
          "manifestRequest","pageRequest","artifact"))
        defs.withObject("/"+name+"/properties/extensions").set("const",EXTENSIONS);
      defs.withObject("/pageRequest/properties/ordinal").put("maximum",65535);
      // The THS decision and evidence reference remain outside the hashed descriptor.
      var profile=CodelistV2.SCHEMA.required("$defs").deepCopy();
      qualify(profile);
      defs.set("v2",profile);
      for(String name:List.of("model","bundle")){
        var properties=(ObjectNode)defs.required(name).at("/$defs/codelist/oneOf/1/properties");
        properties.setAll((ObjectNode)profile.at("/published/properties"));
      }
      return schema;
    }
    static void qualify(JsonNode node){
      if(node.has("$ref"))((ObjectNode)node).put("$ref",str(node,"$ref").replace("#/$defs/","#/$defs/v2/"));
      node.forEach(Wire::qualify);
    }
  }
  static void validate(String name,JsonNode value){CONTRACTS.exchange(Wire.SCHEMA,name,value);}
  static void preflight(JsonNode body){
    if(selected(body))validate("preflight",body);
    else CodelistExchange.validate("preflight",body);
  }
  static void request(String name,JsonNode body,List<String> keys){
    var route=CodelistExchange.ROUTES.required(name);
    require(keys.equals("H(body)".equals(str(route,"idempotencyKey"))?List.of(h(body)):List.of())
        && canonical(body).length<=MAX_BYTES);
    validate(str(route,"request"),body);
  }
}
