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
  private static final JsonNode THIRD=arr().add(CodelistV3.PROFILE);
  static boolean third(JsonNode message){return THIRD.equals(message.path("extensions"));}
  static boolean selected(JsonNode message){return EXTENSIONS.equals(message.path("extensions")) || third(message);}
  static String profile(JsonNode leaves){
    String pinned=null;
    for(var leaf:leaves){
      var pub=leaf.path("codelist");
      if(!pub.has("rule"))continue;
      String next=published(pub)?(CodelistV2.third(pub)?CodelistV3.PROFILE:PROFILE):CodelistResolver.PROFILE;
      supported(pinned==null || pinned.equals(next));
      pinned=next;
    }
    return pinned==null?CodelistResolver.PROFILE:pinned;
  }
  static boolean published(JsonNode c){return "ouf.codelist.rule.v3".equals(c.path("contract").textValue()) || "ouf.codelist.rule.v2".equals(c.path("contract").textValue());}
  static boolean present(JsonNode leaves){return leaves.valueStream().anyMatch(l->published(l.path("codelist")));}
  static void supported(boolean valid){
    if(!valid)throw new CodelistExchange.Refusal(422,UNSUPPORTED);
  }
  static boolean check(JsonNode candidate,boolean enabled){
    return check(candidate,enabled,false);
  }
  static boolean check(JsonNode candidate,boolean enabled,boolean v3){
    var evidence=candidate.path("evidence");
    var publication=candidate.path("publication");
    var leaves=candidate.at("/mapping/include");
    var model=candidate.at("/evidence/model/plan/leaves");
    boolean v2=present(leaves) || present(model);
    if(v2 || evidence.has("extensions") || publication.has("extensions") || CodelistIndexCache.present(leaves)){
      String pinned=profile(leaves);
      supported(pinned.equals(profile(model)));
      for(var message:List.of(evidence,publication)){
        var version=obj().put("stage","CHECK");
        version.set("extensions",message.path("extensions"));
        supported("ACCEPT".equals(negotiate(version,"CHECK",pinned,enabled,v3)));
      }
      for(var list:List.of(leaves,model)){
        supported(CodelistIndexCache.present(list));
        for(var l:list)if(l.at("/codelist/rule").isObject())supported(v2==published(l.get("codelist")));
      }
    }
    return v2;
  }

  private static final class Wire {
    static final JsonNode SCHEMA=compose(false);
    static JsonNode compose(boolean third){
      ObjectNode schema=CodelistExchange.load("exchange.schema.json").deepCopy();
      var defs=schema.withObject("/$defs");
      for(String name:List.of("nativeCsv","nativeApi","proof","preflight","checkINGESTION_RUNTIME",
          "manifestRequest","pageRequest","artifact"))
        defs.withObject("/"+name+"/properties/extensions").set("const",third?THIRD:EXTENSIONS);
      defs.withObject("/pageRequest/properties/ordinal").put("maximum",65535);
      // The THS decision and evidence reference remain outside the hashed descriptor.
      var profile=(third?CodelistV3.SCHEMA:CodelistV2.SCHEMA).required("$defs").deepCopy();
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
  private static final class ThirdWire {static final JsonNode SCHEMA=Wire.compose(true);}
  static void validate(String name,JsonNode value){
    boolean v3=switch(name){
      case "bundle" -> CodelistV3.PROFILE.equals(profile(value.path("include")));
      case "model" -> CodelistV3.PROFILE.equals(profile(value.at("/plan/leaves")));
      case "check" -> third(value.path("evidence"));
      default -> third(value);
    };
    CONTRACTS.exchange(v3?ThirdWire.SCHEMA:Wire.SCHEMA,name,"check".equals(name)?CodelistExchange.withoutLinks(value):value);
  }
  static void preflight(JsonNode body){
    if(selected(body))validate("preflight",body);
    else CodelistExchange.validate("preflight",body);
  }
  static void request(String name,JsonNode body,List<String> keys){request(name,body,keys,MAX_BYTES);}
  static void request(String name,JsonNode body,List<String> keys,int limit){
    var route=CodelistExchange.ROUTES.required(name);
    require(keys.equals("H(body)".equals(str(route,"idempotencyKey"))?List.of(h(body)):List.of())
        && canonical(body).length<=limit);
    validate(str(route,"request"),body);
  }
}
