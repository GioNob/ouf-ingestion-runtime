package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

abstract class CodelistGateway {
  private final String url,token;
  private final HttpClient http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
      .followRedirects(HttpClient.Redirect.NEVER).build();
  @Value("${ouf.ingestion.activation.tenant-id:}") private String tenant;

  CodelistGateway(String url,String token){this.url=url;this.token=token;}

  static void check(JsonNode request,JsonNode reply,long fence){
    var scope=request.has("target")?request.required("target"):request;
    require(reply.path("authorized").isBoolean() && reply.path("authorized").booleanValue()
        && h(request).equals(str(reply,"requestHash"))
        && str(scope,"generation").equals(str(reply,"generation"))
        && reply.path("fence").isIntegralNumber() && reply.path("fence").canConvertToLong()
        && reply.path("fence").longValue()==fence);
  }

  final JsonNode call(String action,JsonNode request,long fence,ObjectNode body){
    require(str(request,"tenant").equals(tenant));
    body.put("action",action).put("fence",fence).set("request",request);
    var reply=CodelistSemanticClient.post(http,url,token,body);
    check(request,reply,fence);
    return reply;
  }
  public Optional<String> verifiedChange(JsonNode request){
    var reply=call("CHANGE",request,0,obj());
    if(!reply.hasNonNull("changeRef"))return Optional.empty();
    return Optional.of(h(arr().add(str(reply,"changeRef"))));
  }

  @Component
  @ConditionalOnProperty(name="ouf.ingestion.codelist-first-lot-enabled",havingValue="true")
  static final class First extends CodelistGateway implements CodelistPrepublicationReader.Source {
    First(@Value("${ouf.ingestion.codelist-first-lot-url:}") String url,
          @Value("${ouf.ingestion.codelist-first-lot-token-file:}") String token){super(url,token);}
    public boolean authorized(JsonNode mandate){
      require(!mandate.has("target"));
      var status=str(call("MANDATE",mandate,0,obj()),"status");
      require("CURRENT".equals(status) || "REVOKED".equals(status));
      return "CURRENT".equals(status);
    }
    public JsonNode authorizedSnapshot(JsonNode mandate,String cursor,long fence){
      var reply=call("SNAPSHOT",mandate,fence,obj().put("cursor",cursor));
      require("CURRENT".equals(str(reply,"status")) && reply.required("cursor").equals(JSON.valueToTree(cursor)));
      return reply.required("page");
    }
  }

  @Component
  @ConditionalOnProperty(name="ouf.ingestion.codelist-recovery-enabled",havingValue="true")
  static final class Recovery extends CodelistGateway implements CodelistRecoveryWorker.Owner {
    Recovery(@Value("${ouf.ingestion.codelist-recovery-url:}") String url,
             @Value("${ouf.ingestion.codelist-recovery-token-file:}") String token){super(url,token);}
    public String status(JsonNode request,long fence){
      return str(call("STATUS",request,fence,obj()),"status");
    }
    public Optional<JsonNode> reconcile(JsonNode request,long fence){
      var reply=call("RECONCILE",request,fence,obj());
      return switch(str(reply,"status")){
        case "ABSENT" -> {require(!reply.has("receipt"));yield Optional.empty();}
        case "APPLIED" -> Optional.of(reply.required("receipt"));
        default -> throw new LotRuntime.Transient(null);
      };
    }
    public CodelistRecoveryWorker.Input authorizedRead(JsonNode request,long fence){
      var reply=call("READ",request,fence,obj());
      require("CURRENT".equals(str(reply,"status"))
          && str(request,"originalRef").equals(str(reply,"originalRef"))
          && request.required("origin").equals(reply.required("origin"))
          && request.required("target").equals(reply.required("target")));
      return new CodelistRecoveryWorker.Input(reply.required("published"),reply.required("descriptor"),
          reply.required("original"),str(reply,"observedAt"),reply.required("context"));
    }
    public JsonNode apply(JsonNode request,JsonNode completion,long fence){
      return call("APPLY",request,fence,obj().set("completion",completion)).required("receipt");
    }
  }
}
