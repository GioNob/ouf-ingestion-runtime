package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistRecovery.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

abstract class CodelistGateway {
  @org.springframework.beans.factory.annotation.Autowired
  private org.springframework.jdbc.core.JdbcTemplate db;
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
    return call(action,request,fence,body,null);
  }
  private JsonNode call(String action,JsonNode request,long fence,ObjectNode body,CodelistRecoveryRepository.Claim probe){
    if(!str(request,"tenant").equals(tenant))throw new LotRuntime.Transient(null);
    body.put("action",action).put("fence",fence).set("request",request);
    var reply=CodelistSemanticClient.post(db,http,url,token,body,probe);
    try{check(request,reply,fence);}
    catch(IllegalArgumentException unverified){throw new LotRuntime.Transient(null);}
    if(!"PROBE".equals(action) && !"APPLY".equals(action) && !"RECONCILE".equals(action)){
      var status=reply.path("status").asText("");
      if(!"CURRENT".equals(status) && !("STATUS".equals(action) && terminal(status))
          && !("MANDATE".equals(action) && "REVOKED".equals(status))){
        if(terminal(status))throw new Closed(status,reply);
        throw new LotRuntime.Transient(null);
      }
    }
    return reply;
  }
  static boolean terminal(String status){
    return "REVOKED".equals(status) || "SUPERSEDED".equals(status) || "DELETED".equals(status) || "STALE_TARGET".equals(status);
  }
  // Never send an APPLY, completion, original or snapshot page as a health check.
  public Optional<Target> probe(CodelistRecoveryRepository.Claim claim){
    var target=claim.target();
    var operation=target.operation();
    require(claim.probing() && operation.dependency==(this instanceof First?Dependency.SOURCE:Dependency.UDP));
    var body=obj().put("dependency",operation.dependency.name()).put("operation",operation.name());
    body.set("pin",target.pin());
    var reply=call("PROBE",claim.request(),claim.fence(),body,claim);
    return evidence(target,reply);
  }
  static final class Closed extends RuntimeException {
    final String status;
    final boolean absent;
    final JsonNode receipt;
    Closed(String status,JsonNode reply){
      this.status=status;
      this.absent="ABSENT".equals(reply.path("effect").textValue()) && !reply.has("receipt");
      this.receipt="APPLIED".equals(reply.path("effect").textValue())?reply.get("receipt"):null;
    }
  }
  static Optional<Target> evidence(Target target,JsonNode reply){
    var operation=target.operation();
    if(!operation.dependency.name().equals(reply.path("dependency").textValue())
        || !operation.name().equals(reply.path("operation").textValue())
        || !target.pin().equals(reply.get("pin")))return Optional.empty();
    String status=reply.path("status").asText("");
    if("REVOKED".equals(status) || operation.dependency==Dependency.UDP
        && java.util.Set.of("SUPERSEDED","DELETED","STALE_TARGET").contains(status))throw new Closed(status,reply);
    if(!"CURRENT".equals(status)
        || !reply.path("healthy").isBoolean() || !reply.path("healthy").booleanValue())return Optional.empty();
    return Optional.of(target);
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
