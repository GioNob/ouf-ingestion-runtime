package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import it.comune.trieste.ouf.authorization.LocalAuthorization;
import java.net.http.HttpRequest;
import java.util.*;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Scoped Client Credentials projections supplied by the workload issuer. */
record LotCredentials(Path directory,String certificateSha256,LotRuntime.Dispatch dispatch,String tenant,Supplier<LocalAuthorization> policy) {
  static LotCredentials csv(Path directory,LotCredentials api,String tenant,Supplier<LocalAuthorization> policy){
    try{
      require(directory.isAbsolute() && api.directory.isAbsolute() && java.nio.file.Files.isDirectory(directory)
          && !tenant.isBlank() && policy!=null);
      var root=directory.toRealPath();
      var other=api.directory.toRealPath();
      require(!root.startsWith(other) && !other.startsWith(root) && !java.nio.file.Files.isSameFile(root,other));
      return new LotCredentials(root,api.certificateSha256,LotRuntime.Dispatch.DIRECT,tenant,policy);
    }catch(java.io.IOException unavailable){throw invalid();}
  }
  LotCredentials(Path directory,String certificateSha256){
    this(directory,certificateSha256,LotRuntime.Dispatch.DIRECT,null,null);
  }
  LotCredentials fenced(LotRuntime.Dispatch guard){
    return new LotCredentials(directory,certificateSha256,guard,tenant,policy);
  }
  static CompletableFuture<HttpResponse<byte[]>> send(LotCredentials credentials,HttpRequest request,String scope,
      Supplier<CompletableFuture<HttpResponse<byte[]>>> submit){
    if(credentials==null)return submit.get();
    var pending=new AtomicReference<CompletableFuture<HttpResponse<byte[]>>>();
    credentials.dispatch.start(()->{
      // Check the bearer actually being sent, after any wait for the journal/lease.
      if(credentials.tenant!=null)credentials.authorize(scope,request.headers().firstValue("Authorization").orElseThrow().substring(7));
      pending.set(submit.get());
    });
    return Objects.requireNonNull(pending.get());
  }
  Path token(URI gateway,String scope){
    require("https".equals(gateway.getScheme()) && directory.isAbsolute()
        && certificateSha256.matches("sha256:[0-9a-f]{64}") && scope.matches("[a-z][a-z0-9.-]+"));
    return directory.resolve(scope);
  }
  String read(URI gateway,String scope){
    Path file=token(gateway,scope);
    if(tenant==null)return WorkloadTokenFile.read(file);
    var token=projected(file);
    authorize(scope,token);
    return token;
  }
  // Read the projection outside journal locks. Recheck its expiry and role at each local effect.
  Runnable reader(){
    var token=projected(directory.resolve(LotRuntime.READ));
    return ()->authorize(LotRuntime.READ,token);
  }
  private String projected(Path file){
    try{
      file=file.toRealPath();
      require(file.startsWith(directory));
    }catch(java.io.IOException | IllegalArgumentException unreadable){throw unusable("ING_WORKLOAD_TOKEN_UNREADABLE");}
    return WorkloadTokenFile.read(file);
  }
  void authorize(String scope,String token){
    // Reject a misprojected credential locally. Signature, issuer, audience
    // and certificate binding remain mandatory at the authenticated Gateway.
    // A replacement token or policy can restore access to the same operation.
    try{check(scope,token);}
    catch(java.io.IOException | IllegalArgumentException malformed){throw unusable("ING_WORKLOAD_TOKEN_INVALID");}
    catch(SecurityException unavailable){throw unusable("ING_WORKLOAD_ROLE_UNAVAILABLE");}
  }
  private static RuntimePorts.GatewayFailure unusable(String code){
    return new RuntimePorts.GatewayFailure(code,AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
  }
  private void check(String scope,String token)throws java.io.IOException{
    String[] parts=token.split("[.]",-1);
    require(parts.length==3 && !parts[0].isEmpty() && !parts[2].isEmpty());
    JsonNode claims=JSON.readTree(Base64.getUrlDecoder().decode(parts[1]));
    require(claims!=null && claims.isObject());
    String client=str(claims,claims.has("client_id")?"client_id":"azp");
    require(!claims.has("source_id")
        && scope.equals(str(claims,"scope")) && tenant.equals(str(claims,"tenant_id"))
        && "SERVICE".equals(str(claims,"ouf_actor_type"))
        && (!claims.has("azp") || client.equals(str(claims,"azp")))
        && claims.path("exp").isIntegralNumber() && claims.path("exp").canConvertToLong());
    if(java.time.Instant.now().getEpochSecond()>=claims.path("exp").longValue())
      throw unusable("ING_WORKLOAD_TOKEN_EXPIRED");
    CsvServicePolicy.reader(policy.get(),tenant,client);
  }
  void verify(HttpResponse<?> response){
    // A certificate being replaced leaves the outcome unknown. The caller replays the same key.
    try{
      var chain=response.sslSession().orElseThrow().getLocalCertificates();
      require(chain!=null && chain.length>0 && chain[0] instanceof X509Certificate);
      var leaf=(X509Certificate)chain[0];
      leaf.checkValidity();
      require(certificateSha256.equals(digest(leaf.getEncoded())));
    }catch(java.security.cert.CertificateException | IllegalArgumentException | NoSuchElementException mismatch){
      throw unusable("ING_WORKLOAD_CERTIFICATE_MISMATCH");
    }
  }
}
