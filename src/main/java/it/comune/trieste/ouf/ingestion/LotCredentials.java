package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import java.net.URI;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Scoped Client Credentials projections supplied by the workload issuer. */
record LotCredentials(Path directory,String certificateSha256,LotRuntime.Dispatch dispatch,String tenant,String client) {
  static LotCredentials csv(Path directory,LotCredentials api,String tenant,String client){
    try{
      require(directory.isAbsolute() && api.directory.isAbsolute() && java.nio.file.Files.isDirectory(directory)
          && !tenant.isBlank() && !client.isBlank());
      var root=directory.toRealPath();
      var other=api.directory.toRealPath();
      require(!root.startsWith(other) && !other.startsWith(root) && !java.nio.file.Files.isSameFile(root,other));
      return new LotCredentials(root,api.certificateSha256,LotRuntime.Dispatch.DIRECT,tenant,client);
    }catch(java.io.IOException unavailable){throw invalid();}
  }
  LotCredentials(Path directory,String certificateSha256){
    this(directory,certificateSha256,LotRuntime.Dispatch.DIRECT,null,null);
  }
  LotCredentials fenced(LotRuntime.Dispatch guard){
    return new LotCredentials(directory,certificateSha256,guard,tenant,client);
  }
  static CompletableFuture<HttpResponse<byte[]>> send(LotCredentials credentials,
      Supplier<CompletableFuture<HttpResponse<byte[]>>> submit){
    if(credentials==null || credentials.dispatch==LotRuntime.Dispatch.DIRECT)return submit.get();
    var pending=new AtomicReference<CompletableFuture<HttpResponse<byte[]>>>();
    credentials.dispatch.start(()->pending.set(submit.get()));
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
    try{
      file=file.toRealPath();
      require(file.startsWith(directory));
    }catch(java.io.IOException | IllegalArgumentException unreadable){throw unusable("ING_WORKLOAD_TOKEN_UNREADABLE");}
    String token=WorkloadTokenFile.read(file);
    // Reject a misprojected credential locally. Signature, issuer, audience
    // and certificate binding remain mandatory at the authenticated Gateway.
    // The issuer replaces the file: never send this token, but never close the work that needs it.
    try{check(scope,token);}
    catch(java.io.IOException | IllegalArgumentException malformed){throw unusable("ING_WORKLOAD_TOKEN_INVALID");}
    return token;
  }
  private static RuntimePorts.GatewayFailure unusable(String code){
    return new RuntimePorts.GatewayFailure(code,AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
  }
  private void check(String scope,String token)throws java.io.IOException{
    String[] parts=token.split("[.]",-1);
    require(parts.length==3 && !parts[0].isEmpty() && !parts[2].isEmpty());
    JsonNode claims=JSON.readTree(Base64.getUrlDecoder().decode(parts[1]));
    require(claims!=null && claims.isObject() && !claims.has("source_id")
        && scope.equals(str(claims,"scope")) && tenant.equals(str(claims,"tenant_id"))
        && "SERVICE".equals(str(claims,"ouf_actor_type"))
        && client.equals(str(claims,claims.has("client_id")?"client_id":"azp"))
        && (!claims.has("azp") || client.equals(str(claims,"azp")))
        && claims.path("exp").isIntegralNumber() && claims.path("exp").canConvertToLong());
    if(java.time.Instant.now().getEpochSecond()>=claims.path("exp").longValue())
      throw unusable("ING_WORKLOAD_TOKEN_EXPIRED");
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
