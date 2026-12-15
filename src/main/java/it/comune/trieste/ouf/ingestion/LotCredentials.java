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
record LotCredentials(Path directory,String certificateSha256,LotRuntime.Dispatch dispatch) {
  LotCredentials(Path directory,String certificateSha256){
    this(directory,certificateSha256,LotRuntime.Dispatch.DIRECT);
  }
  LotCredentials fenced(LotRuntime.Dispatch guard){
    return new LotCredentials(directory,certificateSha256,guard);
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
  void verify(HttpResponse<?> response){
    var chain=response.sslSession().orElseThrow().getLocalCertificates();
    require(chain!=null && chain.length>0 && chain[0] instanceof X509Certificate);
    try{
      var leaf=(X509Certificate)chain[0];
      leaf.checkValidity();
      require(certificateSha256.equals(digest(leaf.getEncoded())));
    }catch(java.security.cert.CertificateException invalidCertificate){throw invalid();}
  }
}
