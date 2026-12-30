package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.net.http.HttpResponse;
import java.security.cert.*;
import java.util.Optional;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.Test;

import static it.comune.trieste.ouf.ingestion.TlsIdentityTest.leaf;

class TlsVectorsTest {
  @Test void commonVectors()throws Exception{
    var vectors=LotJson.JSON.readTree(getClass().getResource("/vettori/vettori.json")).required("vectors");
    for(var entry:vectors.properties()){
      var cert=leaf(entry.getKey());
      if(entry.getValue().isNull())assertThrows(IllegalArgumentException.class,()->LotJson.tlsIdentity(cert));
      else assertEquals(entry.getValue().asText(),LotJson.tlsIdentity(cert),entry.getKey());
    }
  }

  @Test void trustAndValidityPrecedeIdentity()throws Exception{
    var store=java.security.KeyStore.getInstance("PKCS12");
    store.load(null,null);
    var factory=javax.net.ssl.TrustManagerFactory.getInstance("PKIX");
    var chain=new X509Certificate[]{leaf("primo")};
    try(var in=getClass().getResourceAsStream("/periodic-gateway.pem")){
      store.setCertificateEntry("anchor",CertificateFactory.getInstance("X.509").generateCertificate(in));
    }
    factory.init(store);
    var foreign=(javax.net.ssl.X509TrustManager)factory.getTrustManagers()[0];
    assertThrows(CertificateException.class,()->foreign.checkClientTrusted(chain,chain[0].getPublicKey().getAlgorithm()));
    store.setCertificateEntry("anchor",leaf("ca"));
    factory.init(store);
    var trusted=(javax.net.ssl.X509TrustManager)factory.getTrustManagers()[0];
    trusted.checkClientTrusted(chain,chain[0].getPublicKey().getAlgorithm());
    var expired=mock(X509Certificate.class);
    doThrow(new CertificateExpiredException()).when(expired).checkValidity();
    assertThrows(CertificateExpiredException.class,()->LotJson.tlsIdentity(expired));
  }

  @Test void nextAttemptReadsFreshDerBoundProjection(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var gateway=java.net.URI.create("https://gateway.invalid");
    var credentials=new LotCredentials(dir,"sha256:"+LotJson.tlsIdentity(leaf("primo")));
    String previous=null;
    for(String name:java.util.List.of("primo","rinnovato")){
      var hash=java.security.MessageDigest.getInstance("SHA-256").digest(leaf(name).getEncoded());
      var encoder=java.util.Base64.getUrlEncoder().withoutPadding();
      var claims=LotJson.JSON.createObjectNode();
      claims.putObject("cnf").put("x5t#S256",encoder.encodeToString(hash));
      var token="test."+encoder.encodeToString(LotJson.JSON.writeValueAsBytes(claims))+".synthetic";
      java.nio.file.Files.writeString(dir.resolve("read"),token);
      assertNotEquals(previous,token);
      assertEquals(token,credentials.read(gateway,"read"));
      previous=token;
    }
  }
}
