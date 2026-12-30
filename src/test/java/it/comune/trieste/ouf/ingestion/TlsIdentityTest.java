package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.net.http.HttpResponse;
import java.security.cert.*;
import java.util.Optional;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.Test;

class TlsIdentityTest {
  static X509Certificate leaf(String name)throws Exception{
    try(var in=TlsIdentityTest.class.getResourceAsStream("/vettori/"+name+".pem")){
      return (X509Certificate)CertificateFactory.getInstance("X.509").generateCertificate(in);
    }
  }

  @Test void projectedIdentityMatchesRenewedLocalCertificate()throws Exception{
    var session=mock(SSLSession.class);
    var response=mock(HttpResponse.class);
    when(response.sslSession()).thenReturn(Optional.of(session));
    var expected=LotJson.JSON.readTree(getClass().getResource("/vettori/vettori.json")).required("vectors");
    var credentials=new LotCredentials(null,"sha256:"+expected.required("primo").asText());
    assertNotEquals(leaf("primo").getPublicKey(),leaf("rinnovato").getPublicKey());
    for(String name:java.util.List.of("rinnovato","primo","altro-ruolo","altra-installazione","due-uri","forma-errata")){
      when(session.getLocalCertificates()).thenReturn(new X509Certificate[]{leaf(name)});
      if(name.equals("primo") || name.equals("rinnovato"))credentials.verify(response);
      else assertThrows(RuntimePorts.GatewayFailure.class,()->credentials.verify(response));
    }
  }
}
