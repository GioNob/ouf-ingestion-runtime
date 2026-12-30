package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.concurrent.CompletableFuture;
import java.net.http.*;
import java.time.Duration;
import java.util.Map;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.Test;
import org.springframework.boot.ssl.DefaultSslBundleRegistry;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.mock.env.MockEnvironment;

class GatewayHttpTest {
  private static SslBundle bundle() throws Exception {
    var context=SSLContext.getInstance("TLS");
    context.init(null,null,null);
    var bundle=mock(SslBundle.class);
    when(bundle.createSslContext()).thenReturn(context);
    return bundle;
  }

  private static HttpGatewaySourceClient source(DefaultSslBundleRegistry bundles) {
    try(var context=new AnnotationConfigApplicationContext()){
      context.setEnvironment(new MockEnvironment().withProperty("ouf.ingestion.gateway.base-url","https://gateway.invalid"));
      context.registerBean(ObjectMapper.class,()->new ObjectMapper());
      context.registerBean(GatewayPacing.class,()->new GatewayPacing(k->null));
      if(bundles!=null)context.registerBean(DefaultSslBundleRegistry.class,()->bundles);
      context.register(HttpGatewaySourceClient.class);
      context.refresh();
      return context.getBean(HttpGatewaySourceClient.class);
    }
  }

  private static HttpClient client(HttpGatewaySourceClient source){
    var http=(HttpClient)getField(source,"http");
    assertEquals(HttpClient.Redirect.NEVER,http.followRedirects());
    assertEquals(Duration.ofSeconds(5),http.connectTimeout().orElseThrow());
    return http;
  }

  @Test void defaultTlsWithoutIngresso() throws Exception {
    assertSame(SSLContext.getDefault(),client(source(null)).sslContext());
    assertSame(SSLContext.getDefault(),client(source(new DefaultSslBundleRegistry("other",bundle()))).sslContext());
  }

  @Test void renewalReplacesBothExecutionClientsAndThePublicationAndCodelistTransports() throws Exception {
    var first=material("primo");
    var bundles=new DefaultSslBundleRegistry("ingresso",first);
    var iam=new IngestionIamSecurityConfiguration.IamRequests(bundles);
    var sourceClient=source(bundles);
    var json=new ObjectMapper();
    var execution=new ExecutionGatewayClient(json,null,"https://gateway.invalid","unused");
    var publication=new PublicationGatewayClient(json,"https://gateway.invalid","unused","tenant");
    var lists=new CodelistGateway(new MockEnvironment());
    execution.gatewayTls(bundles);
    publication.gatewayTls(bundles);
    lists.gatewayTls(bundles);
    var connection=mock(javax.net.ssl.HttpsURLConnection.class);
    var sockets=org.mockito.ArgumentCaptor.forClass(javax.net.ssl.SSLSocketFactory.class);
    for(String name:java.util.List.of("primo","rinnovato")){
      if(!name.equals("primo"))bundles.updateBundle("ingresso",material(name));
      var next=bundles.getBundle("ingresso");
      iam.prepareConnection(connection,"GET");
      verify(connection,atLeastOnce()).setSSLSocketFactory(sockets.capture());
      assertSame(next.createSslContext().getSocketFactory(),sockets.getValue());
      var files=(HttpClient)getField(execution,"http");
      var source=(HttpClient)getField(execution,"sourceHttp");
      assertEquals(FileReadSettings.DEFAULT.connect(),files.connectTimeout().orElseThrow());
      assertTrue(source.connectTimeout().isEmpty());
      var transport=(PublicationGatewayClient.HttpTransport)getField(publication,"transport");
      for(var http:java.util.List.of(files,source,(HttpClient)getField(lists,"http"),client(sourceClient),transport.client())){
        assertSame(next.createSslContext(),http.sslContext());
        assertEquals(HttpClient.Redirect.NEVER,http.followRedirects());
      }
    }
  }

  @Test void renewalDuringFetchKeepsTheResponse() throws Exception {
    var first=bundle();
    var next=bundle();
    var bundles=new DefaultSslBundleRegistry("ingresso",first);
    var source=source(bundles);
    assertSame(first.createSslContext(),client(source).sslContext());

    var active=mock(HttpClient.class);
    setField(source,"http",active);
    HttpResponse<byte[]> response=mock();
    when(response.statusCode()).thenReturn(200);
    when(response.body()).thenReturn(new byte[]{42});
    when(active.<byte[]>sendAsync(any(),any())).thenAnswer(call->{
      bundles.updateBundle("ingresso",next);
      assertSame(next.createSslContext(),client(source).sslContext());
      return CompletableFuture.completedFuture(response);
    });
    assertArrayEquals(new byte[]{42},source.fetch("gateway://binding",Map.of(),"test"));
    verify(active,never()).close();
    verify(active,never()).shutdownNow();
  }

  static SslBundle material(String name)throws Exception{
    var store=java.security.KeyStore.getInstance("PKCS12");
    store.load(null,null);
    store.setCertificateEntry("leaf",TlsIdentityTest.leaf(name));
    var bundle=spy(SslBundle.of(org.springframework.boot.ssl.SslStoreBundle.of(store,null,store)));
    var context=spy(bundle.createSslContext());
    doReturn(context.getSocketFactory()).when(context).getSocketFactory();
    doReturn(context).when(bundle).createSslContext();
    return bundle;
  }

  @Test void liveJettyConnectorReloadsWithoutOpeningAPort()throws Exception{
    var first=material("primo");
    var bundles=new DefaultSslBundleRegistry("ingresso",first);
    var factory=new org.springframework.boot.jetty.servlet.JettyServletWebServerFactory();
    factory.setSsl(org.springframework.boot.web.server.Ssl.forBundle("ingresso"));
    try(var context=new AnnotationConfigApplicationContext()){
      context.registerBean(DefaultSslBundleRegistry.class,()->bundles);
      context.register(JettyTlsReload.class);
      context.refresh();
      context.getBean(JettyTlsReload.class).customize(factory);
      var server=new org.eclipse.jetty.server.Server();
      var tls=new org.eclipse.jetty.util.ssl.SslContextFactory.Server();
      tls.setKeyStore(first.getStores().getKeyStore());
      tls.setTrustStore(first.getStores().getTrustStore());
      tls.setNeedClientAuth(true);
      server.addConnector(new org.eclipse.jetty.server.ServerConnector(server,tls));
      factory.getServerCustomizers().forEach(c->c.customize(server));
      tls.start();
      try{
        var original=tls.getSslContext();
        assertEquals(TlsIdentityTest.leaf("primo"),tls.getKeyStore().getCertificate("leaf"));
        bundles.updateBundle("ingresso",material("rinnovato"));
        assertNotSame(original,tls.getSslContext());
        assertEquals(TlsIdentityTest.leaf("rinnovato"),tls.getKeyStore().getCertificate("leaf"));
        assertEquals(TlsIdentityTest.leaf("rinnovato"),tls.getTrustStore().getCertificate("leaf"));
        assertTrue(tls.getNeedClientAuth());
      }finally{tls.stop();server.destroy();}
    }
  }
}
