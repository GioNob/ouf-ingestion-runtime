package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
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
    var bundles=new DefaultSslBundleRegistry("ingresso",bundle());
    var json=new ObjectMapper();
    var execution=new ExecutionGatewayClient(json,null,"https://gateway.invalid","unused");
    var publication=new PublicationGatewayClient(json,"https://gateway.invalid","unused","tenant");
    var lists=new CodelistGateway(new MockEnvironment());
    execution.gatewayTls(bundles);
    publication.gatewayTls(bundles);
    lists.gatewayTls(bundles);
    var previous=getField(publication,"transport");
    var next=bundle();
    bundles.updateBundle("ingresso",next);
    assertNotSame(previous,getField(publication,"transport"));
    var files=(HttpClient)getField(execution,"http");
    var source=(HttpClient)getField(execution,"sourceHttp");
    assertEquals(FileReadSettings.DEFAULT.connect(),files.connectTimeout().orElseThrow());
    assertTrue(source.connectTimeout().isEmpty());
    for(var http:java.util.List.of(files,source,(HttpClient)getField(lists,"http"))){
      assertSame(next.createSslContext(),http.sslContext());
      assertEquals(HttpClient.Redirect.NEVER,http.followRedirects());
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
    HttpResponse<InputStream> response=mock();
    when(response.statusCode()).thenReturn(200);
    when(response.body()).thenReturn(new ByteArrayInputStream(new byte[]{42}));
    when(active.send(any(),org.mockito.ArgumentMatchers.<HttpResponse.BodyHandler<InputStream>>any())).thenAnswer(call->{
      bundles.updateBundle("ingresso",next);
      assertSame(next.createSslContext(),client(source).sslContext());
      return response;
    });
    assertArrayEquals(new byte[]{42},source.fetch("gateway://binding",Map.of(),"test"));
    verify(active,never()).close();
    verify(active,never()).shutdownNow();
  }
}
