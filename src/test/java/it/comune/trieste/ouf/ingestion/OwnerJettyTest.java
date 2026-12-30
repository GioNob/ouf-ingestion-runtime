package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import it.comune.trieste.ouf.authorization.*;
import java.util.Set;
import org.eclipse.jetty.server.*;
import org.junit.jupiter.api.Test;
import org.springframework.boot.jetty.servlet.JettyServletWebServerFactory;
import org.springframework.context.annotation.Bean;

class OwnerJettyTest {
  static class Local {
    LocalConnector connector;
    @Bean JettyServletWebServerFactory factory(){
      var factory=new JettyServletWebServerFactory();
      factory.addServerCustomizers(server->{
        connector=new LocalConnector(server);
        server.setConnectors(new Connector[]{connector});
      });
      return factory;
    }
  }
  @Test void signedStatusPassesJettyUpgradeFilterAndReturnsTheAuthorizedBody(
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var key=java.nio.file.Files.write(dir.resolve("key"),GatewayReadReceiptVerifierTest.KEY);
    try(var app=new org.springframework.boot.SpringApplication(IngestionGatewayReadHttpBoundaryTest.App.class,Local.class).run(
        "--ouf.ingestion.iam.enabled=false","--ouf.ingestion.gateway-read.enabled=true",
        "--ouf.ingestion.gateway-read.key-file="+key,
        "--ouf.ingestion.gateway-read.issuer="+GatewayReadReceiptVerifierTest.ISSUER,
        "--ouf.ingestion.gateway-read.audience=gateway","--ouf.ingestion.gateway-read.workload=workload")){
      ((org.springframework.web.context.WebApplicationContext)app).getServletContext().setAttribute(ServletAuthorization.RUNTIME,
          TestAuthorization.runtime("human-a","HUMAN",Set.of(GatewayReadReceiptVerifier.SCOPE)));
      String proof=GatewayReadReceiptVerifierTest.sign(GatewayReadReceiptVerifierTest.receipt());
      byte[] body=GatewayReadReceiptVerifierTest.BODY;
      String reply=app.getBean(Local.class).connector.getResponse("POST "+GatewayReadReceiptVerifierTest.PATH+" HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: "+body.length+
          "\r\nX-Correlation-ID: corr\r\nX-Tool-Attempt-ID: 11111111-1111-4111-8111-111111111111\r\nIdempotency-Key: idem\r\n"+
          GatewayReadReceiptVerifier.HEADER+": "+proof+"\r\n\r\n"+new String(body,java.nio.charset.StandardCharsets.UTF_8));
      assertTrue(reply.startsWith("HTTP/1.1 200"),reply);
      assertTrue(reply.contains("\"subject\":\"human-a\""),reply);
    }
  }
}
