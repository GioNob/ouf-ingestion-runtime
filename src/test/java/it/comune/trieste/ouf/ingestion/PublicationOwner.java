package it.comune.trieste.ouf.ingestion;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.file.*;
import java.util.Map;

/** The owner of the publications over HTTP: it answers the active publication, or only a status. */
final class PublicationOwner implements AutoCloseable {
  volatile int status=200;
  private volatile Map<String,Object> envelope;
  private final HttpServer server;
  private final Path token;
  final PublicationGatewayClient client;

  PublicationOwner(Map<String,Object> envelope) throws Exception {
    this.envelope=envelope;
    token=Files.createTempFile("publication-owner-",".token");Files.writeString(token,"test-token");
    server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
    server.createContext("/api/onboarding/v1/runtime/publications/",exchange->{
      try(exchange){
        byte[] body=status==200?PublishedActivationTest.JSON.writeValueAsBytes(this.envelope):new byte[0];
        exchange.sendResponseHeaders(status,body.length==0?-1:body.length);
        if(body.length>0)exchange.getResponseBody().write(body);
      }
    });
    server.start();
    // The Semantic references have their own tests.
    client=new PublicationGatewayClient(PublishedActivationTest.JSON,"http://127.0.0.1:"+server.getAddress().getPort(),token.toString(),"tenant-a"){
      @Override public void preflight(ExecutionBundle bundle){}
    };
  }
  void withdraw(){
    var withdrawn=new java.util.LinkedHashMap<>(envelope);withdrawn.put("sourceStatus","DISABLED");envelope=withdrawn;
  }
  @Override public void close() throws Exception {server.stop(0);Files.deleteIfExists(token);}
}
