package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

class PeriodicSlotDispatchTest {
  private record Reply(HttpRequest request,byte[] body) implements HttpResponse<byte[]> {
    public int statusCode(){return 200;}
    public HttpHeaders headers(){return HttpHeaders.of(Map.of(),(k,v)->true);}
    public Optional<HttpResponse<byte[]>> previousResponse(){return Optional.empty();}
    public Optional<javax.net.ssl.SSLSession> sslSession(){return Optional.empty();}
    public java.net.URI uri(){return request.uri();}
    public HttpClient.Version version(){return HttpClient.Version.HTTP_1_1;}
  }

  // Exercise the real synchronous exchange callbacks. Only the transport and token projection are synthetic.
  static PublicationGatewayClient gateway(PeriodicFixture f,Path dir,List<String> calls,Runnable onActive) throws Exception {
    var token=Files.writeString(dir.resolve("synthetic-token"),"synthetic");
    return new PublicationGatewayClient(JSON,"https://test.invalid",token.toString(),f.tenant,(request,handler)->{
      String path=request.uri().getRawPath();
      calls.add(path);
      if(path.endsWith("/active"))onActive.run();
      var document=f.mappingDocument(request.uri().toString(),null,null);
      return CompletableFuture.completedFuture(new Reply(request,canonical(document)));
    }){
      @Override JsonNode mappingDocument(String path,LotCredentials ignored,String scope){
        return super.mappingDocument(path,null,scope);
      }
      @Override void mappingPins(ExecutionBundle bundle){calls.add("pins");f.mappingPins(bundle);}
      @Override JsonNode lotHead(JsonNode scope,LotCredentials ignored){
        calls.add("Q");
        return new PeriodicSlot.Checkpoint(UUID.randomUUID(),0,0,null,null,null).base(scope);
      }
    };
  }

  static void decisions(PeriodicFixture f,MappingInstallation receiver,Instant effective,Instant until) {
    decisions(f,receiver,effective,until,until);
  }

  private static void decisions(PeriodicFixture f,MappingInstallation receiver,Instant effective,
      Instant publishUntil,Instant readUntil) {
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      boolean publish="ONBOARDING".equals(owner);
      var grant=MappingExchange.grant(f.candidate,(publish?publishUntil:readUntil).toString());
      grant.withObject("/events").remove(publish?"AUTHORIZATION":"ONBOARDING");
      grant.withObject("/events/"+owner+"/0").put("effectiveAt",effective.toString());
      MappingExchange.project(receiver.authority,grant,f.evidence);
    }
  }

  static void deny(PeriodicFixture f,MappingInstallation peer,Instant now) {
    var deny=MappingExchange.grant(f.candidate,now.plusSeconds(600).toString());
    deny.withObject("/events").remove("ONBOARDING");
    deny.withObject("/events/AUTHORIZATION/0").put("eventId",UUID.randomUUID().toString())
        .put("sequence",2).put("version",2).put("effectiveAt",now.toString()).put("revoked",true);
    MappingExchange.project(peer.authority,deny,f.evidence);
  }

  private static final class Probe extends PeriodicSlotRepository {
    final PeriodicFixture f=PeriodicFixture.slot();
    final PublishedActivation publication=f.mappingPublication(f.active);
    final List<String> calls=new ArrayList<>();
    final PeriodicReservationRepository reservations=new PeriodicReservationRepository(null){
      @Override PeriodicPreflight read(JsonNode scope,boolean checked){assertEquals(f.proof.scope(),scope);return f.proof;}
      @Override void checked(PeriodicPreflight p){assertEquals(f.proof,p);}
    };
    final MappingInstallation peer;
    final PeriodicSlotDispatcher dispatcher;
    PublicationGatewayClient.VerifiedSlot prepared;
    RuntimeException failure;
    Instant now=Instant.now();
    Runnable active=()->{};

    Probe(Path dir) throws Exception {
      super(null,null,JSON);
      peer=f.replica(dir,reservations);
      f.attest(peer.compatibility(f.candidate,f.proof.body()));
      var client=gateway(f,dir,calls,()->active.run());
      var reader=f.replica(dir,reservations,client);
      var provider=new StaticListableBeanFactory(Map.of("reader",reader)).getBeanProvider(MappingInstallation.class);
      dispatcher=new PeriodicSlotDispatcher(f.profile,reservations,this,client,provider,"reader-i");
    }

    @Override public Optional<Attempt> claim(String worker){
      var due=OffsetDateTime.now(ZoneOffset.UTC);
      var claim=new RunStateRepository.ScheduleClaim(UUID.randomUUID(),f.tenant,f.source,publication.intervalSeconds(),
          worker,publication.publicationId(),f.proof.checksum(),due,1);
      return Optional.of(new Attempt(claim,"",1,publication.timeZeroReceipt(),due.toInstant(),null,f.proof.hash(),1));
    }
    @Override PublishedActivation publication(Attempt a){return publication;}
    @Override public Instant renew(Attempt a,PeriodicPreflight p){return now;}
    @Override public void failed(Attempt a,RuntimeException error){failure=error;}
    @Override public UUID prepare(Attempt a,PeriodicPreflight p,PublicationGatewayClient.VerifiedSlot slot){
      prepared=slot;
      return UUID.randomUUID();
    }
  }

  @Test void vetoDuringActiveStopsBeforeHistory(@TempDir Path dir) throws Exception {
    var probe=new Probe(dir);
    var now=probe.now;
    decisions(probe.f,probe.peer,now.minusSeconds(1),now.plusSeconds(600));
    probe.active=()->deny(probe.f,probe.peer,now);
    assertTrue(probe.dispatcher.dispatch("reader").isEmpty());
    assertEquals(1,probe.calls.size());
    assertTrue(probe.calls.getFirst().endsWith("/active"));
    assertNull(probe.prepared);
    assertThrows(IllegalArgumentException.class,()->probe.peer.authority.preventive(probe.f.proof));
    assertNotNull(probe.failure);
  }

  @Test void expiredAndFutureHeadsRequireRequalification(@TempDir Path dir) throws Exception {
    var now=Instant.now();
    for(int shift:List.of(-120,60)){
      var probe=new Probe(Files.createDirectory(dir.resolve("case"+shift)));
      decisions(probe.f,probe.peer,now.plusSeconds(shift),now.plusSeconds(600),now.plusSeconds(shift+60));
      assertTrue(probe.dispatcher.dispatch("reader").isEmpty());
      assertEquals(List.of(),probe.calls);
      assertNull(probe.prepared);
      assertEquals("ING_PERIODIC_REQUALIFICATION_REQUIRED",probe.failure.getMessage());
    }
  }

  @Test void publicationExpiresDuringActiveRead(@TempDir Path dir) throws Exception {
    var probe=new Probe(dir);
    var expiry=probe.now.plusSeconds(60);
    decisions(probe.f,probe.peer,probe.now.minusSeconds(1),expiry,expiry.plusSeconds(300));
    probe.active=()->probe.now=expiry;
    assertTrue(probe.dispatcher.dispatch("reader").isEmpty());
    assertEquals(1,probe.calls.size());
    assertNull(probe.prepared);
    assertEquals("ING_PERIODIC_REQUALIFICATION_REQUIRED",probe.failure.getMessage());
  }

  @Test void reservationCannotOutliveLocalHeads(@TempDir Path dir) throws Exception {
    var probe=new Probe(dir);
    var now=probe.now;
    var until=now.plusSeconds(600);
    decisions(probe.f,probe.peer,now.minusSeconds(1),until.plusSeconds(60),until);
    if(probe.dispatcher.dispatch("reader").isEmpty())throw new AssertionError(probe.failure);
    assertEquals("Q",probe.calls.getLast());
    assertEquals(until,probe.prepared.until());
  }
}
