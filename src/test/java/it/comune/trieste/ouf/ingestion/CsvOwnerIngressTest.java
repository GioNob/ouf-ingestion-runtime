package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

class CsvOwnerIngressTest {
  @TempDir Path dir;
  PeriodicPeers peers;
  PeriodicIngress api;
  MappingInstallation installation;
  PeriodicReservationRepository repository=mock(PeriodicReservationRepository.class);
  PublicationGatewayClient gateway=mock(PublicationGatewayClient.class);
  PeriodicPreflight proof;
  ObjectNode candidate;
  String source,client;

  @BeforeEach void setup()throws Exception{
    peers=new PeriodicPeers(dir);
    candidate=CsvWorkersPostgresTest.candidate(CsvWorkersPostgresTest.csvBytes());
    client=peers.identity.onboarding;
    proof=PeriodicPreflight.of(without(MappingExchange.grant(candidate,Instant.now().plusSeconds(3600)
        .truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString()),"events")
        .put("onboardingClient",client).put("gatewayCertificateSha256",peers.identity.certificate));
    source=str(proof.scope(),"sourceId");
    installation=new MappingInstallation(gateway,mock(ExecutionGatewayClient.class),dir.toString(),2000000,dir.toString(),CsvWorkersPostgresTest.apiDirectory(dir),
        peers.ingestionFingerprint,"",peers.tenant,"reader-i","reader-u","/api/internal/v1/onboarding/ingestion-decision",
        "/api/internal/v1/authorization/ingestion-decision",false);
    installation.configureCsv("part-0",CsvWorkersPostgresTest.csvDirectory(dir),"https://exchange.invalid");
    installation.configurePeriodic(peers.profile,repository,peers.identity,null,"",false,true,true);
    when(repository.receive(eq(proof),eq("part-0"),anyLong())).thenReturn(true);
    when(gateway.candidate(any(),any())).thenAnswer(call->CsvWorkersPostgresTest.approved(call.getArgument(0)));
    api=new PeriodicIngress(peers,installation);
  }

  private void preflight(int status,Map<String,Object> claims,String... binding)throws Exception{
    api.sendFor(source,"lot-preflights",proof.body(),proof.hash(),client,MappingAuthority.PREFLIGHT,null,status,claims,binding);
  }

  @Test void activeSpringContextRequiresSeparateDirectoriesAndExchangeOrigin(){
    var apiDir=CsvWorkersPostgresTest.apiDirectory(dir);
    var csvDir=CsvWorkersPostgresTest.csvDirectory(dir);
    var context=new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        .withUserConfiguration(MappingInstallation.class,MappingApi.class,MappingControlApi.class,
            MappingServiceIdentity.class,MappingWorker.class,PeriodicProfile.class,ExecutionGatewayClient.class)
        .withBean(org.springframework.security.oauth2.jwt.JwtDecoder.class,()->PeriodicIngress.DECODER)
        .withBean(PeriodicReservationRepository.class,()->repository)
        .withBean(PeriodicRunRepository.class,()->mock(PeriodicRunRepository.class))
        .withBean(VerticalCursorRepository.class,()->mock(VerticalCursorRepository.class))
        .withBean(PublicationGatewayClient.class,()->gateway)
        .withBean(com.fasterxml.jackson.databind.ObjectMapper.class,()->JSON)
        .withBean(GatewayPacing.class,()->new GatewayPacing(k->null))
        .withBean(RunExecutionRepository.class,()->mock(RunExecutionRepository.class))
        .withPropertyValues("ouf.ingestion.iam.enabled=true","ouf.ingestion.activation.enabled=true",
            "ouf.ingestion.execution.enabled=true","ouf.ingestion.activation.tenant-id="+peers.tenant,
            "ouf.ingestion.activation.gateway-url=https://internal.invalid","ouf.ingestion.activation.token-file=unused",
            "ouf.ingestion.mapping-bundle.enabled=true","ouf.ingestion.mapping-bundle.controls-enabled=true",
            "ouf.ingestion.mapping-bundle.token-directory="+apiDir,"ouf.ingestion.mapping-bundle.csv-token-directory="+csvDir,
            "ouf.ingestion.mapping-bundle.directory="+dir,"ouf.ingestion.mapping-bundle.authority-directory="+dir,
            "ouf.ingestion.mapping-bundle.client-certificate-sha256="+peers.ingestionFingerprint,
            "ouf.ingestion.mapping-bundle.gateway-certificate-sha256="+peers.identity.certificate,
            "ouf.ingestion.mapping-bundle.onboarding-client=owner","ouf.ingestion.mapping-bundle.authorization-client=auth",
            "ouf.ingestion.mapping-bundle.ingestion-reader=reader-i","ouf.ingestion.mapping-bundle.udp-reader=reader-u",
            "ouf.ingestion.mapping-bundle.onboarding-decision-path=/api/internal/v1/onboarding/ingestion-decision",
            "ouf.ingestion.mapping-bundle.authorization-decision-path=/api/internal/v1/authorization/ingestion-decision");
    for(String url:List.of("","https://internal.invalid","http://exchange.invalid","https://exchange.invalid/path"))
      context.withPropertyValues("ouf.ingestion.mapping-bundle.exchange-gateway-url="+url)
          .run(c->assertNotNull(c.getStartupFailure()));
    var wired=context.withPropertyValues("ouf.ingestion.mapping-bundle.exchange-gateway-url=https://exchange.invalid");
    wired.withPropertyValues("ouf.ingestion.mapping-bundle.csv-token-directory="+apiDir)
        .run(c->assertNotNull(c.getStartupFailure()));
    wired.run(c->{
      assertNull(c.getStartupFailure());
      assertTrue(c.getBean(MappingInstallation.class).csvEnabled());
      assertNotNull(c.getBean(MappingWorker.class));
    });
  }

  @Test void noSourceClaimWithoutExactlyOneTrustedBindingIsNeverCsv()throws Exception{
    preflight(403,Map.of());
    preflight(403,Map.of(),"OWNER","OWNER");
    preflight(403,Map.of(),"owner");
    preflight(403,Map.of("source_id",List.of(source)),"OWNER");
    preflight(403,Map.of("source_id",""),"OWNER");
    preflight(403,Map.of("source_id",source),"OWNER");
    preflight(403,Map.of("source_id",source));
    for(var fault:List.of(PeriodicIngress.Fault.CLIENT,PeriodicIngress.Fault.POLICY,PeriodicIngress.Fault.SCOPE,
        PeriodicIngress.Fault.WRONG_CERTIFICATE,PeriodicIngress.Fault.MISSING_CERTIFICATE))
      api.sendFor(source,"lot-preflights",proof.body(),proof.hash(),client,MappingAuthority.PREFLIGHT,fault,403,Map.of(),"OWNER");
    verifyNoInteractions(repository,gateway);
  }

  @Test void explicitDenyWinsOverTheTemplateMember()throws Exception{
    api.denyCsv=true;
    preflight(403,Map.of(),"OWNER");
    verifyNoInteractions(repository,gateway);
  }

  @Test void rejectedOrUnverifiableConfirmationCannotReserve()throws Exception{
    for(String field:List.of("scope","contract","state","mode","candidateHash","evidenceHash","extra","validUntil")){
      doAnswer(call->CsvWorkersPostgresTest.approved(call.getArgument(0)).put(field,"untrusted"))
          .when(gateway).candidate(any(),any());
      preflight(403,Map.of(),"OWNER");
    }
    for(long until:List.of(0L,System.currentTimeMillis()+90000)){
      doAnswer(call->CsvWorkersPostgresTest.approved(call.getArgument(0)).put("validUntil",until))
          .when(gateway).candidate(any(),any());
      preflight(403,Map.of(),"OWNER");
    }
    doThrow(new RuntimePorts.GatewayFailure("HTTP_403",AdapterSpi.ErrorClass.AUTH_ROUTE))
        .when(gateway).candidate(any(),any());
    preflight(403,Map.of(),"OWNER");
    doThrow(new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofMinutes(1)))
        .when(gateway).candidate(any(),any());
    preflight(503,Map.of(),"OWNER");
    verifyNoInteractions(repository);
  }

  @Test void checkRequiresReservationAndFreshProofOfTheSameCandidate()throws Exception{
    String route="mapping-compatibility";
    api.sendFor(source,route,candidate,null,client,MappingAuthority.CHECK,null,403,Map.of(),"OWNER");
    when(repository.csvReserved(proof.scope())).thenReturn(true);
    when(repository.csvSource(peers.tenant,source)).thenReturn(true);
    when(repository.confirmed(proof.scope())).thenReturn(true);
    when(repository.read(proof.scope(),false)).thenReturn(proof);
    api.sendFor(source,route,candidate,null,client,MappingAuthority.CHECK,null,403);
    var mixed=candidate.deepCopy();
    mixed.withObject("/publication").put("environment","other");
    api.sendFor(source,route,mixed,null,client,MappingAuthority.CHECK,null,403,Map.of(),"OWNER");
    verifyNoInteractions(gateway);
    doThrow(new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE))
        .when(gateway).candidate(any(),any());
    api.sendFor(source,route,candidate,null,client,MappingAuthority.CHECK,null,503,Map.of(),"OWNER");
    verify(repository,never()).checked(any(CsvPublication.class),anyLong());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"57P01,503","55P03,503","53300,503","28P01,500","23505,500","08006,500"})
  void databaseFailureIsNeverAPreflightDenial(String state,int status)throws Exception{
    var error=new org.springframework.transaction.CannotCreateTransactionException("tx",
        new org.springframework.jdbc.CannotGetJdbcConnectionException("db",new java.sql.SQLException("fixture",state)));
    doThrow(error).when(repository).receive(eq(proof),eq("part-0"),anyLong());
    preflight(status,Map.of(),"OWNER");
  }

  @Test void ownerApprovalBeforeReservation()throws Exception{
    preflight(200,Map.of(),"OWNER");
    var order=inOrder(gateway,repository);
    order.verify(gateway).candidate(any(),any());
    order.verify(repository).receive(eq(proof),eq("part-0"),anyLong());
  }

  @Test void apiSourceCannotBeRelabelledCsv()throws Exception{
    api.sendFor(peers.source,"lot-preflights",peers.proof.body(),peers.proof.hash(),client,
        MappingAuthority.PREFLIGHT,null,403,Map.of(),"OWNER");
    verifyNoInteractions(repository,gateway);
  }

  @Test void authorizationDenialBeforePositiveCannotReopenTheLot()throws Exception{
    String ref=str(proof.scope(),"bundleRef");
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",peers.tenant)
        .put("sourceId",source).put("bundleRef",ref).put("version",UUID.randomUUID().toString())
        .put("sequence",2).put("authorityVersion",2).put("effectiveAt",Instant.now().minusSeconds(1).toString())
        .put("freshUntil",Instant.now().plusSeconds(120).toString()).put("configRevision",1).put("allowed",false)
        .put("producer","AUTHORIZATION").put("operation","MAPPING_READ").put("withdrawalHead",0)
        .put("scope",arr().add("MAPPING_READ").add(ref).add("reader-i").toString()).put("decisionRef","test");
    String id=str(event,"eventId"),route="row-model/authorization/decisions",cap="ouf.ingestion.authorization.decisions.write";
    String auth=PeriodicIngress.AUTHORIZATION;
    when(repository.csvSource(peers.tenant,source)).thenReturn(true);
    when(repository.control(event,false)).thenReturn(proof);
    api.sendFor(source,route,event,id,client,cap,null,403,Map.of(),"OWNER");
    api.sendFor(source,route,event,id,auth,cap,null,403);
    api.sendFor(source,route,event,id,auth,cap,null,200,Map.of(),"OWNER");
    var positive=event.deepCopy().put("sequence",1).put("authorityVersion",1).put("allowed",true)
        .put("eventId",UUID.randomUUID().toString());
    when(repository.control(positive,true)).thenReturn(proof);
    api.sendFor(source,route,positive,str(positive,"eventId"),auth,cap,null,200,Map.of(),"OWNER");
    assertThrows(IllegalArgumentException.class,()->installation.authority.preventive(proof));
    var lookup=obj().put("eventId",id).put("tenant",peers.tenant).put("sourceId",source).put("bodyHash",h(event));
    api.sendFor(source,route+"/lookup",lookup,id,auth,cap,null,200,Map.of(),"OWNER");
    var collision=event.deepCopy().put("decisionRef","changed");
    when(repository.control(collision,false)).thenReturn(proof);
    api.sendFor(source,route,collision,id,auth,cap,null,409,Map.of(),"OWNER");
  }

  @Test void earlyDenialRequiresReservationAndIsDurable()throws Exception{
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",peers.tenant)
        .put("sourceId",source).put("bundleRef",str(proof.scope(),"bundleRef"))
        .put("version",UUID.randomUUID().toString()).put("sequence",1).put("effectiveAt",Instant.now().toString());
    String id=str(event,"eventId"),route="row-model/onboarding/withdrawals",cap="ouf.ingestion.onboarding.withdrawals.write";
    api.sendFor(source,route,event,id,client,cap,null,403,Map.of(),"OWNER");
    when(repository.csvSource(peers.tenant,source)).thenReturn(true);
    when(repository.control(event,false)).thenReturn(proof);
    api.sendFor(source,route,event,id,client,cap,null,200,Map.of(),"OWNER");
    var lookup=obj().put("eventId",id).put("tenant",peers.tenant).put("sourceId",source).put("bodyHash",h(event));
    api.sendFor(source,route+"/lookup",lookup,id,client,cap,null,200,Map.of(),"OWNER");
    assertThrows(IllegalArgumentException.class,()->installation.authority.preventive(proof));
  }
}
