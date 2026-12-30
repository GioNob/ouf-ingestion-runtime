package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPublicKey;
import java.time.*;
import java.util.*;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.security.authentication.ProviderManager;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationProvider;
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationFilter;
import org.springframework.security.web.context.NullSecurityContextRepository;
import org.springframework.security.web.context.SecurityContextHolderFilter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** In-process servlet requests. Only the issuer, TLS peer and policy material are synthetic. */
final class PeriodicIngress {
  enum Fault { ACTOR, CLIENT, SOURCE, SCOPE, MISSING_CERTIFICATE, WRONG_CERTIFICATE, POLICY, KEY }
  static final String AUTHORIZATION="synthetic-auth";
  private static final String AUDIENCE="synthetic-ingestion";
  private static final String BASE="/api/internal/v1/ingestion/";
  static final NimbusJwtDecoder DECODER=NimbusJwtDecoder.withPublicKey(
      (RSAPublicKey)IngestionIamHttpBoundaryTest.KEY.getPublic()).build();
  static {
    DECODER.setJwtValidator(IngestionIamSecurityConfiguration.validators(IngestionIamHttpBoundaryTest.ISSUER,AUDIENCE));
  }
  private final PeriodicPeers peers;
  private final MockMvc http;
  X509Certificate connection;
  boolean denyCsv;
  LocalAuthorization policy;

  PeriodicIngress(PeriodicPeers peers,MappingInstallation installation){
    this.peers=peers;
    var provider=new JwtAuthenticationProvider(DECODER);
    provider.setJwtAuthenticationConverter(new IngestionIamSecurityConfiguration().ingestionTrustedJwtConverter(AUDIENCE));
    http=MockMvcBuilders.standaloneSetup(
        new MappingControlApi(peers.identity,installation.reservations(),peers.profile,peers.dir.toString(),2000000,"reader-i","reader-u"),
        new MappingApi(installation,peers.identity))
        .addFilters(new SecurityContextHolderFilter(new NullSecurityContextRepository()),
            new BearerTokenAuthenticationFilter(new ProviderManager(provider)),
            new IngestionIamSecurityConfiguration.TrustedPrincipalBridge())
        .setMessageConverters(new MappingJackson2HttpMessageConverter(JSON)).build();
  }

  private JsonNode send(String route,JsonNode body,String key,String client,String capability,Fault fault,int expected)
      throws Exception {
    return sendFor(peers.source,route,body,key,client,capability,fault,expected);
  }
  JsonNode sendFor(String source,String route,JsonNode body,String key,String client,String capability,Fault fault,int expected)
      throws Exception {
    return sendFor(source,route,body,key,client,capability,fault,expected,Map.of("source_id",fault==Fault.SOURCE?"other":source));
  }
  JsonNode sendFor(String source,String route,JsonNode body,String key,String client,String capability,Fault fault,int expected,
                   Map<String,Object> claims,String... binding) throws Exception {
    var reply=exchangeFor(source,route,body,key,client,capability,fault,expected,claims,binding).getResponse();
    return expected==200?parse(reply.getContentAsByteArray()):null;
  }
  MvcResult exchangeFor(String source,String route,JsonNode body,String key,String client,String capability,Fault fault,
                        int expected,Map<String,Object> claims,String... binding) throws Exception {
    var now=Instant.now();
    var engine=new LocalAuthorization(Clock.systemUTC(),Duration.ofHours(1));
    policy=engine;
    var descriptor=new CapabilityDescriptor(capability,"EXECUTE",capability,Set.of(PrincipalContext.ActorType.SERVICE));
    var constraint=new GrantConstraints("ALLOW",null,"source",fault==Fault.POLICY && binding.length==0?"other":source,
        Map.of(),Set.of(),Set.of(),null,Set.of(),null);
    var grant=new Grant("synthetic",capability,peers.tenant,null,client,null,now.minusSeconds(30),now.plusSeconds(600),constraint);
    var grants=new ArrayList<Grant>();
    grants.add(grant);
    if(binding.length>0 && fault!=Fault.POLICY){
      String role=client.equals(AUTHORIZATION)?"authorization":"onboarding";
      String prefix="csv-execution-v2:"+UUID.nameUUIDFromBytes(peers.tenant.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      grants.add(new Grant(prefix+":"+role+":"+capability,capability,peers.tenant,null,client,null,
          now.minusSeconds(30),now.plusSeconds(600),new GrantConstraints("ALLOW",null,"source",null,
          Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null)));
    }
    if(denyCsv)grants.add(new Grant("veto",capability,peers.tenant,null,client,null,now.minusSeconds(30),now.plusSeconds(600),
        new GrantConstraints("DENY",null,"source",source,Map.of("sourceMode","CSV"),null,null,null,null,null)));
    TestAuthorization.install(engine,new PolicyBundle("synthetic",1,now,List.of(descriptor),grants));
    http.getDispatcherServlet().getServletContext().setAttribute(ServletAuthorization.RUNTIME,engine);
    var extra=new HashMap<>(claims);
    extra.put("client_id",fault==Fault.CLIENT?"other":client);
    String bearer=IngestionIamHttpBoundaryTest.token(IngestionIamHttpBoundaryTest.KEY,IngestionIamHttpBoundaryTest.ISSUER,
        AUDIENCE,peers.tenant,fault==Fault.ACTOR?"HUMAN":"SERVICE",
        fault==Fault.SCOPE?capability+" extra":capability,now.plusSeconds(300),
        extra);
    var request=post(BASE+route).secure(true).contentType("application/json").content(canonical(body))
        .header("Authorization","Bearer "+bearer);
    for(String value:binding)request.header("X-OUF-Source-Binding",value);
    if(fault!=Fault.MISSING_CERTIFICATE){
      var leaf=fault==Fault.WRONG_CERTIFICATE?peers.ingestionCertificate:
          connection==null?peers.gatewayCertificate:connection;
      request.requestAttr("jakarta.servlet.request.X509Certificate",new X509Certificate[]{leaf});
    }
    if(key!=null)request.header("Idempotency-Key",fault==Fault.KEY?h(obj()):key);
    return http.perform(request).andExpect(status().is(expected)).andReturn();
  }

  void decision(String producer,JsonNode wire) throws Exception {
    String owner=producer.toLowerCase(Locale.ROOT);
    String client=owner.equals("authorization")?AUTHORIZATION:peers.identity.onboarding;
    String route="row-model/"+owner+"/decisions", capability="ouf.ingestion."+owner+".decisions.write";
    String event=str(wire,"eventId");
    send(route,wire,event,client,capability,Fault.CLIENT,403);
    send(route,wire,event,client,capability,Fault.KEY,403);
    var ack=send(route,wire,event,client,capability,null,200);
    assertEquals(event,str(ack,"eventId"));
    assertEquals(h(wire),str(ack,"bodyHash"));
    assertFalse(ack.required("duplicate").booleanValue());
  }

  private JsonNode preflight(Fault fault,int expected) throws Exception {
    return preflight(peers.proof,fault,expected);
  }
  JsonNode preflight(PeriodicPreflight proof,Fault fault,int expected) throws Exception {
    return send("lot-preflights",proof.body(),proof.hash(),peers.identity.onboarding,
        MappingAuthority.PREFLIGHT,fault,expected);
  }
  void rejectPreflight(Fault fault) throws Exception {preflight(fault,403);}
  void assertDisabled() throws Exception {preflight(null,404);}
  String preflight() throws Exception {return str(preflight(null,200),"preflightHash");}

  void rejectCompatibility() throws Exception {
    send("mapping-compatibility",peers.candidate,null,peers.identity.onboarding,MappingAuthority.CHECK,Fault.SOURCE,403);
  }
  JsonNode compatibility() throws Exception {
    return send("mapping-compatibility",peers.candidate,null,peers.identity.onboarding,MappingAuthority.CHECK,null,200);
  }
}
