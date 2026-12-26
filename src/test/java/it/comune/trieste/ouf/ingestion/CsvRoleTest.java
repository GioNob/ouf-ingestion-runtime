package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CsvRoleTest {
  static LocalAuthorization readers(String tenant,String udp,String... ingestion)throws Exception{
    var engine=new LocalAuthorization(Clock.systemUTC(),Duration.ofHours(1));
    var now=Instant.now();
    String cap=LotRuntime.READ;
    var descriptor=new CapabilityDescriptor(cap,"READ",cap,Set.of(PrincipalContext.ActorType.SERVICE));
    var grants=new ArrayList<Grant>();
    String prefix="csv-execution-v2:"+UUID.nameUUIDFromBytes(tenant.getBytes(java.nio.charset.StandardCharsets.UTF_8))+":";
    for(int i=-1;i<ingestion.length;i++){
      var id=prefix+(i<0?"udp":"ingestion")+":"+cap+(i>0?":2":"");
      grants.add(new Grant(id,cap,tenant,null,i<0?udp:ingestion[i],null,now.minusSeconds(30),now.plusSeconds(600),
          new GrantConstraints("ALLOW",null,"published-configuration",null,
              Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null)));
    }
    TestAuthorization.install(engine,new PolicyBundle("fixture",1,now,List.of(descriptor),grants));
    return engine;
  }

  @org.junit.jupiter.api.Test void activeVetoBeatsTheSecondReaderGrant()throws Exception{
    String tenant=UUID.randomUUID().toString(),client=UUID.randomUUID().toString();
    var engine=readers(tenant,UUID.randomUUID().toString(),UUID.randomUUID().toString(),client);
    CsvServicePolicy.reader(engine,tenant,client);
    var previous=engine.currentSnapshot().bundle();
    var grants=new ArrayList<>(previous.grants());
    var now=Instant.now();
    grants.add(new Grant("veto",LotRuntime.READ,tenant,null,client,null,now.minusSeconds(1),now.plusSeconds(60),
        new GrantConstraints("DENY",null,"published-configuration",null,null,null,null,null,null,null)));
    TestAuthorization.install(engine,new PolicyBundle(previous.bundleId(),2,now,previous.capabilities(),grants));
    assertThrows(SecurityException.class,()->CsvServicePolicy.reader(engine,tenant,client));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void oneStreamAcrossRestartsAndDifferentJsonSpacing(boolean back,@TempDir Path dir){
    var now=Instant.now();
    String tenant=UUID.randomUUID().toString(),bundle=UUID.randomUUID().toString();
    var scope=obj().put("tenant",tenant).put("sourceId",UUID.randomUUID().toString()).put("bundleRef",bundle);
    var event=scope.deepCopy().put("version",UUID.randomUUID().toString()).put("operation","MAPPING_READ")
        .put("producer","AUTHORIZATION").put("configRevision",1).put("allowed",true).put("withdrawalHead",0)
        .put("effectiveAt",now.minusSeconds(1).toString()).put("freshUntil",now.plusSeconds(300).toString())
        .put("decisionRef",UUID.randomUUID().toString());
    var first=UUID.randomUUID().toString();
    int sequence=0;
    for(String reader:List.of(first,UUID.randomUUID().toString(),back?first:UUID.randomUUID().toString())){
      String udp=UUID.randomUUID().toString();
      var inbox=new MappingWithdrawals(new LotJournal(dir,2000000),Clock.systemUTC(),tenant,reader,udp);
      sequence++;
      for(String role:List.of("UDP","INGESTION_RUNTIME")){
        String id=UUID.randomUUID().toString();
        String wire=arr().add("MAPPING_READ").add(bundle).add(role).toString();
        var body=event.deepCopy().put("eventId",id).put("sequence",sequence).put("authorityVersion",sequence)
            .put("scope",sequence==2?wire.replace(",",", "):wire).put("allowed",!"UDP".equals(role));
        // A client where the role belongs is what another version wrote: it closes its source until its correction.
        JsonNode kept=null;
        for(String wrong:List.of(reader,udp)){
          var invalid=body.deepCopy().put("scope",arr().add("MAPPING_READ").add(bundle).add(wrong).toString());
          var refused=assertThrows(RuntimeException.class,()->inbox.exchange("AUTHORIZATION",true,false,invalid,id));
          assertEquals(kept==null?MappingWithdrawals.Unreadable.class:MappingWithdrawals.Collision.class,refused.getClass());
          if(kept==null)kept=invalid;
          assertThrows(MappingWithdrawals.Unreadable.class,()->inbox.check(scope,0));
        }
        var lookup=without(scope,"bundleRef").put("eventId",id).put("bodyHash",h(body));
        assertEquals("ABSENT",str(inbox.exchange("AUTHORIZATION",true,true,lookup,id),"status"));
        var ack=inbox.exchange("AUTHORIZATION",true,false,body,id);
        assertEquals(h(body),str(ack,"bodyHash"));
        assertTrue(inbox.exchange("AUTHORIZATION",true,true,lookup,id).required("duplicate").asBoolean());
      }
      assertEquals(Set.of(scope),inbox.decided(List.of(scope)));
      inbox.check(scope,0);
      assertFalse(inbox.withdrawn(scope));
      if(sequence==3){
        var collision=event.deepCopy().put("eventId",UUID.randomUUID().toString()).put("sequence",2).put("authorityVersion",2)
            .put("scope",arr().add("MAPPING_READ").add(bundle).add("INGESTION_RUNTIME").toString());
        assertThrows(MappingWithdrawals.Collision.class,()->inbox.exchange("AUTHORIZATION",true,false,collision,str(collision,"eventId")));
      }
    }
  }
}
