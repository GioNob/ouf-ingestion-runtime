package it.comune.trieste.ouf.ingestion;
import static org.assertj.core.api.Assertions.*;import java.util.*;import org.junit.jupiter.api.Test;import org.springframework.beans.factory.annotation.Autowired;import org.springframework.boot.test.context.SpringBootTest;import org.springframework.jdbc.core.simple.JdbcClient;import org.springframework.test.context.*;
@SpringBootTest class Postgres17RuntimeTest {
 @DynamicPropertySource static void db(DynamicPropertyRegistry r){r.add("spring.datasource.url",()->required("OUF_ING_DB_URL"));r.add("spring.datasource.username",()->required("OUF_ING_DB_USER"));r.add("spring.datasource.password",()->required("OUF_ING_DB_PASSWORD"));}
 @Autowired JdbcClient sql;@Autowired HistoricalContractService contracts;
 @Test void migrationsCreateDurableStateAndImmutableHistory(){UUID run=UUID.randomUUID(),attempt=UUID.randomUUID();sql.sql("insert into ouf_ingestion.ing_run(run_id,source_id,bundle_id,bundle_version,bundle_checksum,mode,state,correlation_id) values(:r,'s','b','1','sha256:x','MANAGED_ONCE','READY','c')").param("r",run).update();sql.sql("insert into ouf_ingestion.processing_attempt values(:a,:r,'row:1',1,'managed-csv','1','SUCCEEDED',null,transaction_timestamp())").param("a",attempt).param("r",run).update();assertThatThrownBy(()->sql.sql("delete from ouf_ingestion.processing_attempt where attempt_id=:a").param("a",attempt).update()).hasStackTraceContaining("append-only");assertThat(sql.sql("select count(*) from ouf_ingestion.handoff_outbox where run_id=:r").param("r",run).query(Long.class).single()).isZero();}
 @Test void historicalContractDependenciesAndLegalHoldBlockDeletion(){String tenant="tenant-"+UUID.randomUUID(),ref="bundle:7:sha256:pinned";UUID run=UUID.randomUUID();sql.sql("insert into ouf_ingestion.ing_run(run_id,source_id,bundle_id,bundle_version,bundle_checksum,mode,state,correlation_id,tenant_id) values(:r,'s','bundle','7','sha256:pinned','MANAGED_ONCE','SUCCEEDED','c',:t)").param("r",run).param("t",tenant).update();var actor=new TrustedAuthorizationContext.Context("human:records","HUMAN_USER",tenant,Set.of(),"decision://hold");assertThat(contracts.deletionCheck(ref,actor)).containsEntry("removable",false).containsEntry("legalHold",false);assertThatThrownBy(()->contracts.assertRemovable(ref,actor)).hasMessageContaining("409");String free="schema:unused:1";assertThat(contracts.deletionCheck(free,actor)).containsEntry("removable",true);contracts.legalHold(free,"APPLY","retention case",actor,"corr-hold");assertThat(contracts.deletionCheck(free,actor)).containsEntry("removable",false).containsEntry("legalHold",true);contracts.legalHold(free,"RELEASE","case closed",actor,"corr-release");assertThat(contracts.deletionCheck(free,actor)).containsEntry("removable",true).containsEntry("legalHold",false);assertThatThrownBy(()->sql.sql("delete from ouf_ingestion.historical_contract_legal_hold_event where contract_ref=:r").param("r",free).update()).hasStackTraceContaining("append-only");}
 private static String required(String n){String v=System.getenv(n);if(v==null)throw new IllegalStateException(n+" required");return v;}

 @Test @org.springframework.transaction.annotation.Transactional
 void openQuarantinesAreGroupedOnlyWithinTheAuthorizedTenantAndSource()throws Exception{
   var request=new org.springframework.mock.web.MockHttpServletRequest();
   OperationalOwnerAuthorizationTest.actor(true).postProcessRequest(request);
   var actor=new TrustedAuthorizationContext().owner(request,OperationalAwarenessService.QUARANTINES);
   var service=new OperationalAwarenessService(sql);
   String code="BAD_"+UUID.randomUUID().toString().replace("-","").toUpperCase(Locale.ROOT);
   for(int i=0;i<8;i++){
     var id=UUID.randomUUID();
     sql.sql("""
         insert into ouf_ingestion.ing_run(run_id,source_id,bundle_id,bundle_version,bundle_checksum,mode,state,correlation_id,tenant_id)
         values(:id,:source,'b','1','sha256:x','MANAGED_ONCE','READY','c',:tenant)
         """).param("id",id).param("source",i==7?"source-b":"source-a")
         .param("tenant",i==6?"different-tenant":actor.tenantId()).update();
     sql.sql("""
         insert into ouf_ingestion.ing_quarantine(quarantine_id,run_id,source_object_id,reason_code,evidence_ref,
             correlation_id,lifecycle_state,created_at)
         values(:q,:run,'private',:reason,'private','c',:state,:created)
         """).param("q",UUID.randomUUID()).param("run",id).param("reason",code)
         .param("state",List.of("OPEN","RETRY_READY","REPROCESSING","RESOLVED","DISMISSED","SUPERSEDED","OPEN","OPEN").get(i))
         .param("created",new java.sql.Timestamp((10-i)*1000L)).update();
   }
   var result=service.quarantines("source-a",actor);
   assertThat((Collection<?>)result.get("items")).filteredOn("reasonCode",code)
       .singleElement().isEqualTo(new OperationalAwarenessService.OpenQuarantine("source-a",code,java.time.Instant.ofEpochSecond(8),3L));
 }

}
