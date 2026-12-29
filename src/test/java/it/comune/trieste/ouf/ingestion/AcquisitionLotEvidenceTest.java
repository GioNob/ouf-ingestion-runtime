package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.AcquisitionEvidenceRuntimeTest.*;
import static it.comune.trieste.ouf.ingestion.AcquisitionEvidenceService.CAPABILITIES;
import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.*;

class AcquisitionLotEvidenceTest {
  @TempDir Path directory;
  final UUID run=UUID.randomUUID();
  final ObjectNode lot=obj().put("ingestionRunId",run.toString()).put("lotId",UUID.randomUUID().toString())
      .put("sequenceNo",1).put("partitionKey","one");
  final AcquisitionEvidenceApi.Query q=new AcquisitionEvidenceApi.Query("source",run,1,null);
  final PlatformTransactionManager tx=mock(PlatformTransactionManager.class);
  final JdbcClient db=mock(JdbcClient.class);
  final AcquisitionEvidenceService service=new AcquisitionEvidenceService(db,tx,"",1000000);
  final TrustedAuthorizationContext.Context reader=actor(CAPABILITIES);

  static Map<String,Object> csvCounts(AcquisitionEvidenceApi.Query q,AcquisitionEvidenceService.Evidence evidence,String... labels){
    var service=new AcquisitionEvidenceService(mock(JdbcClient.class),mock(PlatformTransactionManager.class),"",1000000);
    var reader=actor(CAPABILITIES,Map.of("module","INGESTION"),Set.of(labels));
    return map(service.project(q,reader,evidence).get("counts"));
  }
  final UUID first=UUID.fromString("11111111-1111-4111-8111-111111111111");
  final UUID second=UUID.fromString("eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee");

  AcquisitionLotEvidenceTest(){
    lot.putObject("scope").put("tenant","tenant-a").put("sourceId","source").put("typeCode","test");
  }
  void stage(ObjectNode s,UUID id,String label){
    var handoffs=s.withArray("handoffs");
    var job=s.withObject("/jobs").putObject("item-"+handoffs.size());
    job.put("receipt","private-receipt").put("ackMs",1000);
    var message=handoffs.addObject();
    message.set("lot",lot);
    var item=message.putObject("item").put("lineageId",id.toString()).put("handoffId",UUID.randomUUID().toString());
    var payload=message.putObject("payload").<ObjectNode>setAll(item).put("ingestionRunId",run.toString());
    payload.putObject("sourceIdentity").put("sourceId","source").put("sourceObjectId","private-id");
    payload.putArray("dataAccessLabels").addObject().put("labelId",label);
    payload.putObject("canonicalPayload").put("urn:title","private-value");
    payload.putObject("codeResolutions").put("urn:code","private-code");
    item.put("payloadHash",h(payload));
  }

  @Test void newCsvWorkerProducesReadableEvidenceWithoutAnIngRun()throws Exception{
    var csv=LotOnceTest.file(directory,3);
    var worker=LotOnceTest.worker(csv,csv.installation,16);
    worker.pollWithTimer(()->0L);
    for(int i=0;i<30 && !csv.lifecycle.state().has("finished");i++)worker.pollWithTimer(()->0L);
    var state=csv.lifecycle.state();
    assertThat(state.path("finished").asBoolean()).isTrue();
    var saved=state.required("lot");
    var scope=saved.required("scope");
    var query=new AcquisitionEvidenceApi.Query(str(scope,"sourceId"),UUID.fromString(str(saved,"ingestionRunId")),50,null);
    var evidence=new AcquisitionLotEvidence(directory,33554432).read(query,str(scope,"tenant"),null);
    assertThat(evidence.run()).containsEntry("lot_state","FINISHED").containsEntry("checkpoint_prefix",3L);
    assertThat(evidence.rows()).hasSize(3).allSatisfy(row->assertThat(row).containsEntry("handoff_state","ACKED"));
    assertThat(evidence.rows().toString()).doesNotContain("Modulo 0","Modulo 1","Modulo 2");
  }

  @Test void journalPagesUseUnsignedOrderAndReceiptDigestWithoutTouchingTheCommittedOrPendingFiles()throws Exception{
    var writer=new LotJournal(directory,1000000);
    String id=LotJournal.partition(lot);
    writer.update(id,s->{
      s.set("lot",lot);
      stage(s,second,"OPEN");
      stage(s,first,"OPEN");
      s.putObject("outcome").putObject("pendingSummary").put("codes",3).put("occurrences",7);
      s.withObject("/jobs").putObject("feed").put("reason","SERVICE").put("due",123);
      return null;
    });
    writer.csvOrigin(lot);
    var log=directory.resolve(id+".lot.log");
    Files.write(log,new byte[]{1,2,3},StandardOpenOption.APPEND);
    var before=Files.readAllBytes(log);
    var lots=new AcquisitionLotEvidence(directory,1000000);
    var page=service.project(q,reader,lots.read(q,"tenant-a",null));
    assertThat(page).containsEntry("nextLineageId",first).containsEntry("partial",true);
    assertThat(map(page.get("counts"))).containsEntry("pending_codes",3L);
    assertThat(map(page.get("run"))).containsEntry("lot_state","WAITING");
    assertThat(rows(page.get("items")).getFirst()).containsEntry("lineage_id",first)
        .containsEntry("downstreamReceiptHash",digest("private-receipt".getBytes()))
        .containsEntry("durableAckRecorded",true).containsEntry("code_resolutions",1);
    assertThat(JSON.writeValueAsString(page)).doesNotContain("private-");
    var next=new AcquisitionEvidenceApi.Query(q.sourceId(),run,1,first);
    var last=service.project(next,reader,lots.read(next,"tenant-a",null));
    assertThat(last).containsEntry("nextLineageId",null).containsEntry("partial",false);
    assertThat(rows(last.get("items")).getFirst()).containsEntry("lineage_id",second);
    assertThat(lots.read(q,"tenant-b",null)).isNull();
    assertThat(lots.read(new AcquisitionEvidenceApi.Query("foreign",run,1,null),"tenant-a",null)).isNull();
    assertThat(Files.readAllBytes(log)).isEqualTo(before);
  }

  @Test void historyDoesNotDiscloseDeniedIdsOrProduceCursorsAndLegacySnapshotIsNeverConverted()throws Exception{
    var state=obj().put("finished",true);
    state.set("lot",lot);
    stage(state,first,"RESTRICTED");
    stage(state,second,"OPEN");
    String id=LotJournal.partition(lot);
    var file=directory.resolve(id+"-"+h(lot.required("lotId")).substring(7)+".history");
    Files.write(file,canonical(state.put("checksum",h(state))));
    var lots=new AcquisitionLotEvidence(directory,1000000);
    var page=service.project(q,reader,lots.read(q,"tenant-a",null));
    assertThat(page).containsEntry("nextLineageId",null).containsEntry("authorization","REDACTED")
        .containsEntry("redactionReasons",List.of("DATA_LABEL_NOT_AUTHORIZED"));
    assertThat(JSON.writeValueAsString(page)).doesNotContain(first.toString(),"RESTRICTED","private-");
    assertThat(directory.toFile().list()).containsExactly(file.getFileName().toString());
  }

  @Test void withdrawalRetainsOnlyCountsAndBulkPromotionIsNotAnAcknowledgment(){
    var writer=new LotJournal(directory,1000000);
    String id=LotJournal.partition(lot);
    writer.update(id,s->{
      s.set("lot",lot);
      s.put("transport","BULK").put("finished",true);
      s.putObject("bundle").putArray("include").addObject().put("dataAccessLabel","OPEN");
      s.putArray("groups").addObject().put("receipt","PROMOTED").put("elements",10);
      return null;
    });
    var lots=new AcquisitionLotEvidence(directory,1000000);
    var page=service.project(q,reader,lots.read(q,"tenant-a",null));
    assertThat(rows(page.get("partitions")).getFirst()).containsEntry("downstreamReceiptRecorded",false)
        .doesNotContainKey("downstreamReceiptHash");
    writer.update(id,s->{
      s.removeAll();
      s.set("lot",lot);
      s.put("revoked",true).put("vertical",true).put("readCount",12);
      s.putObject("reading").put("state","WITHDRAWN");
      s.putObject("interrupted").put("rows",12);
      return null;
    });
    page=service.project(q,reader,lots.read(q,"tenant-a",null));
    assertThat(map(page.get("run"))).containsEntry("lot_state","WITHDRAWN");
    assertThat(map(page.get("counts"))).containsEntry("rows_interrupted",12L);
    assertThat(rows(page.get("items"))).isEmpty();
  }

  @Test void propertyLimitAndHiddenWatermarkAreEnforcedOnTheWire(){
    var properties=java.util.stream.IntStream.range(0,250)
        .mapToObj(i->Map.of("propertyIri","urn:test:"+i,"valueState","VALUE")).toList();
    var item=Map.<String,Object>of("lineage_id",first,"_labels",List.of(Map.of("labelId","OPEN")),"_properties",properties);
    var part=Map.<String,Object>of("committed_handoff_id",second,"_labels",List.of(Map.of("labelId","SENSITIVE")));
    var evidence=new AcquisitionEvidenceService.Evidence(Map.of(),Map.of(),List.of(item),List.of(part),false);
    var page=service.project(q,reader,evidence);
    assertThat(page).containsEntry("partial",true).containsEntry("authorization","REDACTED");
    assertThat(rows(rows(page.get("items")).getFirst().get("mappedProperties"))).hasSize(200);
    assertThat(page.toString()).doesNotContain(second.toString(),"SENSITIVE");
  }

  @Test void overBudgetReplayWaitsAndResumesWithoutCreatingLocks()throws Exception{
    var writer=new LotJournal(directory,1000000);
    var id=LotJournal.partition(lot);
    writer.update(id,s->{s.set("lot",lot);return null;});
    var journal=new LotJournal(directory,1000000);
    var head=directory.resolve(id+".lot");
    var before=Files.readAllBytes(head);
    assertThatThrownBy(()->journal.snapshot(head,System.nanoTime()-1)).isInstanceOf(LotRuntime.Transient.class);
    assertThat(journal.snapshot(head,Long.MAX_VALUE).get("lot")).isEqualTo(lot);
    assertThat(Files.readAllBytes(head)).isEqualTo(before);
  }

  @Test void exactPolicyPrecedesDatabaseAccessAndOutageDoesNotLatch(){
    for(var attrs:List.of(Map.of("sourceRef","another"),Map.of("jobRef",second.toString()))){
      var denied=actor(CAPABILITIES,attrs);
      assertThatThrownBy(()->service.read(q,denied)).hasMessageContaining("403");
    }
    verifyNoInteractions(tx,db);
    when(tx.getTransaction(any())).thenThrow(new CannotCreateTransactionException("unavailable"))
        .thenReturn(new org.springframework.transaction.support.SimpleTransactionStatus());
    when(db.sql(anyString())).thenThrow(new org.springframework.dao.DataAccessResourceFailureException("offline"));
    assertThatThrownBy(()->service.read(q,reader)).isInstanceOf(CannotCreateTransactionException.class);
    assertThatThrownBy(()->service.read(q,reader)).isInstanceOf(org.springframework.dao.DataAccessResourceFailureException.class);
    verify(tx).rollback(any());
  }
}
