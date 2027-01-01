package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static it.comune.trieste.ouf.ingestion.SuapCursorFeed.*;
import com.fasterxml.jackson.databind.*;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.context.*;
import org.springframework.web.server.ResponseStatusException;

@SpringBootTest
class VerticalCursorRuntimeTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired JdbcClient db;
  @Autowired RunExecutionRepository runs;
  @Autowired RunStateRepository states;
  @Autowired ActivationRepository activations;
  @Autowired OperationalAwarenessService awareness;
  @Autowired VerticalCursorRepository cursors;
  @Autowired DurablePipelineRepository durable;
  @Autowired QuarantineService quarantine;
  @Autowired FrozenContractValidator contracts;
  @Autowired ObjectMapper json;
  @Autowired org.springframework.transaction.support.TransactionTemplate tx;
  private final String source="cursor-"+UUID.randomUUID(),tenant="fixture-tenant";
  private List<Map<String,Object>> schemaFields=List.of(Map.of("name","id","type","string","nullable",false,"description","Key"),
      Map.of("name","name","type","string","nullable",false,"description","Name"));
  private Map<String,Object> schemaGeometry;
  private String fields;
  private String approvedFields,tokenlessNext;
  private String retainedFrom;
  private Map<String,Object> provenanceMappings;
  private Map<String,Object> schemaChangeActivation;
  private UUID onboardingVersion;
  private String mode="CURSOR",snapshotId="fixture-snapshot";
  private String configuredEpoch="journal-A";
  private boolean cursorSnapshot;
  private UUID workerInstance=UUID.randomUUID();
  private List<List<Map<String,Object>>> snapshotPages=List.of();
  private final Instant snapshotCut=Instant.ofEpochSecond(60);
  private final UUID schedule=UUID.randomUUID();
  private UUID publication=UUID.randomUUID();
  private String checksum="sha256:fixture";
  private String version="approved",observed="approved",epoch="journal-A";
  private int fetches,itemRequests;
  private boolean revokeAfterRaw;
  private final List<List<Map<String,Object>>> journal=new ArrayList<>();
  private final List<String> requests=new ArrayList<>();
  private final Map<String,RuntimePorts.UdpOutcomePort.Outcome> udp=new LinkedHashMap<>();
  private final List<Map<String,Object>> watermarkRequests=new ArrayList<>();
  private final Map<String,List<RuntimePorts.UdpOutcomePort.Conclusion>> conclusions=new HashMap<>();
  private final List<ConflictReport> conflictReports=new ArrayList<>();
  private record ConflictReport(String handoff,RuntimePorts.UdpOutcomePort.ConflictEvidence evidence){}
  private record OutcomeRead(UUID run,String handoff){}
  private final List<OutcomeRead> outcomeReads=new ArrayList<>();
  private final Map<String,Long> revisions=new HashMap<>();
  private final Map<String,Boolean> retired=new HashMap<>();
  private final List<JsonNode> postedHandoffs=new ArrayList<>();
  private final Map<String,JsonNode> accepted=new HashMap<>();
  private RuntimePorts.GatewayFailure fault;
  private String illegible;
  // What happens, in order: a request to the source, or the first durable effect of a check.
  private final List<String> steps=new ArrayList<>();
  private java.util.function.IntConsumer onRequest=number->{};
  private int sourceRequests;
  private int rawWrites,failRawAt=-1,crashRawAt=-1;
  private RuntimePorts.DataLakePort.Zone crashAfterLake;
  private final Map<String,String> lakeEffects=new HashMap<>();
  private int posts;
  private boolean rollbackAdmission,unavailableIntake,abortDuringIntake;
  private final Set<String> lostByUdp=new HashSet<>();

  @BeforeEach void register(){
    // These tests run real, database-wide claimers against the shared integration test database.
    db.sql("truncate table ouf_ingestion.ing_run cascade").update();
    db.sql("update ouf_ingestion.ing_schedule set state='DISABLED'").update();
    db.sql("update ouf_ingestion.runtime_pressure_policy set state='NORMAL',global_running_limit=128 where policy_key='GLOBAL'").update();
    fields=VerticalCanonicalJson.hash(json.valueToTree(schemaFields));
    db.sql("""
      insert into ouf_ingestion.ing_schedule(schedule_id,tenant_id,source_id,interval_seconds,next_run_at,
        publication_id,publication_enabled,discovery_verified_at) values(:i,:t,:s,60,'infinity',:p,true,clock_timestamp())
      """).param("i",schedule).param("t",tenant).param("s",source).param("p",publication).update();
  }
  @AfterEach void stopFixture(){
    org.springframework.test.util.ReflectionTestUtils.setField(cursors,"schemaChangeEnabled",false);
    if(copyTouched)copySettings(false,2147483648L,67108864,Duration.ofDays(7));
    db.sql("update ouf_ingestion.ing_schedule set state='DISABLED',publication_enabled=false where schedule_id=:s").param("s",schedule).update();
    db.sql("update ouf_ingestion.ing_run set state='PAUSED' where source_id=:s and state in ('RUNNING','DRAINING')")
      .param("s",source).update();
  }
  private ExecutionBundle bundle(){
    var sync=Map.of("bootstrap","FULL_SNAPSHOT","incremental",switch(mode){
      case "WATERMARK" -> "LAST_MODIFIED";
      case "SNAPSHOT" -> "SNAPSHOT_DIFF";
      default -> "CHANGE_TOKEN";
    },"pageSize",pageSize,
      "pollInterval","PT1M","operationalPolicy",Map.of("sourceTimeoutSeconds",20));
    Map<String,Object> extract=new HashMap<>(Map.of("mode","CURSOR","deltaModes",List.of("CURSOR"),"pageSize",pageSize,
        "bootstrap","CURSOR_FROM_START","deletions","EXPLICIT","maxLateness","PT10M","epoch",configuredEpoch,"retention","P7D"));
    extract.put("retainedFrom",null);
    if(cursorSnapshot || !"CURSOR".equals(mode)){
      extract.put("mode",mode);
      extract.put("deltaModes",List.of("SNAPSHOT",mode));
      extract.put("bootstrap","SNAPSHOT");
    }
    var c=new HashMap<String,Object>();
    c.put("extractionProfile",Map.of("sync",extract));c.put("syncProfile",sync);
    c.put("readParameters",Map.of("api",Map.of("collection","places","schemaVersion",version,"fieldsSha256",
        approvedFields==null?fields:approvedFields,
        "deltaMode",mode,"pageSize",pageSize)));
    c.put("adapterId",VerticalSourceAdapter.ID);c.put("adapterProfileRef","adapter://vertical-source/1");
    c.put("identityFields",List.of("id"));c.put("expectedFieldNames",List.of("id","name"));
    c.put("pinnedReferences",List.of("semantic@1"));
    c.put("typeCode","place");c.put("sourceSchemaRef","schema:places:1");c.put("sourceSchemaId","places");
    c.put("sourceSchemaVersion","1");c.put("semanticPublicationSetRef","set:1");c.put("observationPolicy","PROVENANCE_OBSERVED_AT");
    c.put("changeRepresentationProfile",Map.of("mode","FULL_SNAPSHOT"));c.put("adapterRuntimeVersion","1.0.0");
    c.put("propertyMappings",List.of(Map.of("sourceField","name","targetPropertyIri","urn:name","transform","IDENTITY")));
    var published=new HashMap<String,Object>();
    if(onboardingVersion!=null)published.put("createdFromOnboardingVersion",onboardingVersion.toString());
    if(provenanceMappings!=null)published.put("provenanceMappings",provenanceMappings);
    if(schemaChangeActivation!=null)published.put("schemaChangeActivation",schemaChangeActivation);
    if(!published.isEmpty())c.put("publishedBundle",published);
    return new ExecutionBundle("bundle",version,checksum,source,VerticalSourceAdapter.MODE,"gateway://sources/fixture",c);
  }
  private RunExecutionRepository.Claim newRun(){
    return newRun(bundle());
  }
  private RunExecutionRepository.Claim newRun(ExecutionBundle b){
    UUID run=UUID.randomUUID();
    db.sql("""
      insert into ouf_ingestion.ing_run(run_id,source_id,tenant_id,bundle_id,bundle_version,bundle_checksum,mode,phase,state,
        correlation_id,schedule_id,publication_id) values(:r,:s,:t,'bundle',:v,:hash,'FULL_SNAPSHOT',
        'FULL_SNAPSHOT','RUNNING',:corr,:schedule,:pub)
      """).param("r",run).param("s",source).param("t",tenant).param("v",b.bundleVersion()).param("hash",b.checksum()).param("corr",run.toString())
        .param("schedule",schedule).param("pub",publication).update();
    return leasePartition(run);
  }
  private RunExecutionRepository.Claim leasePartition(UUID run){
    var worker=UUID.randomUUID().toString();
    long generation=db.sql("""
      insert into ouf_ingestion.ing_partition(run_id,partition_key,state,lease_owner,lease_generation,lease_until,batch_started_at)
      values(:r,'default','RUNNING',:w,1,clock_timestamp()+interval '2 minutes',clock_timestamp())
      on conflict(run_id,partition_key) do update set lease_owner=:w,lease_generation=ing_partition.lease_generation+1,
        lease_until=clock_timestamp()+interval '2 minutes',batch_started_at=clock_timestamp()
      returning lease_generation
      """).param("r",run).param("w",worker).query(Long.class).single();
    return new RunExecutionRepository.Claim(run,"default",Map.of(),generation,worker);
  }
  private RuntimePorts.SourcePage fetch(String binding,Map<String,Object> parameters,String correlation){
    steps.add("source");
    if("ITEMS".equals(parameters.get("resource"))){itemRequests++;onRequest.accept(++sourceRequests);}
    if(fault!=null)throw fault;
    if(illegible!=null)return new RuntimePorts.SourcePage(illegible.getBytes(java.nio.charset.StandardCharsets.UTF_8),null,null);
    assertThat(binding).isEqualTo("gateway://sources/fixture");
    String collection=(String)parameters.getOrDefault("collection","places");
    if("COLLECTIONS".equals(parameters.get("resource"))){
      var entry=new HashMap<>(Map.of("collection","places","epoch",epoch));
      entry.put("retainedFrom",retainedFrom);
      var independent=new HashMap<>(entry);independent.put("collection","works");
      return new RuntimePorts.SourcePage(toBytes(Map.of("collections",List.of(entry,independent))),null,null);
    }
    if("SCHEMA".equals(parameters.get("resource"))){
      var metadata=new HashMap<>(Map.of("collection",collection,"schemaVersion",observed,"fieldsSha256",fields,"fields",schemaFields));
      metadata.put("geometry",schemaGeometry);
      return new RuntimePorts.SourcePage(toBytes(metadata),observed,epoch);
    }
    if("SNAPSHOT".equals(parameters.get("mode"))){
      String token=(String)parameters.get("cursor");
      int number=token==null?0:token.equals(opaque)?1:Integer.parseInt(token.substring(1));
      boolean more=number+1<snapshotPages.size();
      var page=new LinkedHashMap<String,Object>(Map.of("collection","places","mode","SNAPSHOT","epoch",epoch,
        "schemaVersion",observed,"fieldsSha256",fields,"snapshotId",snapshotId,"snapshotAt",snapshotCut.toString(),
        "snapshotComplete",!more,"hasMore",more,"items",snapshotPages.get(number)));
      page.put("next",more?(number==0 && opaque!=null?opaque:"s"+(number+1)):null);
      if(!more)page.put("resume",Map.of("snapshotAt",snapshotCut.toString(),"cursor","c0",
        "watermark",Map.of("changedSince",snapshotCut.minus(Duration.ofMinutes(10)).toString())));
      return new RuntimePorts.SourcePage(toBytes(page),observed,epoch);
    }
    if("WATERMARK".equals(parameters.get("mode"))){
      assertThat(parameters).doesNotContainKey("afterId");
      String token=(String)parameters.get("cursor");
      int number=token==null?0:Integer.parseInt(token.substring(1));
      boolean more=number+1<journal.size();
      var page=new LinkedHashMap<String,Object>(Map.of("collection","places","mode","WATERMARK","epoch",epoch,
        "schemaVersion",observed,"fieldsSha256",fields,"hasMore",more,"items",number<journal.size()?journal.get(number):List.of()));
      page.put("next",more?"w"+(number+1):null);
      watermarkRequests.add(new LinkedHashMap<>(parameters));
      return new RuntimePorts.SourcePage(toBytes(page),observed,epoch);
    }
    assertThat(parameters).containsEntry("resource","ITEMS").containsEntry("collection",collection).containsEntry("mode","CURSOR");
    String token=(String)parameters.get("cursor");
    int position=token==null?0:Integer.parseInt(token.substring(1));
    requests.add(token);fetches++;
    boolean available=position<journal.size();
    Map<String,Object> page=Map.of("collection",collection,"mode","CURSOR","epoch",epoch,"schemaVersion",observed,
      "fieldsSha256",fields,"items",available?journal.get(position):List.of(),"next",
      token==null && tokenlessNext!=null?tokenlessNext:"c"+(available?position+1:position),
      "hasMore",position+1<journal.size());
    return new RuntimePorts.SourcePage(toBytes(page),observed,epoch);
  }
  private VerticalSourceAdapter runtime(){
    return runtime(new RuntimePorts.GatewaySourcePort(){
      public byte[] fetch(String b,Map<String,Object> p,String c){throw new AssertionError("metadata required");}
      public RuntimePorts.SourcePage fetchPage(String b,Map<String,Object> p,String c,Duration timeout){
        return VerticalCursorRuntimeTest.this.fetch(b,p,c);
      }
    });
  }
  private VerticalSourceAdapter runtime(RuntimePorts.GatewaySourcePort gateway){
    var lake=(RuntimePorts.DataLakePort)(zone,run,id,body,hash,key)->{
      steps.add("check");
      if(zone==RuntimePorts.DataLakePort.Zone.RAW && rawWrites++==failRawAt)
        throw new RuntimePorts.GatewayFailure("ING_LAKE_TRANSPORT_UNCONFIRMED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      if(revokeAfterRaw && zone==RuntimePorts.DataLakePort.Zone.RAW)
        db.sql("update ouf_ingestion.ing_schedule set publication_enabled=false where schedule_id=:s").param("s",schedule).update();
      var previous=lakeEffects.putIfAbsent(key,hash);
      if(previous!=null)assertThat(hash).isEqualTo(previous);
      if(zone==RuntimePorts.DataLakePort.Zone.RAW && rawWrites-1==crashRawAt)throw new AssertionError("fixture crash during RAW persistence");
      if(zone==crashAfterLake){crashAfterLake=null;throw new AssertionError("fixture crash after "+zone);}
      return new RuntimePorts.DataLakePort.Receipt("lake:"+key,true);
    };
    var pipe=new CanonicalRecordPipeline(json,contracts,durable,quarantine,lake);
    var storage=cursors;
    if(rollbackAdmission){
      storage=mock(VerticalCursorRepository.class,org.mockito.AdditionalAnswers.delegatesTo(cursors));
      doAnswer(call->{
        tx.executeWithoutResult(status->{
          cursors.admit(call.getArgument(0),call.getArgument(1),call.getArgument(2),call.getArgument(3),call.getArgument(4));
          status.setRollbackOnly();
        });
        throw new AssertionError("fixture crash before admission commit");
      }).when(storage).admit(any(),any(),any(),any(),any());
    }
    if(stopBeforeChecks){
      storage=mock(VerticalCursorRepository.class,org.mockito.AdditionalAnswers.delegatesTo(cursors));
      doThrow(new AssertionError("fixture stop before the checks")).when(storage).copiedPage(any(),any(),any());
    }
    if(stopBeforeAbandon){
      storage=mock(VerticalCursorRepository.class,org.mockito.AdditionalAnswers.delegatesTo(cursors));
      doThrow(new AssertionError("fixture stop before abandon")).when(storage).abandonCopy(any(),any());
    }
    var worker=new VerticalPollWorker(storage,runs,states,pipe,new RuntimePorts.UdpOutcomePort(){
      public Optional<Outcome> read(String t,String s,UUID r,String h){
        assertThat(t).isEqualTo(tenant);assertThat(s).isEqualTo(source);
        outcomeReads.add(new OutcomeRead(r,h));
        if(lostByUdp.contains(h) || !accepted.containsKey(h))throw new UnknownHandoff();
        return Optional.ofNullable(udp.get(h));
      }
      public Status status(String t,String s,UUID r,String h){
        return new Status(read(t,s,r,h),null,null,conclusions.getOrDefault(h,List.of()));
      }
      public void reportConflict(String s,UUID r,String h,ConflictEvidence evidence){
        assertThat(s).isEqualTo(source);
        assertThat(accepted.get(h).path("ingestionRunId").textValue()).isEqualTo(r.toString());
        conflictReports.add(new ConflictReport(h,evidence));
      }
    },workerInstance);
    return new VerticalSourceAdapter(gateway,json,worker);
  }
  private void poll(RunExecutionRepository.Claim claim){
    var adapter=runtime();adapter.worker.poll(adapter,bundle(),claim,claim.runId().toString());
  }
  private void poll(){poll(newRun());}
  private void makeScheduleDue(){
    db.sql("update ouf_ingestion.ing_schedule set next_run_at=clock_timestamp() where schedule_id=:s").param("s",schedule).update();
  }
  private UUID scheduleRun(){
    makeScheduleDue();
    return new RunCoordinator(states,id->{assertThat(id).isEqualTo(source);return bundle();},refs->{}).dispatchOne("scheduler").orElseThrow();
  }
  private RunExecutionWorker execution(){
    return new RunExecutionWorker(runs,b->runtime(),null,null,states,b->assertThat(b.sourceId()).isEqualTo(source));
  }
  private UUID scheduledPoll(){
    UUID run=scheduleRun();assertThat(execution().executeOne("reader")).contains(run);return run;
  }
  private RunLifecycleService controls(){
    return new RunLifecycleService(db,json,refs->{},tx.getTransactionManager());
  }
  private TrustedAuthorizationContext.Context human(){
    return new TrustedAuthorizationContext.Context("fixture-human","HUMAN",tenant,
        Set.of("ingestion.run.resume","ingestion.run.abort"),"decision://fixture");
  }
  private TrustedAuthorizationContext.Context recoveryActor(LocalAuthorization engine)throws Exception{
    String capability="ingestion.run.resume",subject="fixture-human";
    var request=new MockHttpServletRequest();
    var actorType=PrincipalContext.ActorType.HUMAN;
    var principal=new PrincipalContext(subject,tenant,actorType,null,"fixture","issuer","audience",Set.of(capability));
    request.setUserPrincipal(new TrustedPrincipal(principal));
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,engine);
    var now=Instant.now();
    var descriptor=new CapabilityDescriptor(capability,"EXECUTE",capability,Set.of(actorType));
    var grant=new Grant("recovery",capability,tenant,subject,null,null,now.minusSeconds(10),now.plusSeconds(60));
    TestAuthorization.install(engine,new PolicyBundle("recovery",1,now,List.of(descriptor),List.of(grant)));
    return new TrustedAuthorizationContext().owner(request,capability);
  }
  private byte[] toBytes(Object value){try{return json.writeValueAsBytes(value);}catch(Exception e){throw new AssertionError(e);}}
  private Map<String,Object> event(String id,int revision,String op){
    var e=new LinkedHashMap<String,Object>(Map.of("id",id,"revision",revision,"op",op,
      "changedAt",Instant.EPOCH.plusSeconds(revision).toString()));
    if("UPSERT".equals(op))e.put("properties",Map.of("id",id,"name","value-"+revision));
    return e;
  }
  private void deliver(boolean loseAck)throws Exception{
    deliver(loseAck,()->{});
  }
  private void deliver(boolean loseAck,Runnable beforeIntake)throws Exception{
    RuntimePorts.DurableHandoffPort intake=(local,payload,wire)->{
      if(unavailableIntake)throw new RuntimePorts.GatewayFailure("ING_EXECUTION_GATEWAY_UNAVAILABLE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      posts++;
      JsonNode body=json.valueToTree(payload);
      postedHandoffs.add(body);
      assertThat(body.get("handoffId").textValue()).isEqualTo(wire).matches("api:[a-f0-9]{64}");
      beforeIntake.run();
      var first=accepted.putIfAbsent(wire,body);
      if(first==null){
        String id=body.at("/sourceIdentity/sourceObjectId").textValue();
        long rev=Long.parseLong(body.at("/sourceIdentity/sourceRevision").textValue());
        boolean remove="TOMBSTONE".equals(body.get("operation").textValue());
        assertThat(body.has("canonicalPayload")).isEqualTo(!remove);
        String at="ABSENCE".equals(body.at("/apiObservation/kind").textValue())?snapshotCut.toString():Instant.EPOCH.plusSeconds(rev).toString();
        assertThat(body.at("/sourceIdentity/observedAt").textValue()).isEqualTo(at);
        var outcome=RuntimePorts.UdpOutcomePort.Outcome.SUPERSEDED;
        if(rev>revisions.getOrDefault(id,0L)){
          outcome=remove?RuntimePorts.UdpOutcomePort.Outcome.RETIRED:Boolean.TRUE.equals(retired.get(id))
            ?RuntimePorts.UdpOutcomePort.Outcome.REACTIVATED:RuntimePorts.UdpOutcomePort.Outcome.APPLIED;
          revisions.put(id,rev);retired.put(id,remove);
        }
        udp.put(wire,outcome);
      }else assertThat(body).isEqualTo(first);
      if(abortDuringIntake){
        UUID owner=UUID.fromString(body.get("ingestionRunId").textValue());
        tx.executeWithoutResult(status->controls().abort(owner,0,human(),"abort-in-flight"));
      }
      if(loseAck)throw new RuntimePorts.GatewayFailure("ING_EXECUTION_GATEWAY_UNAVAILABLE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      return new RuntimePorts.DurableHandoffPort.Receipt("udp://handoffs/"+wire,true);
    };
    var dispatcher=new VerticalDeliveryDispatcher(db,json,intake,(t,s,r,h)->{
      if(!accepted.containsKey(h) || lostByUdp.contains(h))throw new RuntimePorts.UdpOutcomePort.UnknownHandoff();
      return Optional.empty(); // Durable intake, application still pending.
    });
    db.sql("""
      update ouf_ingestion.api_delivery d set retry_at=clock_timestamp() from ouf_ingestion.ing_run r
      where d.run_id=r.run_id and r.source_id=:s and receipt_ref is null
      """).param("s",source).update();
    for(int i=0;i<10 && dispatcher.dispatchOne();i++){if(loseAck)break;}
    runs.completeDrained();
  }
  private Map<String,Object> state(){
    return state("places");
  }
  private Map<String,Object> state(String collection){
    return db.sql("select * from ouf_ingestion.api_cursor where source_id=:s and collection=:c")
        .param("s",source).param("c",collection).query().singleRow();
  }
  private void makeReadDue(){
    db.sql("update ouf_ingestion.api_cursor set retry_at=clock_timestamp() where source_id=:s")
        .param("s",source).update();
  }
  private void replacePublication(){
    publication=UUID.randomUUID();
    db.sql("update ouf_ingestion.ing_schedule set publication_id=:p where schedule_id=:s")
        .param("p",publication).param("s",schedule).update();
  }
  private int occurrences(){
    return db.sql("select count(*) from ouf_ingestion.api_occurrence o join ouf_ingestion.api_cursor c using(scope_id) where c.source_id=:s")
      .param("s",source).query(Integer.class).single();
  }

  @Test void suapV3ReplaysTheSameCursorAndHandsOffEachRevisionOnce() throws Exception {
    var feed=new SuapCursorFeed(json,bundle().bindingRef());
    var approved=suapBundle(SCIA,feed.schema(SCIA),Map.of());
    String practice="SCIA-FITT-A", removed="SCIA-FITT-B";
    var presented=feed.upsert(SCIA,practice,1,"RICEVUTA",40);
    var otherPresented=feed.upsert(SCIA,removed,1,"RICEVUTA",25);
    var closed=feed.upsert(SCIA,practice,2,"EVASA",40);
    var otherClosed=feed.upsert(SCIA,removed,2,"EVASA",25);
    var corrected=feed.upsert(SCIA,practice,3,"EVASA",52);
    var deleted=feed.tombstone(removed,3);
    var reopened=feed.upsert(SCIA,practice,4,"RIESAME",52);
    feed.page(SCIA,null,"scia-bootstrap-continuation",true,presented,otherPresented);
    feed.page(SCIA,"scia-bootstrap-continuation","scia-baseline",false,closed,otherClosed);
    // The delta overlaps the bootstrap page at the already admitted closure.
    feed.page(SCIA,"scia-baseline","scia-delta-continuation",true,closed,corrected);
    feed.page(SCIA,"scia-delta-continuation","scia-delta-end",false,deleted,reopened);
    feed.page(SCIA,"scia-delta-end","scia-idle",false);

    var bootstrap=newRun(approved);
    pollSuap(feed,approved,bootstrap);
    pollSuap(feed,approved,leasePartition(bootstrap.runId()));
    assertThat(state(SCIA)).containsEntry("confirmed_cursor",null).containsEntry("last_page",2L);
    deliver(false);
    assertThat(posts).isEqualTo(4);
    var originalClosure=suapHandoff(practice,2);
    assertThat(state(SCIA)).containsEntry("confirmed_cursor",null);

    var interrupted=newRun(approved);
    feed.loseNextItemsReply();
    pollSuap(feed,approved,interrupted);
    assertThat(state(SCIA)).containsEntry("confirmed_cursor","scia-baseline").containsEntry("last_page",2L)
        .containsEntry("retry_run",interrupted.runId()).containsEntry("retry_attempts",1);
    assertThat(occurrences()).isEqualTo(4);

    workerInstance=UUID.randomUUID();
    makeReadDue();
    pollSuap(feed,approved,leasePartition(interrupted.runId()));
    pollSuap(feed,approved,leasePartition(interrupted.runId()));
    var replay=feed.responses(SCIA,"scia-baseline");
    assertThat(replay).hasSize(2).containsOnly(replay.getFirst());
    assertThat(state(SCIA)).containsEntry("confirmed_cursor","scia-baseline").containsEntry("last_page",4L);

    deliver(true); // UDP durably accepts the first resumed handoff, then its transport ACK is lost.
    deliver(false);
    assertThat(posts).isEqualTo(7);
    assertThat(state(SCIA)).containsEntry("confirmed_cursor","scia-baseline");
    pollSuap(feed,approved,newRun(approved));
    assertThat(feed.requests(SCIA)).containsExactly(null,"scia-bootstrap-continuation","scia-baseline",
        "scia-baseline","scia-delta-continuation","scia-delta-end");
    assertThat(state(SCIA)).containsEntry("confirmed_cursor","scia-idle").containsEntry("confirmed_page",5L)
        .containsEntry("block_code",null).containsEntry("incident_id",null);

    // The receipt map itself deduplicates by handoff ID, so count actual POSTs for this revision.
    assertThat(postedHandoffs).as("UDP POSTs for the replayed closure")
        .filteredOn(body->body.at("/sourceIdentity/sourceObjectId").asText().equals(practice)
            && body.at("/sourceIdentity/sourceRevision").asInt()==2)
        .containsExactly(originalClosure);
    assertThat(occurrences()).isEqualTo(8);
    assertSuapLedger(SCIA,presented,otherPresented,closed,otherClosed,closed,corrected,deleted,reopened);
    var correction=suapHandoff(practice,3).path("canonicalPayload");
    assertThat(correction.path("urn:fixture:suap:stato_pratica").asText()).isEqualTo("EVASA");
    assertThat(correction.path("urn:fixture:suap:superficie_vendita_mq").asInt()).isEqualTo(52);
    assertThat(correction.path("urn:fixture:suap:data_chiusura_scia").asText()).isEqualTo("1970-01-01");
    var reopening=suapHandoff(practice,4).path("canonicalPayload");
    assertThat(reopening.path("urn:fixture:suap:stato_pratica").asText()).isEqualTo("RIESAME");
    assertThat(reopening.path("urn:fixture:suap:superficie_vendita_mq").asInt()).isEqualTo(52);
    assertThat(reopening.path("urn:fixture:suap:data_chiusura_scia").isNull()).isTrue();
    var tombstone=suapHandoff(removed,3);
    assertThat(tombstone.path("operation").asText()).isEqualTo("TOMBSTONE");
    assertThat(tombstone.has("canonicalPayload")).isFalse();
    assertThat(retired).containsEntry(removed,true).containsEntry(practice,false);
    assertThat(revisions).containsEntry(practice,4L).containsEntry(removed,3L);
  }

  @Test void suapV4FreezesOnlySciaAndResumesFromTheSameCursorAfterRevision() throws Exception {
    pageByPage();
    enableSchemaChange();
    onboardingVersion=UUID.randomUUID();
    var feed=new SuapCursorFeed(json,bundle().bindingRef());
    var originalSchema=feed.schema(SCIA);
    var original=suapBundle(SCIA,originalSchema,Map.of());
    var independent=suapBundle(FUEL,feed.schema(FUEL),Map.of());
    String first="SCIA-FITT-A", last="SCIA-FITT-B", fuel="AUT-FITT-A";
    var presented=feed.upsert(SCIA,first,1,"RICEVUTA",40);
    var otherPresented=feed.upsert(SCIA,last,1,"RICEVUTA",25);
    var closed=feed.upsert(SCIA,first,2,"EVASA",40);
    var otherClosed=feed.upsert(SCIA,last,2,"EVASA",25);
    var fuelPresented=feed.upsert(FUEL,fuel,1,"ISTR",3);
    var fuelClosed=feed.upsert(FUEL,fuel,2,"DEFIN",3);
    feed.page(SCIA,null,"scia-frozen",true,presented,otherPresented);
    feed.page(SCIA,"scia-frozen","scia-delta-end",false,closed,otherClosed);
    feed.page(SCIA,"scia-delta-end","scia-delta-end",false);
    feed.page(FUEL,null,"fuel-baseline",false,fuelPresented);
    feed.page(FUEL,"fuel-baseline","fuel-delta-end",false,fuelClosed);
    feed.page(FUEL,"fuel-delta-end","fuel-idle",false);

    var cycle=newRun(original);
    pollSuap(feed,original,cycle);
    pollSuap(feed,independent,newRun(independent));
    deliver(false);
    feed.addOptionalSciaField();
    var changedSchema=feed.schema(SCIA);
    assertThat(changedSchema.get("schemaVersion")).isNotEqualTo(originalSchema.get("schemaVersion"));
    pollSuap(feed,original,leasePartition(cycle.runId()));
    var frozen=state(SCIA);
    var notice=frozen.get("notice_id");
    assertThat(notice).isNotNull();
    assertThat(frozen).containsEntry("block_code","SCHEMA_CHANGED").containsEntry("confirmed_cursor","scia-frozen")
        .containsEntry("confirmed_page",1L).containsEntry("last_page",1L);
    assertThat(occurrences()).isEqualTo(3);

    var sent=new ArrayList<Map<String,Object>>();
    var gateway=mock(ExecutionGatewayClient.class);
    when(gateway.schemaNoticeV4(eq(source),anyMap())).thenAnswer(call->{
      sent.add(call.getArgument(1));
      return "fixture-owner-notice";
    });
    var notices=new VerticalNoticeDispatcher(db,gateway,json);
    notices.dispatch();
    assertThat(sent).hasSize(1);
    var opening=sent.getFirst();
    assertThat(opening).containsEntry("state","OPEN").containsEntry("collection",SCIA).containsEntry("classification","ADDITIVE")
        .containsEntry("previousFingerprint",originalSchema.get("fieldsSha256").textValue())
        .containsEntry("observedFingerprint",changedSchema.get("fieldsSha256").textValue())
        .containsEntry("differences",List.of(Map.of("field",EXTRA_FIELD,"change","ADDED")))
        .containsEntry("frozenCheckpointRef","api-position:"+frozen.get("scope_id")+"/1");
    assertThat(db.sql("select frozen_cursor,suspended_cursor,owner_notice_id from ouf_ingestion.api_schema_notice where notice_id=:id")
        .param("id",notice).query().singleRow()).containsEntry("frozen_cursor","scia-frozen")
        .containsEntry("suspended_cursor","scia-frozen").containsEntry("owner_notice_id","fixture-owner-notice");

    workerInstance=UUID.randomUUID();
    pollSuap(feed,original,newRun(original));
    pollSuap(feed,independent,newRun(independent));
    deliver(false);
    pollSuap(feed,independent,newRun(independent));
    assertThat(state(FUEL)).containsEntry("block_code",null).containsEntry("notice_id",null)
        .containsEntry("confirmed_cursor","fuel-idle");
    assertSuapLedger(FUEL,fuelPresented,fuelClosed);
    assertThat(state(SCIA)).containsEntry("notice_id",notice).containsEntry("block_code","SCHEMA_CHANGED")
        .containsEntry("confirmed_cursor","scia-frozen").containsEntry("last_page",1L);
    assertThat(posts).isEqualTo(4);

    var approval=approvalForOpenNotice(notice);
    onboardingVersion=UUID.randomUUID();
    var revised=suapBundle(SCIA,changedSchema,approval);
    replacePublication();
    var resumed=newRun(revised);
    pollSuap(feed,revised,resumed); // Compare the approved revision at the frozen position.
    assertThat(state(SCIA)).containsEntry("notice_id",notice).containsEntry("block_code",null)
        .containsEntry("confirmed_cursor","scia-frozen").containsEntry("last_page",1L);
    pollSuap(feed,revised,leasePartition(resumed.runId()));
    assertThat(feed.requests(SCIA)).containsExactly(null,"scia-frozen","scia-frozen","scia-frozen","scia-frozen");
    var rereads=feed.responses(SCIA,"scia-frozen");
    assertThat(rereads).hasSize(4).containsOnly(rereads.getFirst());
    deliver(false);
    assertThat(posts).isEqualTo(5);
    assertThat(state(SCIA)).containsEntry("notice_id",notice).containsEntry("confirmed_cursor","scia-frozen");
    pollSuap(feed,revised,newRun(revised)); // The first definitive outcome unlocks dispatch of the other item.
    deliver(false);
    String lastWire=suapHandoff(last,2).get("handoffId").textValue();
    var withheld=udp.remove(lastWire);
    assertThat(withheld).isEqualTo(RuntimePorts.UdpOutcomePort.Outcome.APPLIED);
    pollSuap(feed,revised,newRun(revised));
    assertThat(state(SCIA)).containsEntry("notice_id",notice).containsEntry("confirmed_cursor","scia-frozen");
    notices.dispatch();
    assertThat(sent.getLast()).containsEntry("state","UPDATE").containsEntry("incidentKey",opening.get("incidentKey"));

    udp.put(lastWire,withheld);
    pollSuap(feed,revised,newRun(revised));
    assertThat(state(SCIA)).containsEntry("notice_id",null).containsEntry("confirmed_cursor","scia-delta-end");
    notices.dispatch();
    assertThat(sent.stream().map(m->m.get("state"))).containsExactly("OPEN","UPDATE","RESOLVED");
    assertThat(sent.getLast()).containsEntry("incidentKey",opening.get("incidentKey")).containsEntry("reason","REVISION_ACTIVATED");
    assertThat(suapHandoff(first,1).get("publicationRef").textValue()).isEqualTo(CanonicalRecordPipeline.bundleRef(original));
    assertThat(suapHandoff(first,2).get("publicationRef").textValue()).isEqualTo(CanonicalRecordPipeline.bundleRef(revised));
    assertThat(posts).isEqualTo(6);
    assertThat(occurrences()).isEqualTo(6);
    // The retained events are rendered under the new schema, including the newly nullable field.
    var renderedClosed=closed.deepCopy();
    var renderedOtherClosed=otherClosed.deepCopy();
    renderedClosed.withObject("/properties").putNull(EXTRA_FIELD);
    renderedOtherClosed.withObject("/properties").putNull(EXTRA_FIELD);
    assertSuapLedger(SCIA,presented,otherPresented,renderedClosed,renderedOtherClosed);
  }

  private ExecutionBundle suapBundle(String collection,JsonNode schema,Map<String,Object> approval){
    var template=bundle();
    var config=new HashMap<>(template.configuration());
    String schemaVersion=schema.get("schemaVersion").textValue();
    var api=new HashMap<>(PublishedActivation.map(PublishedActivation.map(config,"readParameters"),"api"));
    api.put("collection",collection);
    api.put("schemaVersion",schemaVersion);
    api.put("fieldsSha256",schema.get("fieldsSha256").textValue());
    api.put("pageSize",PAGE_SIZE);
    config.put("readParameters",Map.of("api",api));
    var sync=new HashMap<>(PublishedActivation.map(config,"syncProfile"));
    sync.put("pageSize",PAGE_SIZE);
    config.put("syncProfile",sync);
    var extraction=new HashMap<>(PublishedActivation.map(config,"extractionProfile"));
    var extractionSync=new HashMap<>(PublishedActivation.map(extraction,"sync"));
    extractionSync.put("pageSize",PAGE_SIZE);
    extraction.put("sync",extractionSync);
    config.put("extractionProfile",extraction);
    config.put("sourceSchemaId",collection);
    config.put("sourceSchemaRef","schema:"+collection+":"+schemaVersion);
    config.put("sourceSchemaVersion",schemaVersion);
    config.put("typeCode",collection);
    var mapped=SCIA.equals(collection)?List.of("stato_pratica","superficie_vendita_mq","data_chiusura_scia")
        :List.of("esito_iter","numero_erogatori","data_definizione");
    var expected=new ArrayList<>(mapped);
    expected.add("id");
    config.put("expectedFieldNames",expected);
    config.put("propertyMappings",mapped.stream().map(field->Map.of("sourceField",field,"targetPropertyIri",
        "urn:fixture:suap:"+field,"transform","IDENTITY")).toList());
    if(!approval.isEmpty()){
      var published=new HashMap<>(PublishedActivation.map(config,"publishedBundle"));
      published.put("schemaChangeActivation",approval);
      config.put("publishedBundle",published);
    }
    return new ExecutionBundle(template.bundleId(),schemaVersion,template.checksum(),source,
        template.acquisitionMode(),template.bindingRef(),config);
  }

  private void pollSuap(SuapCursorFeed feed,ExecutionBundle b,RunExecutionRepository.Claim claim){
    var adapter=runtime(feed);
    adapter.worker.poll(adapter,b,claim,claim.runId().toString());
  }

  private JsonNode suapHandoff(String id,int revision){
    var matches=accepted.values().stream().filter(e->e.at("/sourceIdentity/sourceObjectId").asText().equals(id)
        && e.at("/sourceIdentity/sourceRevision").asInt()==revision).toList();
    assertThat(matches).as("UDP handoff for %s revision %s",id,revision).hasSize(1);
    return matches.getFirst();
  }

  private void assertSuapLedger(String collection,JsonNode... expected){
    var ledger=db.sql("""
      select e.handoff_id,coalesce(e.rev4_outcome,e.outcome) outcome
      from ouf_ingestion.api_occurrence o join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
      join ouf_ingestion.api_cursor c on c.scope_id=o.scope_id
      where c.source_id=:s and c.collection=:collection and o.page_no<=c.confirmed_page and not o.rejected
      order by o.page_no,o.item_index
      """).param("s",source).param("collection",collection).query().listOfRows();
    assertThat(ledger).hasSize(expected.length);
    for(int i=0;i<expected.length;i++){
      var item=expected[i];
      var handoff=suapHandoff(item.get("id").textValue(),item.get("revision").intValue());
      assertThat(ledger.get(i)).containsEntry("handoff_id",handoff.get("handoffId").textValue())
          .containsEntry("outcome","DELETE".equals(item.get("op").textValue())?"RETIRED":"APPLIED");
      assertThat(handoff.at("/apiObservation/itemSha256").textValue()).isEqualTo(VerticalSourceAdapter.itemDigest(item));
    }
  }

  @Test void firstRunNeedsConfirmationAndDefinitiveOutcomesBeforeOrdinaryPolls()throws Exception{
    journal.add(List.of(event("edicola",1,"UPSERT")));
    activations.reconcile(activation(null));
    assertThat(states.claimDue("before-confirmation",Duration.ofMinutes(1))).isEmpty();
    assertThat(firstStatus()).containsEntry("reasonCode","SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED");
    assertThat(itemRequests).isZero();
    // Exercise the pre-time-zero upsert shape without a candidate transaction.
    db.sql("update ouf_ingestion.ing_schedule set state='ACTIVE',publication_enabled=true where schedule_id=:s")
      .param("s",schedule).update();
    assertThat(states.claimDue("before-confirmation",Duration.ofMinutes(1))).isEmpty();

    var receipt=UUID.randomUUID();
    var approved=activation(receipt);
    try(var workers=java.util.concurrent.Executors.newFixedThreadPool(2)){
      var first=workers.submit(()->activations.reconcile(approved));
      var duplicate=workers.submit(()->activations.reconcile(approved));
      first.get(10,java.util.concurrent.TimeUnit.SECONDS);
      duplicate.get(10,java.util.concurrent.TimeUnit.SECONDS);
    }
    assertThatThrownBy(()->activations.reconcile(activation(UUID.randomUUID())))
      .hasMessage("ING_TIME_ZERO_RECEIPT_CONFLICT");
    assertThat(firstStatus()).containsEntry("reasonCode","SOURCE_API_TIME_ZERO_RUNNING");
    UUID first=scheduleRun();
    poll(runs.claim("first-run",Duration.ofMinutes(2)).orElseThrow());
    assertThat(firstStatus()).containsEntry("runId",first).containsEntry("reasonCode","SOURCE_API_TIME_ZERO_RUNNING");
    assertThat(states.claimDue("before-outcome",Duration.ofMinutes(1))).isEmpty();
    deliver(false);
    assertThat(firstStatus()).containsEntry("reasonCode","SOURCE_API_TIME_ZERO_RUNNING");
    assertThat(state()).containsEntry("confirmed_cursor",null);
    db.sql("update ouf_ingestion.ing_partition set retry_at=clock_timestamp() where run_id=:r").param("r",first).update();
    poll(runs.claim("after-restart",Duration.ofMinutes(2)).orElseThrow());
    assertThat(firstStatus()).containsEntry("runId",first).containsEntry("reasonCode","SOURCE_API_TIME_ZERO_COMPLETE")
      .containsEntry("udpHandoffConfirmed",true);
    assertThat(state()).containsEntry("confirmed_cursor","c1");
    assertThat(posts).isEqualTo(1);
    activations.reconcile(activation(receipt));
    assertThat(states.claimDue("before-cadence",Duration.ofMinutes(1))).isEmpty();
    assertThat(db.sql("select count(*) from ouf_ingestion.ing_run where source_id=:s")
      .param("s",source).query(Integer.class).single()).isOne();
    UUID delta=scheduledPoll();
    assertThat(delta).isNotEqualTo(first);
    assertThat(firstStatus()).containsEntry("runId",first).containsEntry("reasonCode","SOURCE_API_TIME_ZERO_COMPLETE");
    assertThat(awareness.delta(source,human()).getFirst()).containsEntry("reasonCode","SOURCE_API_DELTA_COMPLETE");
  }

  @Test void confirmedRevisionResumesAnIncompleteFirstRunAfterSchemaDrift()throws Exception{
    journal.add(List.of(event("before",1,"UPSERT")));
    journal.add(List.of(event("after",1,"UPSERT")));
    var originalPublication=publication;
    var originalReceipt=UUID.randomUUID();
    activations.reconcile(activation(originalReceipt));
    var originalRun=scheduledPoll();
    observed="revised";
    poll(runs.claim("schema-drift",Duration.ofMinutes(2)).orElseThrow());
    var notice=state().get("notice_id");
    assertThat(state()).containsEntry("block_code","SCHEMA_CHANGED").containsEntry("confirmed_page",0L);
    activations.reconcile(activation(originalReceipt));
    assertThat(states.run(originalRun)).containsEntry("state","RUNNING");
    deliver(true);

    publication=UUID.randomUUID();
    version=observed;
    activations.reconcile(activation(null,2));
    assertThat(states.claimDue("replacement-without-confirmation",Duration.ofMinutes(1))).isEmpty();
    assertThat(firstStatus()).containsEntry("reasonCode","SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED");
    assertThat(states.run(originalRun)).containsEntry("state","DRAINING");

    activations.reconcile(activation(UUID.randomUUID(),2));
    var revisedRun=scheduledPoll();
    assertThat(revisedRun).isNotEqualTo(originalRun);
    assertThat(state()).containsEntry("confirmed_cursor","c1").containsEntry("notice_id",notice);
    poll(runs.claim("revised-page",Duration.ofMinutes(2)).orElseThrow());
    deliver(false);
    db.sql("update ouf_ingestion.ing_partition set retry_at=clock_timestamp() where run_id=:r").param("r",revisedRun).update();
    poll(runs.claim("revised-outcome",Duration.ofMinutes(2)).orElseThrow());
    assertThat(firstStatus()).containsEntry("runId",revisedRun).containsEntry("reasonCode","SOURCE_API_TIME_ZERO_COMPLETE");
    assertThat(state()).containsEntry("confirmed_cursor","c2").containsEntry("notice_id",null);
    assertThat(posts).isEqualTo(2);
    assertThat(outcomeReads).anyMatch(read->read.run().equals(originalRun));
    assertThat(db.sql("select run_id,receipt_id,checkpoint_ref,completed_at from ouf_ingestion.api_time_zero where publication_id=:p")
      .param("p",originalPublication).query().singleRow()).containsEntry("run_id",originalRun).containsEntry("receipt_id",originalReceipt)
      .containsEntry("checkpoint_ref",null).containsEntry("completed_at",null);
  }

  @Test void aTransientPreflightFailureResumesTheSameFirstRun(){
    activations.reconcile(activation(UUID.randomUUID()));
    // Reconciliation preserves the due date of the pre-created fixture schedule.
    makeScheduleDue();
    var beforeRestart=new RunCoordinator(states,id->bundle(),refs->{
      throw new RuntimePorts.GatewayFailure("ING_EXECUTION_GATEWAY_UNAVAILABLE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    });
    assertThat(beforeRestart.dispatchOne("before-restart")).isEmpty();
    var pending=firstStatus();
    assertThat(pending).containsEntry("run_state","PREFLIGHT").containsEntry("reasonCode","SOURCE_API_TIME_ZERO_RUNNING")
      .containsEntry("error_code","ING_EXECUTION_GATEWAY_UNAVAILABLE");
    assertThat(states.claimDue("before-backoff",Duration.ofMinutes(1))).isEmpty();
    assertThat(scheduleRun()).isEqualTo(pending.get("runId"));
    assertThat(db.sql("select count(*) from ouf_ingestion.ing_run where source_id=:s")
      .param("s",source).query(Integer.class).single()).isOne();
  }

  @Test void activeVerticalScheduleProjectsBlockingIncidentForHumanReview(){
    activations.reconcile(activation(UUID.randomUUID()));
    UUID run=scheduleRun();
    db.sql("select ouf_ingestion.block_handoff(:r)").param("r",run).query().singleRow();
    var started=db.sql("select paused_at from ouf_ingestion.ing_run where run_id=:r")
      .param("r",run).query(java.sql.Timestamp.class).single().toInstant();
    assertThat(firstStatus()).containsEntry("schedule_state","VERTICAL_ACTIVE")
      .containsEntry("scheduleRecoveryAction","HUMAN_SCHEDULE_REVIEW")
      .containsEntry("scheduleDecisionDeadline",started.plus(Duration.ofHours(24)).toString())
      .doesNotContainKey("scheduleRetryAt");
  }

  private Map<String,Object> firstStatus(){
    return awareness.timeZero(source,publication,human()).getFirst();
  }
  private PublishedActivation activation(UUID receipt){
    return activation(receipt,1);
  }
  private PublishedActivation activation(UUID receipt,long sequence){
    var b=bundle();
    var config=new LinkedHashMap<>(b.configuration());
    var sync=new LinkedHashMap<>(PublishedActivation.map(config,"syncProfile"));
    sync.put("retryBackoffSeconds",5);
    sync.put("operationalPolicy",Map.of("sourceTimeoutSeconds",20,"maxRetryAttempts",3,"maxRetryElapsedSeconds",300));
    config.put("syncProfile",sync);
    var extraction=new LinkedHashMap<>(PublishedActivation.map(config,"extractionProfile"));
    extraction.put("runtime",Map.of("execution",Map.of("acquisitionMode",VerticalSourceAdapter.MODE,
      "readParameters",config.get("readParameters"))));
    config.put("extractionProfile",extraction);
    config.put("publishedBundle",Map.of("extractionProfile",extraction));
    var discovered=new ExecutionBundle(b.bundleId(),b.bundleVersion(),b.checksum(),b.sourceId(),"PULL",b.bindingRef(),config);
    return new PublishedActivation(publication,sequence,source,tenant,true,false,60,discovered,receipt);
  }

  @Test void fiftyPollsMatchArrivalLedgerAndImmutableHandoffs()throws Exception{
    var expected=new ArrayList<Map<String,Object>>();
    for(int n=0;n<50;n++){
      String id=" object "+(n/2)+" ";
      var e=event(id,n%2==0?2:1,n%2==0?"DELETE":"UPSERT");
      var arrivals=n%5==0?List.of(e,e):List.of(e);
      expected.addAll(arrivals);journal.add(arrivals);
      if(n==10){
        observed="changed";scheduledPoll();scheduledPoll();
        assertThat(occurrences()).isEqualTo(expected.size()-arrivals.size());
        assertThat(state()).containsEntry("block_code","SCHEMA_CHANGED").containsEntry("confirmed_cursor","c10");
        observed=version;
        UUID resuming=scheduledPoll();assertThat(execution().executeOne("resuming")).contains(resuming);
      }else scheduledPoll();
      assertThat(state()).containsEntry("confirmed_page",(long)n);
      deliver(true);deliver(false);
      assertThat(state()).containsEntry("confirmed_page",(long)n);
    }
    scheduledPoll(); // Reads the last definitive outcome, then commits an empty page.
    assertThat(state()).containsEntry("confirmed_cursor","c50").containsEntry("confirmed_page",51L);
    assertThat(occurrences()).isEqualTo(expected.size());
    var arrivals=db.sql("""
      select e.first_envelope::text from ouf_ingestion.api_occurrence o join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
      join ouf_ingestion.api_cursor c on c.scope_id=o.scope_id where c.source_id=:s order by page_no,item_index
      """).param("s",source).query(String.class).list();
    for(int i=0;i<arrivals.size();i++){
      var envelope=json.readTree(arrivals.get(i));var item=expected.get(i);
      assertThat(envelope.at("/sourceIdentity/sourceObjectId").textValue()).isEqualTo(item.get("id"));
      assertThat(envelope.at("/apiObservation/itemSha256").textValue()).isEqualTo(VerticalSourceAdapter.itemDigest(json.valueToTree(item)));
    }
    assertThat(udp).hasSize(50);
    assertThat(posts).isEqualTo(50); // a pending owner row reconciles the lost transport ACK
    assertThat(udp.values().stream().filter(o->o==RuntimePorts.UdpOutcomePort.Outcome.RETIRED)).hasSize(25);
    assertThat(udp.values().stream().filter(o->o==RuntimePorts.UdpOutcomePort.Outcome.SUPERSEDED)).hasSize(25);
    assertThat(retired.values()).containsOnly(true);
    assertThat(requests.stream().filter(Objects::isNull)).hasSize(1);
    // I1: every arrival covered by the confirmed position has an occurrence whose original has a definitive outcome.
    var covered=db.sql("""
      select e.outcome from ouf_ingestion.api_occurrence o join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
      join ouf_ingestion.api_cursor c on c.scope_id=o.scope_id where c.source_id=:s and o.page_no<=c.confirmed_page
      """).param("s",source).query(String.class).list();
    assertThat(covered).hasSize(expected.size()).doesNotContainNull();
    // I2: one handoff per observation key, and the recorded outcome is the owner's.
    var keys=db.sql("""
      select e.source_object_id||'#'||e.revision,e.handoff_id,e.outcome from ouf_ingestion.api_event e
      join ouf_ingestion.api_cursor c using(scope_id) where c.source_id=:s
      """).param("s",source).query((rs,n)->List.of(rs.getString(1),rs.getString(2),rs.getString(3))).list();
    assertThat(keys.stream().map(List::getFirst).distinct()).hasSize(50);
    for(var key:keys)assertThat(udp.get(key.get(1)).name()).isEqualTo(key.get(2));
    // I5: an UPSERT older than the applied TOMBSTONE stays SUPERSEDED, and the object remains retired.
    for(var key:keys)if(key.getFirst().endsWith("#1"))assertThat(key.get(2)).isEqualTo("SUPERSEDED");
  }

  @Test void restartBetweenPollsNeitherRereadsNorSkips()throws Exception{
    for(int n=0;n<3;n++)journal.add(List.of(event("r"+n,1,"UPSERT")));
    poll();poll();                 // two slots, two runs: pages 0 and 1, each read exactly once
    deliver(false);poll();         // a third run after the outcomes: page 2
    deliver(false);poll();poll();  // the end of the journal is read from the confirmed next, never from the start
    assertThat(requests).containsExactly(null,"c1","c2","c3","c3");
    assertThat(state()).containsEntry("confirmed_cursor","c3").containsEntry("confirmed_page",5L);
    assertThat(accepted).hasSize(3);
  }
  @Test void crashAfterPageSaveAndBetweenAdmissionsResumesTheStoredPage()throws Exception{
    journal.add(List.of(event("k0",1,"UPSERT"),event("k1",1,"UPSERT"),event("k2",1,"DELETE")));
    failRawAt=1;
    var crashed=newRun();
    assertThatThrownBy(()->poll(crashed)).isInstanceOf(RuntimePorts.GatewayFailure.class);
    assertThat(db.sql("select next_index from ouf_ingestion.api_page p join ouf_ingestion.api_cursor c using(scope_id) where c.source_id=:s")
        .param("s",source).query(Integer.class).single()).isEqualTo(1);
    assertThat(occurrences()).isEqualTo(1);
    // A later slot cannot change the idempotency key of the unresolved lake write.
    poll();
    assertThat(occurrences()).isEqualTo(1);
    poll(leasePartition(crashed.runId()));
    assertThat(fetches).isEqualTo(1);
    assertThat(occurrences()).isEqualTo(3);
    deliver(false);poll();
    assertThat(accepted).hasSize(3);
    assertThat(state()).containsEntry("confirmed_cursor","c1").containsEntry("block_code",null);
  }
  @Test void twoWritersNeverShareTheScope(){
    var profile=VerticalSourceAdapter.profile(bundle());
    var first=newRun();var second=newRun();
    var lease=cursors.acquire(first,bundle(),profile).orElseThrow();
    assertThat(cursors.acquire(second,bundle(),profile)).isEmpty();
    cursors.release(lease);
    var successor=cursors.acquire(second,bundle(),profile).orElseThrow();
    assertThat(successor.generation()).isGreaterThan(lease.generation());
    assertThatThrownBy(()->cursors.block(lease,"FENCED")).hasMessage("ING_PARTITION_LEASE_LOST");
    cursors.release(successor);
  }
  @Test void unknownHandoffIsRedeliveredWithTheFirstEnvelope()throws Exception{
    journal.add(List.of(event("lost",1,"UPSERT")));poll();deliver(false);
    String wire=accepted.keySet().iterator().next();
    lostByUdp.add(wire);poll();
    assertThat(db.sql("select receipt_ref is null from ouf_ingestion.api_delivery where handoff_id=:h").param("h",wire)
        .query(Boolean.class).single()).isTrue();
    deliver(false);lostByUdp.clear();poll();
    assertThat(accepted).hasSize(1);
    assertThat(posts).isEqualTo(2);
    assertThat(state()).containsEntry("confirmed_cursor","c1");
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"503,SOURCE_UNAVAILABLE","429,SOURCE_RATE_LIMITED"})
  void unavailableSourceWaitsForRetryAfterWithoutMovingThePosition(int status,RuntimePorts.SourceCode code){
    scheduledPoll();
    fault=new RuntimePorts.SourceFailure(status,code,null,version,epoch,new byte[0],
      AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofSeconds(7));
    UUID run=scheduledPoll();
    var incident=state().get("incident_id");assertThat(incident).isNotNull();
    assertThat(db.sql("select issue_code from ouf_ingestion.runtime_issue where issue_id=:i and status='OPEN'")
        .param("i",incident).query(String.class).single()).isEqualTo("ING_"+code);
    assertThat(state()).containsEntry("retry_attempts",1);
    assertThat(db.sql("select retry_at>=retry_started_at+interval '7 seconds' from ouf_ingestion.api_cursor where source_id=:s")
        .param("s",source).query(Boolean.class).single()).isTrue();
    int before=itemRequests;fault=null;
    assertThat(execution().executeOne("early")).isEmpty();assertThat(itemRequests).isEqualTo(before);
    assertThat(state()).containsEntry("confirmed_cursor","c0").containsEntry("block_code",null);
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15)).until(()->execution().executeOne("due").equals(Optional.of(run)));
    assertThat(itemRequests).isEqualTo(before+1);
    assertThat(state()).containsEntry("retry_attempts",0).containsEntry("incident_id",null).containsEntry("confirmed_page",2L);
    assertThat(db.sql("select count(*) from ouf_ingestion.runtime_issue where source_id=:s and status='OPEN'")
        .param("s",source).query(Integer.class).single()).isZero();
  }
  @Test void emptyPageIsConfirmedAtOnce(){
    poll();
    assertThat(state()).containsEntry("confirmed_page",1L).containsEntry("confirmed_cursor","c0");
    assertThat(db.sql("select confirmed_at is not null from ouf_ingestion.api_page p join ouf_ingestion.api_cursor c using(scope_id) where c.source_id=:s")
        .param("s",source).query(Boolean.class).single()).isTrue();
  }
  @Test void compactionSincePublicationBlocksTokenlessBootstrap(){
    retainedFrom="2026-11-25T09:00:00Z";
    journal.add(List.of(event("survivor",1,"UPSERT")));poll();
    assertThat(state()).containsEntry("block_code","POSITION_LOST").containsEntry("last_page",0L);
    assertThat(lakeEffects).isEmpty();assertThat(occurrences()).isZero();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.EnumSource(RuntimePorts.DataLakePort.Zone.class)
  void lossOfEachLakeReceiptReusesTheOriginalEffect(RuntimePorts.DataLakePort.Zone zone)throws Exception{
    journal.add(List.of(event("lake",1,"UPSERT")));
    crashAfterLake=zone;
    var original=newRun();
    assertThatThrownBy(()->poll(original)).isInstanceOf(AssertionError.class).hasMessage("fixture crash after "+zone);
    assertThat(occurrences()).isZero();
    var atCrash=Map.copyOf(lakeEffects);
    poll();
    assertThat(lakeEffects).isEqualTo(atCrash);
    poll(leasePartition(original.runId()));deliver(false);poll();
    assertThat(lakeEffects).hasSize(3).containsAllEntriesOf(atCrash);
    assertThat(occurrences()).isOne();
    assertThat(state()).containsEntry("confirmed_cursor","c1");
  }

  @Test void revocationAfterRawPreservesItsReceiptAndStopsAllLaterEffects(){
    journal.add(List.of(event("revoked",1,"UPSERT")));revokeAfterRaw=true;
    UUID run=scheduledPoll();
    assertThat(states.run(run)).containsEntry("state","PAUSED").containsEntry("failure_code","ING_ACTIVE_PUBLICATION_CHANGED");
    assertThat(db.sql("select effect from ouf_ingestion.lake_write_evidence where run_id=:r and receipt_ref is not null")
        .param("r",run).query(String.class).list()).containsExactly("raw");
    assertThat(lakeEffects).hasSize(1);assertThat(occurrences()).isZero();
    assertThat(state()).containsEntry("confirmed_page",0L);
  }

  @Test void pausedRunAndRevokedPublicationCannotDispatch()throws Exception{
    journal.add(List.of(event("paused",1,"UPSERT")));var run=newRun();poll(run);
    db.sql("update ouf_ingestion.ing_run set state='PAUSED' where run_id=:r").param("r",run.runId()).update();
    deliver(false);assertThat(posts).isZero();
    db.sql("update ouf_ingestion.ing_run set state='DRAINING' where run_id=:r").param("r",run.runId()).update();
    db.sql("update ouf_ingestion.ing_schedule set publication_enabled=false where schedule_id=:s").param("s",schedule).update();
    deliver(false);assertThat(posts).isZero();
    assertThat(state()).containsEntry("confirmed_page",0L);
  }

  @Test void admissionRollbackLeavesOnlyTheReceiptedLakeEffects()throws Exception{
    journal.add(List.of(event("atomic",1,"UPSERT")));var run=newRun();
    rollbackAdmission=true;
    assertThatThrownBy(()->poll(run)).isInstanceOf(AssertionError.class).hasMessage("fixture crash before admission commit");
    assertThat(lakeEffects).hasSize(3);
    var atCrash=Map.copyOf(lakeEffects);
    assertThat(occurrences()).isZero();
    for(String table:List.of("ing_lineage","processing_attempt","checkpoint_history","api_delivery"))
      assertThat(db.sql("select count(*) from ouf_ingestion."+table+" where run_id=:r").param("r",run.runId())
          .query(Integer.class).single()).as(table).isZero();
    assertThat(db.sql("select count(*) from ouf_ingestion.api_event e join ouf_ingestion.api_cursor c using(scope_id) where c.source_id=:s")
        .param("s",source).query(Integer.class).single()).isZero();
    rollbackAdmission=false;poll(leasePartition(run.runId()));deliver(false);poll();
    assertThat(lakeEffects).isEqualTo(atCrash);assertThat(posts).isOne();
    assertThat(state()).containsEntry("confirmed_cursor","c1");
  }

  @Test void expiredHumanSessionCanBeRenewedBeforeTheSameRetryAfter(){
    fault=new RuntimePorts.SourceFailure(503,RuntimePorts.SourceCode.SOURCE_UNAVAILABLE,null,version,epoch,new byte[0],
        AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofSeconds(12));
    UUID run=scheduledPoll();var incident=state().get("incident_id");var retryAt=state().get("retry_at");
    db.sql("update ouf_ingestion.api_cursor set retry_started_at=clock_timestamp()-interval '25 hours' where source_id=:s")
        .param("s",source).update();
    assertThat(execution().executeOne("initial-expiry")).contains(run);
    assertThat(states.run(run)).containsEntry("failure_code","ING_RETRY_EXHAUSTED");
    controls().resume(run,0,human(),"first",new RunRecoveryBudget.Request(3,1,"SOURCE_REPAIRED"));
    var first=state().get("recovery_session");
    assertThat(first).isNotNull();
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(()->{
      assertThat(execution().executeOne("session-expiry")).isEmpty();
      return "PAUSED".equals(states.run(run).get("state"));
    });
    assertThat(state()).containsEntry("block_code","RETRY_EXHAUSTED").containsEntry("incident_id",incident);
    assertThat(itemRequests).isOne();
    var grant=new RunRecoveryBudget.Request(3,60,"OUTAGE_RECOVERY");
    controls().resume(run,1,human(),"second",grant);
    assertThat(state()).containsEntry("retry_at",retryAt).containsEntry("incident_id",incident).containsEntry("retry_limit",3);
    assertThat(state().get("recovery_session")).isNotNull().isNotEqualTo(first);
    assertThatThrownBy(()->controls().resume(run,1,human(),"duplicate",grant)).isInstanceOf(IllegalStateException.class);
    assertThat(execution().executeOne("early")).isEmpty();
    fault=null;
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(16)).until(()->execution().executeOne("due").equals(Optional.of(run)));
    assertThat(state()).containsEntry("confirmed_cursor","c0").containsEntry("recovery_session",null);
    assertThat(db.sql("select state||':'||attempts from ouf_ingestion.run_recovery_session where run_id=:r order by epoch")
        .param("r",run).query(String.class).list()).containsExactly("EXHAUSTED:0","COMPLETED:1");
    assertThat(db.sql("select status from ouf_ingestion.runtime_issue where source_id=:s")
        .param("s",source).query(String.class).list()).containsExactly("RESOLVED");
    assertThat(db.sql("select detail_json#>>'{previousBudgets,0,retry_attempts}' from ouf_ingestion.audit_event where resource_id=:r and event_type='API_READ_BUDGET_RENEWED' order by detail_json#>>'{previousBudgets,0,retry_attempts}'")
        .param("r",run.toString()).query(String.class).list()).containsExactly("0","1");
  }

  @Test void outOfOrderOutcomesAndEmptyPagesCannotPassTheFirstPendingPage()throws Exception{
    for(int i=0;i<5;i++)journal.add(i==2?List.of():List.of(event("k"+i,1,"UPSERT")));
    for(int i=0;i<5;i++)poll();
    assertThat(requests).containsExactly(null,"c1","c2","c3");
    assertThat(state()).containsEntry("confirmed_page",0L).containsEntry("last_page",4L);
    deliver(false);
    String head=udp.keySet().iterator().next();
    var delayed=udp.remove(head);
    poll();
    assertThat(state()).containsEntry("confirmed_page",0L);
    assertThat(fetches).isEqualTo(4);
    udp.put(head,delayed);poll();
    assertThat(state()).containsEntry("confirmed_cursor","c4").containsEntry("last_page",5L);
    deliver(false);poll();
    assertThat(state()).containsEntry("confirmed_cursor","c5");
  }

  @Test void conflictReturnedByUdpAfterDurableReceiptFreezesThePrefix()throws Exception{
    journal.add(List.of(event("key",1,"UPSERT")));poll();deliver(false);
    var handoff=accepted.keySet().iterator().next();
    udp.put(handoff,RuntimePorts.UdpOutcomePort.Outcome.CONFLICT);
    poll();poll();
    assertThat(fetches).isEqualTo(1);
    assertThat(state()).containsEntry("confirmed_page",0L).containsEntry("block_code","EVENT_CONFLICT");
    assertThat(db.sql("select outcome from ouf_ingestion.api_event where handoff_id=:h")
        .param("h",handoff).query(String.class).single()).isEqualTo("CONFLICT");
  }

  @Test void controlledCopyKeepsItsQuarterHourDeadlineEvenWithCodelistsDisabled(){
    var b=bundle();
    var claim=newRun();
    var lease=cursors.acquire(claim,b,VerticalSourceAdapter.profile(b)).orElseThrow();
    db.sql("""
        update ouf_ingestion.api_cursor set retry_started_at=now()-interval '25 hours',retry_attempts=3,
          retry_at=now()-interval '1 minute' where scope_id=:s
        """).param("s",lease.scope()).update();
    var enabled=new VerticalCursorRepository(db,durable,quarantine,json,runs);
    tx.executeWithoutResult(status->{
      assertThat(enabled.beginRead(lease,true)).isTrue();
      assertThat(enabled.beginRead(lease,true)).isFalse();
      assertThat(enabled.transientFailure(lease,"ING_CODELIST_DEPENDENCY",null)).isTrue();
    });
    assertThat(db.sql("""
        select retry_at between now()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
        from ouf_ingestion.api_cursor where scope_id=:s
        """).param("s",lease.scope()).query(Boolean.class).single()).isTrue();
    cursors.release(lease);
    runs.release(claim);
    var reader=new RunExecutionRepository(db,json);
    assertThat(tx.execute(status->reader.claim("early",Duration.ofMinutes(2))).isEmpty()).isTrue();
    db.sql("update ouf_ingestion.api_cursor set retry_at=now()-interval '1 minute' where scope_id=:s")
        .param("s",lease.scope()).update();
    assertThat(tx.execute(status->reader.claim("due",Duration.ofMinutes(2))).orElseThrow().runId()).isEqualTo(claim.runId());
  }

  @Test void pageAndOutcomeCommitsSurviveRollbackAndReplay()throws Exception{
    journal.add(List.of(event("rollback",1,"UPSERT")));
    var b=bundle();var p=VerticalSourceAdapter.profile(b);
    var claim=newRun();var l=cursors.acquire(claim,b,p).orElseThrow();
    assertThat(cursors.beginRead(l)).isTrue();
    var page=runtime().fetch(b,p,null,"fixture");
    tx.executeWithoutResult(status->{
      cursors.savePage(l,null,page,CanonicalRecordPipeline.bundleRef(b),p.pageSize());
      status.setRollbackOnly();
    });
    assertThat(state()).containsEntry("last_page",0L);
    cursors.savePage(l,null,page,CanonicalRecordPipeline.bundleRef(b),p.pageSize());
    cursors.release(l);
    // The page committed, but no item started. Another run can finish from the persisted bytes.
    poll();deliver(false);
    assertThat(fetches).isEqualTo(1);
    String wire=accepted.keySet().iterator().next();
    var reader=cursors.acquire(newRun(),b,p).orElseThrow();
    tx.executeWithoutResult(status->{
      cursors.outcome(reader,wire,udp.get(wire));
      status.setRollbackOnly();
    });
    assertThat(state()).containsEntry("confirmed_page",0L);
    assertThat(cursors.pending(reader)).extracting(VerticalCursorRepository.Pending::wire).containsExactly(wire);
    cursors.outcome(reader,wire,udp.get(wire));cursors.outcome(reader,wire,udp.get(wire));
    assertThat(state()).containsEntry("confirmed_page",1L).containsEntry("confirmed_cursor","c1");
    assertThat(occurrences()).isOne();
    cursors.release(reader);
  }

  @Test void schemaChangeOnSecondPageDrainsOnlyPreviouslyAdmittedItems()throws Exception{
    journal.add(List.of(event("before",1,"UPSERT")));journal.add(List.of(event("after",1,"UPSERT")));
    var run=newRun();poll(run);
    observed="changed";poll(leasePartition(run.runId()));deliver(false);poll();
    var notice=state().get("notice_id");
    assertThat(state()).containsEntry("confirmed_page",0L).containsEntry("block_code","SCHEMA_CHANGED");
    assertThat(occurrences()).isOne();
    assertThat(db.sql("select observation_polls from ouf_ingestion.api_schema_notice where notice_id=:id")
        .param("id",notice).query(Long.class).single()).isEqualTo(2L);
    assertThat(db.sql("select payload#>>'{observedSchema,fields,0,name}' from ouf_ingestion.api_schema_notice where notice_id=:id")
        .param("id",notice).query(String.class).single()).isEqualTo("id");
    observed=version;var resume=newRun();poll(resume);poll(leasePartition(resume.runId()));
    assertThat(occurrences()).isEqualTo(2);
    assertThat(state()).containsEntry("notice_id",notice);
    deliver(false);poll();
    assertThat(state()).containsEntry("confirmed_cursor","c2").containsEntry("notice_id",null);
    assertThat(accepted.values().stream().map(e->e.at("/sourceIdentity/sourceObjectId").asText()).toList())
        .containsExactlyInAnyOrder("before","after");
  }

  @Test void v4ResumesFromFrozenCursorAndRequiresAllOutcomesOfTheSuspendedPage()throws Exception{
    pageByPage();
    enableSchemaChange();
    journal.add(List.of(event("prefix",1,"UPSERT")));
    journal.add(List.of(event("first",1,"UPSERT"),event("last",1,"UPSERT")));
    var run=newRun();poll(run);
    observed="changed";poll(leasePartition(run.runId()));
    var notice=state().get("notice_id");
    workerInstance=UUID.randomUUID();
    deliver(false);poll();
    assertThat(state()).containsEntry("notice_id",notice).containsEntry("confirmed_page",0L).containsEntry("block_code","SCHEMA_CHANGED");
    assertThat(occurrences()).isOne();
    assertThat(db.sql("select frozen_page,suspended_cursor from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",notice).query().singleRow()).containsEntry("frozen_page",0L).containsEntry("suspended_cursor","c1");

    observed=version;tokenlessNext="rotated-prefix";
    var resume=newRun();poll(resume);poll(leasePartition(resume.runId()));
    assertThat(state()).containsEntry("notice_id",notice).containsEntry("confirmed_cursor","c1");
    poll(leasePartition(resume.runId()));
    deliver(false);
    String wire=accepted.entrySet().stream().filter(e->"last".equals(e.getValue().at("/sourceIdentity/sourceObjectId").asText()))
      .map(Map.Entry::getKey).findFirst().orElseThrow();
    // Withhold the definitive outcome before any poll can persist it.
    var finalOutcome=udp.remove(wire);
    assertThat(finalOutcome).isEqualTo(RuntimePorts.UdpOutcomePort.Outcome.APPLIED);
    poll();
    assertThat(state()).containsEntry("notice_id",notice).containsEntry("confirmed_cursor","c1");
    assertThat(db.sql("""
      select e.outcome from ouf_ingestion.api_event e join ouf_ingestion.api_cursor c using(scope_id)
      where c.source_id=:s and e.source_object_id='first'
      """).param("s",source).query(String.class).single()).isEqualTo("APPLIED");
    udp.put(wire,finalOutcome);poll();
    assertThat(state()).containsEntry("notice_id",null).containsEntry("confirmed_cursor","c2");
    assertThat(db.sql("select payload->>'reason' from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",notice).query(String.class).single()).isEqualTo("SCHEMA_RETURNED");
  }

  @Test void v4FreezesEvenWhenTheOnlyDifferenceIsAnAddedField()throws Exception{
    enableSchemaChange();journal.add(List.of(event("original",1,"UPSERT")));poll();deliver(false);poll();
    approvedFields=fields;
    var descriptors=new ArrayList<>(schemaFields);
    descriptors.add(Map.of("name","zAdded","type","string","description","Optional","nullable",true));
    schemaFields=descriptors;fields=VerticalCanonicalJson.hash(json.valueToTree(schemaFields));
    journal.add(List.of(event("not-admitted",1,"UPSERT")));poll();
    assertThat(state()).containsEntry("block_code","SCHEMA_CHANGED").containsEntry("confirmed_cursor","c1");
    assertThat(occurrences()).isOne();
    assertThat(db.sql("select payload#>>'{differences,0,change}' from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",state().get("notice_id")).query(String.class).single()).isEqualTo("ADDED");
  }

  @Test void v4ReportsAnAddedFieldBeforeAnyApprovedPageHasBeenSaved(){
    enableSchemaChange();approvedFields=fields;
    var descriptors=new ArrayList<>(schemaFields);
    descriptors.add(Map.of("name","zAdded","type","string","description","Optional","nullable",true));
    schemaFields=descriptors;fields=VerticalCanonicalJson.hash(json.valueToTree(schemaFields));
    journal.add(List.of(event("not-admitted",1,"UPSERT")));poll();
    assertThat(state()).containsEntry("block_code","SCHEMA_CHANGED").containsEntry("last_page",0L);
    assertThat(occurrences()).isZero();
    assertThat(db.sql("""
      select payload->>'classification' classification,payload#>>'{differences,0,change}' change,
        payload#>>'{differences,0,field}' field from ouf_ingestion.api_schema_notice where notice_id=:id
      """).param("id",state().get("notice_id")).query().singleRow())
      .containsEntry("classification","ADDITIVE").containsEntry("change","ADDED").containsEntry("field","zAdded");
  }

  @Test void v4LeavesAnotherCollectionInTheSameTenantAndSourceIndependent(){
    enableSchemaChange();observed="changed";poll();
    var notice=state().get("notice_id");
    observed=version;journal.add(List.of(event("independent",1,"UPSERT")));
    var b=bundle();
    var config=new HashMap<>(b.configuration());
    var read=new HashMap<>(PublishedActivation.map(PublishedActivation.map(config,"readParameters"),"api"));
    read.put("collection","works");config.put("readParameters",Map.of("api",read));
    var independent=new ExecutionBundle(b.bundleId(),b.bundleVersion(),b.checksum(),b.sourceId(),b.acquisitionMode(),b.bindingRef(),config);
    var claim=newRun();var adapter=runtime();
    adapter.worker.poll(adapter,independent,claim,claim.runId().toString());
    assertThat(state()).containsEntry("notice_id",notice).containsEntry("last_page",0L);
    assertThat(db.sql("""
      select e.source_object_id from ouf_ingestion.api_event e join ouf_ingestion.api_cursor c using(scope_id)
      where c.source_id=:s and c.collection='works'
      """).param("s",source).query(String.class).single()).isEqualTo("independent");
  }

  @Test void v4CanConfirmTheSuspendedPositionWithinAReplayedPage()throws Exception{
    enableSchemaChange();
    var prefix=event("prefix",1,"UPSERT");var first=event("first",1,"UPSERT");
    journal.add(List.of(prefix));journal.add(List.of(first));
    var run=newRun();poll(run);observed="changed";poll(leasePartition(run.runId()));
    var notice=state().get("notice_id");
    deliver(false);poll();
    observed=version;tokenlessNext="c2";journal.set(0,List.of(prefix,first));
    var resume=newRun();poll(resume);poll(leasePartition(resume.runId()));
    assertThat(state()).containsEntry("notice_id",notice).containsEntry("confirmed_page",0L);
    assertThat(db.sql("select target_page from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",notice).query(Long.class).single()).isEqualTo(2L);
    deliver(false);poll();
    assertThat(state()).containsEntry("notice_id",null).containsEntry("confirmed_cursor","c2");
    assertThat(accepted).hasSize(2);
  }

  @Test void v4ConfirmsAnEmptySuspendedPageOnlyWhenItsNextIsDurable(){
    enableSchemaChange();poll();
    observed="changed";poll();
    var notice=state().get("notice_id");
    assertThat(state()).containsEntry("block_code","SCHEMA_CHANGED").containsEntry("confirmed_cursor","c0");
    observed=version;
    var resume=newRun();poll(resume);
    assertThat(state()).containsEntry("notice_id",notice);
    poll(leasePartition(resume.runId()));
    assertThat(state()).containsEntry("notice_id",null).containsEntry("confirmed_cursor","c0");
    assertThat(db.sql("select payload->>'state' from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",notice).query(String.class).single()).isEqualTo("RESOLVED");
  }

  @Test void v4CancelsSnapshotAndCountsTheFirstConfirmedPageOfTheNewGeneration(){
    enableSchemaChange();mode="SNAPSHOT";
    snapshotPages=List.of(List.of(event("staged",1,"UPSERT")),List.of());
    var run=newRun();poll(run);
    observed="changed";poll(leasePartition(run.runId()));
    var notice=state().get("notice_id");
    assertThat(state()).containsEntry("block_code","SCHEMA_CHANGED").containsEntry("confirmed_page",0L);
    assertThat(occurrences()).isZero();
    assertThat(db.sql("select state from ouf_ingestion.api_snapshot where scope_id=:scope and generation=1")
      .param("scope",state().get("scope_id")).query(String.class).single()).isEqualTo("CANCELLED");
    observed=version;workerInstance=UUID.randomUUID();snapshotId="replacement";snapshotPages=List.of(List.of());
    var resume=newRun();poll(resume);poll(leasePartition(resume.runId()));
    assertThat(state()).containsEntry("notice_id",notice);
    poll(leasePartition(resume.runId()));
    assertThat(state()).containsEntry("notice_id",null);
    assertThat(db.sql("select frozen_generation,target_generation from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",notice).query().singleRow()).containsEntry("frozen_generation",1L).containsEntry("target_generation",2L);
    assertThat(occurrences()).isZero();
  }

  private void enableSchemaChange(){
    org.springframework.test.util.ReflectionTestUtils.setField(cursors,"schemaChangeEnabled",true);
  }

  @Test void v4KeepsOriginalHandoffAndBindsNewRowProvenanceToTheApprovedPublication()throws Exception{
    enableSchemaChange();
    onboardingVersion=UUID.randomUUID();
    var descriptors=new ArrayList<>(schemaFields);
    descriptors.add(Map.of("name","zDate","type","date","nullable",false,"description","Consulted day"));
    schemaFields=descriptors;
    fields=VerticalCanonicalJson.hash(json.valueToTree(schemaFields));
    var original=event("old",1,"UPSERT");
    original.put("properties",Map.of("id","old","name","value-1","zDate","2026-11-10"));
    journal.add(List.of(original));poll();deliver(false);poll();
    var originalWire=accepted.keySet().iterator().next();
    var first=accepted.get(originalWire);
    observed="revised";
    var newEvent=event("new",1,"UPSERT");
    newEvent.put("properties",Map.of("id","new","name","value-1","zDate","2026-11-30"));
    journal.add(List.of(newEvent));poll();
    assertThat(state()).containsEntry("block_code","SCHEMA_CHANGED").containsEntry("confirmed_cursor","c1");
    schemaChangeActivation=approvalForOpenNotice();
    version=observed;publication=UUID.randomUUID();
    provenanceMappings=Map.of("version",1,"mappings",List.of(Map.of("sourceField","zDate","type","CONSULTED_ON","target","ROW")));
    db.sql("update ouf_ingestion.ing_schedule set publication_id=:p where schedule_id=:s").param("p",publication).param("s",schedule).update();
    var resume=newRun();poll(resume);poll(leasePartition(resume.runId()));deliver(false);poll();
    var latest=accepted.values().stream().filter(e->"new".equals(e.at("/sourceIdentity/sourceObjectId").textValue())).findFirst().orElseThrow();
    assertThat(latest.at("/propertyProvenance/row/consultedOn/value").textValue()).isEqualTo("2026-11-30");
    assertThat(latest.path("publicationRef")).isEqualTo(latest.at("/contractRefs/bundleRef")).isNotEqualTo(first.path("publicationRef"));
    assertThat(first.has("propertyProvenance")).isFalse();
    String stored=db.sql("select first_envelope::text from ouf_ingestion.api_event where handoff_id=:id")
      .param("id",originalWire).query(String.class).single();
    assertThat(json.readTree(stored)).isEqualTo(first);
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void newPublicationResumesOnlyAfterMatchingPageCommits(boolean v4)throws Exception{
    if(v4){enableSchemaChange();onboardingVersion=UUID.randomUUID();}
    observed="new";journal.add(List.of(event("a",1,"UPSERT")));poll();
    var notice=state().get("notice_id");assertThat(notice).isNotNull();
    assertThat(awareness.delta(source,human()).getFirst()).containsEntry("reasonCode","NEW_PUBLICATION_REQUIRED")
      .containsEntry("blockCode","SCHEMA_CHANGED").containsKey("observedSchemaRef");
    assertThat(occurrences()).isZero();
    version=observed;publication=UUID.randomUUID();
    db.sql("update ouf_ingestion.ing_schedule set publication_id=:p where schedule_id=:s").param("p",publication).param("s",schedule).update();
    if(v4){
      poll();
      assertThat(state()).containsEntry("notice_id",notice).containsEntry("block_code","SCHEMA_CHANGED")
        .containsEntry("confirmed_page",0L);
      assertThat(occurrences()).isZero();

      var approval=approvalForOpenNotice();
      schemaChangeActivation=new HashMap<>(approval);
      schemaChangeActivation.put("observedSchemaRef","api-schema:other");
      publication=UUID.randomUUID();
      db.sql("update ouf_ingestion.ing_schedule set publication_id=:p where schedule_id=:s").param("p",publication).param("s",schedule).update();
      poll();
      assertThat(state()).containsEntry("notice_id",notice).containsEntry("block_code","SCHEMA_CHANGED");
      assertThat(occurrences()).isZero();

      schemaChangeActivation=approval;
      publication=UUID.randomUUID();
      db.sql("update ouf_ingestion.ing_schedule set publication_id=:p where schedule_id=:s").param("p",publication).param("s",schedule).update();
    }
    var run=newRun();poll(run);
    if(v4){
      var approvedPublication=publication;
      var approval=schemaChangeActivation;
      schemaChangeActivation=null;
      checksum="sha256:unrelated";publication=UUID.randomUUID();
      db.sql("update ouf_ingestion.ing_schedule set publication_id=:p where schedule_id=:s").param("p",publication).param("s",schedule).update();
      poll();
      assertThat(state()).containsEntry("notice_id",notice).containsEntry("block_code","SCHEMA_CHANGED");
      assertThat(occurrences()).isZero();

      schemaChangeActivation=approval;
      checksum="sha256:fixture";publication=approvedPublication;
      db.sql("update ouf_ingestion.ing_schedule set publication_id=:p where schedule_id=:s").param("p",publication).param("s",schedule).update();
      poll(leasePartition(run.runId()));
    }
    poll(leasePartition(run.runId()));
    assertThat(state().get("notice_id")).isEqualTo(notice);
    assertThat(awareness.delta(source,human()).getFirst()).containsEntry("reasonCode","SOURCE_API_DELTA_RUNNING");
    deliver(false);poll();
    assertThat(state().get("notice_id")).isNull();
    assertThat(db.sql("select payload->>'reason' from ouf_ingestion.api_schema_notice where notice_id=:n")
        .param("n",notice).query(String.class).single()).isEqualTo("REVISION_ACTIVATED");
  }

  private Map<String,Object> approvalForOpenNotice(){
    return approvalForOpenNotice(state().get("notice_id"));
  }
  private Map<String,Object> approvalForOpenNotice(Object notice){
    return db.sql("""
      select incident_key "incidentKey",payload->>'observedSchemaRef' "observedSchemaRef",payload->>'parentVersionId' "parentVersionId"
      from ouf_ingestion.api_schema_notice where notice_id=:id
      """).param("id",notice).query().singleRow();
  }

  @Test void newerRenderingUpdatesComparisonOnTheSameOpenIncident(){
    poll();
    journal.add(List.of());
    observed="second";
    poll();
    var first=awareness.delta(source,human()).getFirst();
    observed="third";
    poll();
    var latest=awareness.delta(source,human()).getFirst();
    assertThat(latest).containsEntry("incidentKey",first.get("incidentKey")).containsEntry("observationPolls",2L)
      .containsEntry("confirmedCheckpointRef",first.get("confirmedCheckpointRef"));
    assertThat(latest.get("observedSchemaRef")).isNotEqualTo(first.get("observedSchemaRef"));
    assertThat(db.sql("""
      select count(*) from ouf_ingestion.runtime_issue where source_id=:s and issue_code='ING_SCHEMA_CHANGED' and status='OPEN'
      """).param("s",source).query(Integer.class).single()).isOne();
  }

  @Test void firstSuspendedObservationGetsItsOutcomeBeforeTheNextDelivery()throws Exception{
    journal.add(List.of(event("first",1,"UPSERT"),event("second",1,"UPSERT")));
    observed="changed";scheduledPoll();observed=version;
    UUID run=scheduledPoll();assertThat(execution().executeOne("resume")).contains(run);
    assertThat(states.run(run)).containsEntry("state","DRAINING");
    deliver(false);
    String first=accepted.keySet().iterator().next();
    var delayed=udp.remove(first);
    scheduledPoll();deliver(false);
    assertThat(accepted.values()).extracting(e->e.at("/sourceIdentity/sourceObjectId").asText()).containsExactly("first");
    assertThat(state()).containsEntry("confirmed_page",0L);
    udp.put(first,delayed);scheduledPoll();deliver(false);
    assertThat(states.run(run)).containsEntry("state","SUCCEEDED");
    scheduledPoll();assertThat(posts).isEqualTo(2);
    assertThat(state()).containsEntry("confirmed_cursor","c1").containsEntry("notice_id",null);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void publicationChangeReconcilesOldIntakeWithoutSendingUnderOldAuthority(boolean lostAck)throws Exception{
    journal.add(List.of(event("original",1,"UPSERT")));UUID run=scheduledPoll();
    if(lostAck)deliver(true);
    replacePublication();
    scheduledPoll();deliver(false);
    if(lostAck){
      assertThat(states.run(run)).containsEntry("state","SUCCEEDED");
      assertThat(state()).containsEntry("block_code",null).containsEntry("confirmed_cursor","c1");
      assertThat(posts).isOne();
    }else{
      assertThat(state()).containsEntry("block_code","API_DELIVERY_RECONCILIATION").containsEntry("confirmed_page",0L);
      assertThat(posts).isZero();
      assertThat(states.run(run)).containsEntry("state","PAUSED");
      tx.executeWithoutResult(status->controls().abort(run,1,human(),"abort-fixture"));
      assertThat(db.sql("select detail_json->>'handoffsWithoutAck' from ouf_ingestion.audit_event where event_type='RUN_ABORTED' and resource_id=:r")
          .param("r",run.toString()).query(String.class).single()).isEqualTo("1");
      assertThat(db.sql("select status from ouf_ingestion.runtime_issue where issue_id=:i")
          .param("i",state().get("incident_id")).query(String.class).single()).isEqualTo("OPEN");
    }
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"false,false","false,true","true,false","true,true"})
  void publicationChangeDuringPostReconcilesIntakeThenOutcome(boolean expiredBeforeGet,boolean loseAck)throws Exception{
    journal.add(List.of(event("in-flight",1,"UPSERT")));
    UUID run=scheduledPoll();
    var delivery=db.sql("select handoff_id,attempts,lease_id,receipt_ref,stop_code from ouf_ingestion.api_delivery where run_id=:r").param("r",run);
    String wire=(String)delivery.query().singleRow().get("handoff_id");
    var read=new OutcomeRead(run,wire);
    deliver(loseAck,()->{
      replacePublication();
      if(expiredBeforeGet)db.sql("update ouf_ingestion.api_delivery set retry_at=clock_timestamp()-interval '1 second' where run_id=:r")
          .param("r",run).update();
      var inFlight=delivery.query().singleRow();
      assertThat(inFlight.get("lease_id")).isNotNull();
      assertThat(inFlight).containsEntry("attempts",1).containsEntry("receipt_ref",null).containsEntry("stop_code",null);
      UUID reader=scheduledPoll(); // The original POST has yet to reach UDP.
      assertThat(state()).containsEntry("retry_run",reader).containsEntry("retry_attempts",1)
          .containsEntry("block_code",null).containsEntry("confirmed_page",0L);
      assertThat(execution().executeOne("restarted-before-retry")).isEmpty();
      assertThat(outcomeReads).containsExactly(read);
      assertThat(delivery.query().singleRow()).isEqualTo(inFlight);
      assertThat(states.run(run)).containsEntry("state","DRAINING");
      assertThat(itemRequests).isOne();
    });
    assertThat(delivery.query().singleRow()).containsEntry("receipt_ref",expiredBeforeGet || loseAck?null:"udp://handoffs/"+wire);
    deliver(false);
    assertThat(posts).isOne();
    var definitive=udp.remove(wire);
    assertThat(definitive).isEqualTo(RuntimePorts.UdpOutcomePort.Outcome.APPLIED);
    UUID reader=(UUID)state().get("retry_run");
    makeReadDue();
    assertThat(execution().executeOne("restarted-at-retry")).contains(reader);
    assertThat(delivery.query().singleRow()).containsEntry("receipt_ref","udp://handoffs/"+wire)
        .containsEntry("lease_id",null).containsEntry("stop_code",null);
    assertThat(outcomeReads).containsExactly(read,read);
    assertThat(state()).containsEntry("confirmed_page",0L).containsEntry("confirmed_cursor",null);
    udp.put(wire,definitive);
    scheduledPoll();
    assertThat(outcomeReads).containsExactly(read,read,read);
    assertThat(states.run(run)).containsEntry("state","SUCCEEDED");
    assertThat(state()).containsEntry("block_code",null).containsEntry("confirmed_cursor","c1");
    assertThat(posts).isOne();
  }
  @Test void claimedDeliveryThatNeverReachedUdpStopsReadingAtTheDeadline()throws Exception{
    journal.add(List.of(event("unreceived",1,"UPSERT")));
    UUID original=scheduledPoll();
    unavailableIntake=true;deliver(true);
    String wire=db.sql("select handoff_id from ouf_ingestion.api_delivery where run_id=:r and attempts=1 and receipt_ref is null")
        .param("r",original).query(String.class).single();
    replacePublication();
    UUID reader=scheduledPoll();
    var incident=state().get("incident_id");
    assertThat(incident).isNotNull();
    assertThat(state()).containsEntry("retry_attempts",1).containsEntry("block_code",null);
    db.sql("update ouf_ingestion.api_cursor set retry_started_at=clock_timestamp()-interval '24 hours' where source_id=:s")
        .param("s",source).update();
    assertThat(execution().executeOne("restarted-at-deadline")).contains(reader);
    unavailableIntake=false;deliver(false);
    assertThat(state()).containsEntry("block_code","RETRY_EXHAUSTED").containsEntry("incident_id",incident)
        .containsEntry("retry_attempts",1).containsEntry("confirmed_page",0L);
    assertThat(states.run(reader)).containsEntry("state","PAUSED");
    assertThat(outcomeReads).containsExactly(new OutcomeRead(original,wire));
    assertThat(itemRequests).isOne();assertThat(posts).isZero();
  }
  @Test void supersededMissingHandoffExhaustsOneReadBudgetAndRecoversWithHumanRenewal()throws Exception{
    journal.add(List.of(event("missing",1,"UPSERT")));
    UUID original=scheduledPoll();
    deliver(true);
    String wire=accepted.keySet().iterator().next();
    lostByUdp.add(wire);
    replacePublication();
    UUID reader=scheduledPoll();
    var incident=state().get("incident_id");
    assertThat(incident).isNotNull();
    assertThat(state()).containsEntry("retry_attempts",1).containsEntry("retry_limit",128).containsEntry("retry_seconds",86400L);
    for(int attempt=2;attempt<=128;attempt++){
      makeReadDue();
      assertThat(execution().executeOne("restarted-reader")).contains(reader);
    }
    assertThat(states.run(reader)).containsEntry("state","PAUSED").containsEntry("failure_code","ING_RETRY_EXHAUSTED");
    scheduledPoll();deliver(false);
    assertThat(state()).containsEntry("incident_id",incident).containsEntry("retry_attempts",128)
        .containsEntry("block_code","RETRY_EXHAUSTED").containsEntry("confirmed_page",0L);
    var issues=db.sql("select status from ouf_ingestion.runtime_issue where source_id=:s").param("s",source);
    assertThat(issues.query(String.class).list()).containsExactly("OPEN");
    assertThat(outcomeReads).hasSize(128).containsOnly(new OutcomeRead(original,wire));
    assertThat(states.run(original)).containsEntry("state","DRAINING");
    assertThat(itemRequests).isOne();assertThat(posts).isOne();

    controls().resume(reader,0,human(),"udp-restored",new RunRecoveryBudget.Request(2,60,"UDP_RESTORED"));
    assertThat(state()).containsEntry("incident_id",incident).containsEntry("retry_limit",2);
    lostByUdp.remove(wire);makeReadDue();
    assertThat(execution().executeOne("renewed-reader")).contains(reader);
    assertThat(outcomeReads).hasSize(129).containsOnly(new OutcomeRead(original,wire));
    assertThat(issues.query(String.class).list()).containsExactly("RESOLVED");
    assertThat(state()).containsEntry("confirmed_cursor","c1").containsEntry("block_code",null);
    assertThat(states.run(original)).containsEntry("state","SUCCEEDED");
    assertThat(posts).isOne();
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void exhaustedDeliveryNeedsHumanBudgetAndReconcilesOriginalEnvelope(boolean reachedUdp)throws Exception{
    journal.add(List.of(event("budget",1,"UPSERT")));UUID run=scheduledPoll();
    String envelope=db.sql("select first_envelope::text from ouf_ingestion.api_event join ouf_ingestion.api_delivery using(handoff_id) where run_id=:r")
        .param("r",run).query(String.class).single();
    db.sql("update ouf_ingestion.api_delivery set attempts=127 where run_id=:r").param("r",run).update();
    unavailableIntake=!reachedUdp;deliver(true);
    assertThat(states.run(run)).containsEntry("state","PAUSED").containsEntry("failure_code","ING_HANDOFF_BLOCKED");
    deliver(false);assertThat(posts).isEqualTo(reachedUdp?1:0);
    controls().resume(run,1,human(),"udp-restored",new RunRecoveryBudget.Request(2,60,"UDP_RESTORED"));
    unavailableIntake=false;deliver(false);
    assertThat(accepted).containsOnlyKeys(json.readTree(envelope).get("handoffId").textValue());
    assertThat(accepted.values()).containsExactly(json.readTree(envelope));
    assertThat(posts).isOne();
    assertThat(states.run(run)).containsEntry("state","SUCCEEDED");
    assertThat(db.sql("select attempts from ouf_ingestion.api_delivery where run_id=:r").param("r",run).query(Integer.class).single()).isEqualTo(129);
    scheduledPoll();assertThat(state()).containsEntry("confirmed_cursor","c1");
  }
  private Optional<UUID> probe(){
    var beans=new org.springframework.beans.factory.support.StaticListableBeanFactory(Map.of("controls",controls()));
    return new RunRecoveryProbe(db,json,beans.getBeanProvider(RunLifecycleService.class),tx.getTransactionManager(),Duration.ofHours(1)).probeOne();
  }
  /** Move the recorded instants, never the clock. The audit is append-only by design. */
  private void hourLater(){
    db.sql("update ouf_ingestion.ing_run set paused_at=paused_at-interval '61 minutes',updated_at=updated_at-interval '61 minutes' where source_id=:s")
        .param("s",source).update();
    db.sql("alter table ouf_ingestion.audit_event disable trigger audit_append_only").update();
    db.sql("update ouf_ingestion.audit_event set created_at=created_at-interval '61 minutes' where tenant_id=:t").param("t",tenant).update();
    db.sql("alter table ouf_ingestion.audit_event enable trigger audit_append_only").update();
    db.sql("update ouf_ingestion.ing_schedule set discovery_verified_at=clock_timestamp() where schedule_id=:s").param("s",schedule).update();
    db.sql("update ouf_ingestion.api_delivery set retry_at=clock_timestamp() where receipt_ref is null").update();
    makeReadDue();
  }
  private List<String> sessions(UUID run){
    return db.sql("select state||':'||attempts from ouf_ingestion.run_recovery_session where run_id=:r order by epoch")
        .param("r",run).query(String.class).list();
  }
  private UUID spentDelivery(String id)throws Exception{
    journal.add(List.of(event(id,1,"UPSERT")));UUID run=scheduledPoll();
    db.sql("update ouf_ingestion.api_delivery set started_at=clock_timestamp()-interval '25 hours' where run_id=:r").param("r",run).update();
    unavailableIntake=true;deliver(true);
    assertThat(states.run(run)).containsEntry("state","PAUSED").containsEntry("failure_code","ING_HANDOFF_BLOCKED");
    return run;
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void aDeliveryStoppedByADayOfOutageRestartsAlone(boolean reachedUdp)throws Exception{
    UUID run=spentDelivery("outage");
    if(reachedUdp){
      // UDP had already taken charge of it: only the answer was lost.
      var first=json.readTree(db.sql("select first_envelope::text from ouf_ingestion.api_event join ouf_ingestion.api_delivery using(handoff_id) where run_id=:r")
          .param("r",run).query(String.class).single());
      String wire=first.get("handoffId").textValue();
      accepted.put(wire,first);udp.put(wire,RuntimePorts.UdpOutcomePort.Outcome.APPLIED);
    }
    assertThat(probe()).isEmpty(); // One hour has not passed.
    if(!reachedUdp){
      hourLater();
      assertThat(probe()).contains(run);
      deliver(true); // The same delivery, still refused: no ladder of further attempts.
      assertThat(states.run(run)).containsEntry("state","PAUSED").containsEntry("failure_code","ING_HANDOFF_BLOCKED");
      assertThat(sessions(run)).containsExactly("EXHAUSTED:1");
      assertThat(probe()).isEmpty();
    }
    hourLater();
    assertThat(probe()).contains(run);
    unavailableIntake=false;deliver(false);
    assertThat(posts).isOne(); // UDP recognizes the same identity if it already had it.
    assertThat(accepted).hasSize(1);
    assertThat(states.run(run)).containsEntry("state","SUCCEEDED");
    assertThat(db.sql("select count(*) from ouf_ingestion.audit_event where resource_id=:r and actor_type='HUMAN'")
        .param("r",run.toString()).query(Long.class).single()).isZero();
    scheduledPoll();assertThat(state()).containsEntry("confirmed_cursor","c1");
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"revoked","replaced","aborted","refused","asked to wait"})
  void aStoppedDeliveryIsNeverProbedAgainstADecision(String decision)throws Exception{
    UUID run=spentDelivery("decided");
    switch(decision){
      case "revoked" -> db.sql("update ouf_ingestion.ing_schedule set publication_enabled=false where schedule_id=:s").param("s",schedule).update();
      case "replaced" -> replacePublication();
      case "aborted" -> tx.executeWithoutResult(status->controls().abort(run,1,human(),"abort"));
      case "refused" -> db.sql("update ouf_ingestion.api_delivery set stop_code='ING_EXECUTION_GATEWAY_422' where run_id=:r").param("r",run).update();
      default -> { }
    }
    hourLater();
    if("asked to wait".equals(decision))
      db.sql("update ouf_ingestion.api_delivery set retry_at=clock_timestamp()+interval '3 hours' where run_id=:r").param("r",run).update();
    assertThat(probe()).isEmpty();
    unavailableIntake=false;
    if(!"asked to wait".equals(decision))deliver(false);
    assertThat(posts).isZero();
    assertThat(sessions(run)).isEmpty();
  }
  @Test void abortAuditsAndFencesTheInFlightVerticalHandoff()throws Exception{
    journal.add(List.of(event("in-flight",1,"UPSERT")));UUID run=scheduledPoll();
    abortDuringIntake=true;deliver(false);
    assertThat(states.run(run)).containsEntry("state","ABORTED");
    assertThat(db.sql("select detail_json->>'handoffsWithoutAck',detail_json->>'inFlightHandoffs' from ouf_ingestion.audit_event where resource_id=:r and event_type='RUN_ABORTED'")
        .param("r",run.toString()).query((rs,n)->List.of(rs.getString(1),rs.getString(2))).single()).containsExactly("1","1");
    assertThat(db.sql("select receipt_ref is null and lease_id is null from ouf_ingestion.api_delivery where owner_run=:r")
        .param("r",run).query(Boolean.class).single()).isTrue();
    assertThat(state()).containsEntry("confirmed_page",0L);assertThat(posts).isOne();
  }
  @Test void conflictingOlderEventFreezesPrefixAndKeepsBothProofs()throws Exception{
    var old=event("a",1,"UPSERT");journal.add(List.of(old,event("a",2,"DELETE")));poll();deliver(false);
    old=new LinkedHashMap<>(old);old.put("properties",Map.of("id","a","name","different"));
    journal.add(List.of(old));poll();
    assertThat(state()).containsEntry("block_code","EVENT_CONFLICT").containsEntry("confirmed_cursor","c1");
    var before=fetches;poll();assertThat(fetches).isEqualTo(before);
    assertThat(accepted).hasSize(2);
  }
  @Test void epochAndExpiredCursorKeepLastConfirmedPosition(){
    poll();epoch="new";poll();
    assertThat(state()).containsEntry("block_code","SOURCE_EPOCH_CHANGED").containsEntry("confirmed_cursor","c0");
  }
  @ParameterizedTest
  @ValueSource(booleans={false,true})
  void epochRecoveryDrainsAdmissionsAndPreservesTheAbandonedPage(boolean snapshot)throws Exception{
    var first=event("admitted",1,"UPSERT");
    journal.add(List.of(first,event("unread",2,"UPSERT")));
    crashRawAt=1;
    assertThatThrownBy(this::poll).isInstanceOf(AssertionError.class).hasMessage("fixture crash during RAW persistence");
    crashRawAt=-1;
    var scope=(UUID)state().get("scope_id");
    epoch=configuredEpoch="journal-B";
    cursorSnapshot=snapshot;
    var recovery=newRun();
    poll(recovery);
    assertThat(state()).containsEntry("block_code","SOURCE_EPOCH_CHANGED").containsEntry("confirmed_page",0L);
    var action=snapshot?VerticalCursorRepository.RecoveryAction.RECOVER_SNAPSHOT:
      VerticalCursorRepository.RecoveryAction.BOOTSTRAP_CURSOR;
    var decision=new VerticalCursorRepository.RecoveryDecision((long)state().get("decision_version"),action,
      "new source history",epoch,"NEW_HISTORY",null,null,null,null,null,null);
    var policy=new LocalAuthorization(Clock.systemUTC(),Duration.ofMinutes(5));
    var actor=recoveryActor(policy);
    assertThatThrownBy(()->cursors.recover(recovery.runId(),actor,policy,bundle(),decision))
      .hasMessage("ING_PARTITION_LEASE_LOST");

    deliver(false);
    poll();
    assertThat(accepted).hasSize(1);
    assertThat(state()).containsEntry("confirmed_page",0L);
    cursors.recover(recovery.runId(),actor,policy,bundle(),decision);
    assertThat(db.sql("select cancelled,next_index,confirmed_at from ouf_ingestion.api_page where scope_id=:s and page_no=1")
      .param("s",scope).query().singleRow())
      .containsEntry("cancelled",true).containsEntry("next_index",1).containsEntry("confirmed_at",null);
    assertThat(db.sql("select previous_page,next_epoch from ouf_ingestion.api_position_gap where scope_id=:s")
      .param("s",scope).query().singleRow()).containsEntry("previous_page",0L).containsEntry("next_epoch",epoch);
    journal.clear();
    if(snapshot){
      snapshotPages=List.of(List.of(first));
      poll();
      assertThat(db.sql("select source_object_id,last_revision from ouf_ingestion.api_snapshot_base where scope_id=:s")
        .param("s",scope).query().singleRow()).containsEntry("source_object_id","admitted").containsEntry("last_revision",1L);
      poll();deliver(false);poll();
      assertThat(state()).containsEntry("confirmed_cursor","c0");
    }else{
      journal.add(List.of(first));
      poll();deliver(false);poll();
      assertThat(requests.get(1)).isNull();
      assertThat(state()).containsEntry("confirmed_cursor","c1");
    }
    assertThat(accepted.values()).extracting(body->body.at("/apiObservation/epoch").textValue())
      .containsExactlyInAnyOrder("journal-A",epoch);
  }

  @Test void recoveryRejectsAHumanGrantRevokedWhileWaitingForTheScopeLock()throws Exception{
    poll();
    configuredEpoch=epoch="journal-B";
    var recovery=newRun();
    poll(recovery);
    var before=state();
    var engine=new LocalAuthorization(Clock.systemUTC(),Duration.ofMinutes(5));
    var actor=recoveryActor(engine);
    var resource=new ResourceContext("run",recovery.runId().toString(),tenant,null,
      Map.of("module","INGESTION","sourceRef",source,"jobRef",recovery.runId().toString()));
    assertThat(actor.owner().decide("ingestion.run.resume",resource).allowed()).isTrue();
    var decision=new VerticalCursorRepository.RecoveryDecision((long)before.get("decision_version"),
      VerticalCursorRepository.RecoveryAction.KEEP_PAUSED,"keep paused",null,null,null,null,null,null,null,null);
    String application="delta-decision-"+recovery.runId();
    var policy=engine.currentSnapshot().bundle();
    try(var executor=Executors.newSingleThreadExecutor()){
      var blocked=tx.execute(transaction->{
        db.sql("select 1 from ouf_ingestion.api_cursor where source_id=:s for update")
          .param("s",source).query(Integer.class).single();
        var result=executor.submit(()->tx.executeWithoutResult(other->{
          db.sql("select set_config('application_name',:application,true)").param("application",application).query(String.class).single();
          cursors.recover(recovery.runId(),actor,engine,bundle(),decision);
        }));
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).until(()->db.sql("""
          select exists(select 1 from pg_stat_activity where application_name=:application and cardinality(pg_blocking_pids(pid))>0)
          """).param("application",application).query(Boolean.class).single());
        try{TestAuthorization.install(engine,new PolicyBundle(policy.bundleId(),2,policy.publishedAt(),policy.capabilities(),List.of()));}
        catch(Exception failure){throw new AssertionError(failure);}
        return result;
      });
      assertThatThrownBy(()->blocked.get(10,TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
        .hasCauseInstanceOf(ResponseStatusException.class).hasStackTraceContaining("403 FORBIDDEN");
    }
    assertThat(state()).isEqualTo(before);
    assertThat(db.sql("select count(*) from ouf_ingestion.api_position_decision where scope_id=:s")
      .param("s",before.get("scope_id")).query(Long.class).single()).isZero();
  }
  @Test void expiredCursorNeverResets(){
    poll();fault=new RuntimePorts.SourceFailure(410,RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED,"RETENTION",version,epoch,
      new byte[0],AdapterSpi.ErrorClass.DATA,null);poll();
    assertThat(state()).containsEntry("block_code","POSITION_LOST").containsEntry("confirmed_cursor","c0");
  }
  @ParameterizedTest @ValueSource(booleans={false,true})
  void lostNoticeAckReplaysOpeningAndExpiredPositionKeepsTheNoticeOpen(boolean v4){
    if(v4)enableSchemaChange();
    poll();observed="new";poll();
    var notice=state().get("notice_id");
    var sent=new ArrayList<Map<String,Object>>();
    var gateway=mock(ExecutionGatewayClient.class);
    org.mockito.stubbing.Answer<String> answer=call->{
      Map<String,Object> body=call.getArgument(1);
      sent.add(Map.copyOf(body));
      if(sent.size()==1)throw new RuntimePorts.GatewayFailure("ING_EXECUTION_GATEWAY_UNAVAILABLE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      return "owner-notice";
    };
    if(v4)when(gateway.schemaNoticeV4(eq(source),anyMap())).thenAnswer(answer);
    else doAnswer(call->{answer.answer(call);return null;}).when(gateway).schemaNotice(eq(source),anyMap());
    var dispatcher=new VerticalNoticeDispatcher(db,gateway,json);dispatcher.dispatch();
    poll();
    db.sql("update ouf_ingestion.api_schema_notice set retry_at=clock_timestamp() where notice_id=:n")
        .param("n",notice).update();
    dispatcher.dispatch();dispatcher.dispatch();
    assertThat(sent).hasSize(3);
    assertThat(sent.get(1)).isEqualTo(sent.getFirst()).containsEntry("state","OPEN");
    assertThat(sent.get(2)).containsEntry("state","UPDATE").containsEntry("observationPolls",2);
    fault=new RuntimePorts.SourceFailure(410,RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED,"RETENTION",version,epoch,
        new byte[0],AdapterSpi.ErrorClass.DATA,null);
    poll();dispatcher.dispatch();
    assertThat(sent.getLast()).containsEntry("positionState","POSITION_LOST").containsEntry("state","UPDATE");
    assertThat(awareness.delta(source,human()).getFirst()).containsEntry("reasonCode","POSITION_LOST")
      .containsEntry("nextActor","HUMAN_THS").containsKey("gapFromCheckpointRef");
    assertThat(sent.stream().map(m->m.get("incidentKey")).distinct()).hasSize(1);
    assertThat(state()).containsEntry("notice_id",notice).containsEntry("confirmed_cursor","c0");
    if(v4)assertThat(db.sql("select owner_notice_id from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",notice).query(String.class).single()).isEqualTo("owner-notice");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void v4NoticeIsRetriedAfterADayOfFaultsAndAnOldStopRestarts(boolean oldStop){
    enableSchemaChange();observed="changed";poll();
    var notice=state().get("notice_id");
    db.sql("""
      update ouf_ingestion.api_schema_notice set started_at=clock_timestamp()-interval '25 hours',
        retry_at=clock_timestamp(),attempts=128,stopped=:old where notice_id=:id
      """).param("id",notice).param("old",oldStop).update();
    var gateway=mock(ExecutionGatewayClient.class);
    when(gateway.schemaNoticeV4(eq(source),anyMap()))
        .thenThrow(RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",403,null,null)).thenReturn("owner-notice");
    new VerticalNoticeDispatcher(db,gateway,json).dispatch();
    new VerticalNoticeDispatcher(db,gateway,json).dispatch();
    verify(gateway,times(1)).schemaNoticeV4(eq(source),anyMap());
    assertThat(db.sql("select stopped,retry_at between clock_timestamp()+interval '14 minutes' and clock_timestamp()+interval '900 seconds' as slow,attempts=129 as preserved from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",notice).query().singleRow()).containsEntry("stopped",false).containsEntry("slow",true).containsEntry("preserved",true);
    assertThat(state()).containsEntry("notice_id",notice).containsEntry("block_code","SCHEMA_CHANGED");
    assertThat(noticeIssue()).isEqualTo("OPEN");
    db.sql("update ouf_ingestion.api_schema_notice set retry_at=clock_timestamp() where notice_id=:id").param("id",notice).update();
    new VerticalNoticeDispatcher(db,gateway,json).dispatch();
    new VerticalNoticeDispatcher(db,gateway,json).dispatch();
    verify(gateway,times(2)).schemaNoticeV4(eq(source),anyMap());
    assertThat(db.sql("select delivered_version=version from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",notice).query(Boolean.class).single()).isTrue();
    assertThat(noticeIssue()).isEqualTo("RESOLVED");
  }
  private String noticeIssue(){
    return db.sql("select status from ouf_ingestion.runtime_issue where source_id=:source and issue_code='ING_SCHEMA_NOTICE_DELIVERY_DELAYED'")
      .param("source",source).query(String.class).single();
  }

  @Test void refusedNoticeCannotReopenOnReturnToThePreviousDispatcher(){
    enableSchemaChange();observed="changed";poll();
    var notice=state().get("notice_id");
    var gateway=mock(ExecutionGatewayClient.class);
    when(gateway.schemaNoticeV4(eq(source),anyMap()))
        .thenThrow(RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",422,null,null));
    new VerticalNoticeDispatcher(db,gateway,json).dispatch();
    // ccb4953 does not know refusal_code. Use its exact reopening predicate.
    assertThat(db.sql("""
        select stopped,refusal_code,stopped and started_at is not null as legacy_reopens,attempts
        from ouf_ingestion.api_schema_notice where notice_id=:id
        """).param("id",notice).query().singleRow()).containsEntry("stopped",true)
        .containsEntry("refusal_code","ING_EXECUTION_GATEWAY_422").containsEntry("legacy_reopens",false)
        .containsEntry("attempts",1);
    new VerticalNoticeDispatcher(db,gateway,json).dispatch();
    verify(gateway,times(1)).schemaNoticeV4(eq(source),anyMap());
  }

  @Test void v4StopsWhenTheOwnerChangesNoticeIdentity(){
    enableSchemaChange();observed="changed";poll();
    var gateway=mock(ExecutionGatewayClient.class);
    when(gateway.schemaNoticeV4(eq(source),anyMap())).thenReturn("owner-notice","different-notice");
    var dispatcher=new VerticalNoticeDispatcher(db,gateway,json);
    dispatcher.dispatch();poll();dispatcher.dispatch();dispatcher.dispatch();
    verify(gateway,times(2)).schemaNoticeV4(eq(source),anyMap());
    assertThat(db.sql("select owner_notice_id,stopped,delivered_version from ouf_ingestion.api_schema_notice where notice_id=:id")
      .param("id",state().get("notice_id")).query().singleRow()).containsEntry("owner_notice_id","owner-notice")
      .containsEntry("stopped",true).containsEntry("delivered_version",1L);
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void matchingSchemaEnvelopeStillRejectsAnInvalidProperty(boolean nullValue)throws Exception{
    var bad=event("bad",1,"UPSERT");
    var props=new HashMap<String,Object>();props.put("id","bad");props.put("name",nullValue?null:42);
    bad.put("properties",props);journal.add(List.of(bad));poll();deliver(false);
    assertThat(state()).containsEntry("block_code","SCHEMA_INCOMPATIBLE").containsEntry("confirmed_page",0L);
    assertThat(lakeEffects).isEmpty();assertThat(posts).isZero();
    assertThat(db.sql("select count(*) from ouf_ingestion.ing_quarantine q join ouf_ingestion.ing_run r using(run_id) where r.source_id=:s and q.blocking and q.reason_code='ING_SCHEMA_INCOMPATIBLE'")
        .param("s",source).query(Integer.class).single()).isOne();
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void geometryTypeMustMatchTheDeclaredPointBeforeRaw(boolean matchingType)throws Exception{
    schemaFields=List.of(schemaFields.get(0),Map.of("name","location","type","geometry","nullable",false,"description","Location"),
        schemaFields.get(1));
    schemaGeometry=Map.of("field","location","type","Point","crs","EPSG:4326");
    fields=VerticalCanonicalJson.hash(json.valueToTree(schemaFields));
    var geometry=matchingType?Map.of("type","Point","coordinates",List.of(12,45)):
        Map.of("type","Polygon","coordinates",List.of(List.of(List.of(12,45),List.of(13,45),List.of(13,46),List.of(12,45))));
    var item=event("place",1,"UPSERT");
    item.put("properties",Map.of("id","place","name","Place","location",geometry));
    journal.add(List.of(item));
    UUID run=scheduledPoll();
    deliver(false);
    if(matchingType){
      assertThat(rawWrites).isOne();
      assertThat(posts).isOne();
      assertThat(state()).containsEntry("block_code",null);
    }else{
      assertThat(rawWrites).isZero();
      assertThat(lakeEffects).isEmpty();
      assertThat(posts).isZero();
      assertThat(state()).containsEntry("block_code","SCHEMA_INCOMPATIBLE").containsEntry("confirmed_page",0L);
      assertThat(db.sql("select reason_code from ouf_ingestion.ing_quarantine where run_id=:r and blocking")
          .param("r",run).query(String.class).single()).isEqualTo("ING_SCHEMA_INCOMPATIBLE");
    }
  }
  @Test void onlyTheApprovedQuarantineRetriesTheStoredIndex(){
    var bad=event("bad",1,"UPSERT");bad.put("properties",Map.of("id","bad","name",false));
    journal.add(List.of(event("before",1,"UPSERT"),bad,event("after",1,"UPSERT")));
    UUID run=scheduledPoll();
    UUID q=db.sql("select quarantine_id from ouf_ingestion.ing_quarantine where run_id=:r").param("r",run).query(UUID.class).single();
    var proof=quarantine.get(q).get("evidence_ref");
    assertThat(proof.toString()).endsWith("/1/1");
    scheduledPoll();
    assertThat(quarantine.get(q)).containsEntry("lifecycle_state","OPEN").containsEntry("lifecycle_version",0L);
    assertThatThrownBy(()->controls().resume(run,0,human(),"no-item-decision")).hasMessage("ING_QUARANTINE_RETRY_REQUIRED");
    quarantine.markRetryReady(q,0,human(),"approve-item");
    scheduledPoll();
    assertThat(state()).containsEntry("block_code","SCHEMA_INCOMPATIBLE");
    controls().resume(run,0,human(),"resume-item");
    assertThat(execution().executeOne("approved-retry")).contains(run);
    assertThat(quarantine.get(q)).containsEntry("lifecycle_state","OPEN").containsEntry("lifecycle_version",2L)
        .containsEntry("evidence_ref",proof);
    assertThat(state()).containsEntry("block_code","SCHEMA_INCOMPATIBLE").containsEntry("confirmed_page",0L);
    assertThat(occurrences()).isOne();assertThat(itemRequests).isOne();assertThat(lakeEffects).hasSize(3);
  }
  @Test void repairedWorkerResumesTheApprovedItemAndResolvesItOnUdpOutcome()throws Exception{
    journal.add(List.of(event("before",1,"UPSERT"),event("target",1,"UPSERT")));
    UUID run=scheduleRun();
    // The original worker rejected valid bytes. Its replacement receives exactly the stored page.
    var original=spy(runtime());
    doThrow(VerticalSourceAdapter.badPage()).when(original).event(
        argThat(item->"target".equals(item.path("id").asText())),any(),any(),eq(tenant),any(),anyLong());
    assertThat(new RunExecutionWorker(runs,b->original,null,null,states).executeOne("original")).contains(run);
    UUID q=db.sql("select quarantine_id from ouf_ingestion.ing_quarantine where run_id=:r").param("r",run).query(UUID.class).single();
    quarantine.markRetryReady(q,0,human(),"authorize-retry");
    controls().resume(run,0,human(),"repaired-worker");
    assertThat(execution().executeOne("repaired")).contains(run);
    assertThat(occurrences()).isEqualTo(2);assertThat(itemRequests).isOne();assertThat(rawWrites).isEqualTo(2);
    deliver(false);
    assertThat(quarantine.get(q)).containsEntry("lifecycle_state","RETRY_READY");
    scheduledPoll();
    assertThat(quarantine.get(q)).containsEntry("lifecycle_state","RESOLVED").containsEntry("lifecycle_version",2L);
    assertThat(states.run(run)).containsEntry("state","SUCCEEDED");
    assertThat(state()).containsEntry("confirmed_cursor","c1");
  }
  @Test void invalidIdIsDurablyQuarantinedBeforeCursorAdvance(){
    journal.add(List.of(event("bad\u0001",1,"UPSERT")));poll();
    assertThat(state()).containsEntry("block_code","SCHEMA_INCOMPATIBLE").containsEntry("confirmed_page",0L);
    assertThat(occurrences()).isZero();
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource(delimiter='|',value={
    "CURSOR|<html>maintenance</html>","CURSOR|[]","CURSOR|{}","SNAPSHOT|<html>maintenance</html>","SNAPSHOT|{}",
    "SNAPSHOT|{\"mode\":\"SNAPSHOT\",\"collection\":\"places\",\"items\":null}"})
  void anIllegibleAnswerIsAskedAgainWithoutAPerson(String delta,String body)throws Exception{
    mode=delta;
    journal.add(List.of(event("later",1,"UPSERT")));
    snapshotPages=List.of(List.of(event("later",1,"UPSERT")));
    illegible=body;
    UUID run=scheduledPoll();
    assertThat(state().get("block_code")).isNull();
    assertThat(states.run(run)).containsEntry("state","RUNNING");
    assertThat(db.sql("select retry_at>clock_timestamp() and incident_id is not null from ouf_ingestion.api_cursor where source_id=:s")
        .param("s",source).query(Boolean.class).single()).isTrue();
    illegible=null;makeReadDue();
    execution().executeOne("reader");execution().executeOne("reader");deliver(false);
    assertThat(accepted).hasSize(1);
    assertThat(db.sql("select count(*) from ouf_ingestion.runtime_issue where source_id=:s and status='OPEN'")
        .param("s",source).query(Long.class).single()).isZero();
  }
  /** Answered by a service on the way, a refusal is a wait. Answered by the source, with its own code, it is a refusal. */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={401,403,500})
  void anAnswerOfTheGatewayIsAWaitAndTheRefusalOfTheSourceIsNot(int status)throws Exception{
    journal.add(List.of(event("later",1,"UPSERT")));
    fault=RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",status,null,null);
    UUID run=scheduledPoll();
    assertThat(state().get("block_code")).isNull();
    assertThat(states.run(run)).containsEntry("state","RUNNING");
    fault=null;makeReadDue();
    execution().executeOne("reader");execution().executeOne("reader");deliver(false);
    assertThat(accepted).hasSize(1);
    fault=new RuntimePorts.SourceFailure(403,RuntimePorts.SourceCode.SOURCE_BINDING_NOT_ALLOWED,null,version,epoch,
      new byte[0],AdapterSpi.ErrorClass.AUTH_ROUTE,null);
    scheduledPoll();
    assertThat(state()).containsEntry("block_code","SOURCE_BINDING_NOT_ALLOWED");
  }
  @Test void aReadStoppedByADayOfOutageRestartsAlone()throws Exception{
    journal.add(List.of(event("outage",1,"UPSERT")));
    fault=new RuntimePorts.SourceFailure(503,RuntimePorts.SourceCode.SOURCE_UNAVAILABLE,null,version,epoch,new byte[0],
      AdapterSpi.ErrorClass.TRANSIENT_SOURCE,null);
    UUID run=scheduledPoll();
    db.sql("update ouf_ingestion.api_cursor set retry_started_at=clock_timestamp()-interval '25 hours' where source_id=:s").param("s",source).update();
    makeReadDue();execution().executeOne("reader");
    assertThat(states.run(run)).containsEntry("state","PAUSED").containsEntry("failure_code","ING_RETRY_EXHAUSTED");
    assertThat(probe()).isEmpty(); // One hour has not passed.
    hourLater();
    assertThat(probe()).contains(run);
    int before=itemRequests;
    assertThat(execution().executeOne("reader")).contains(run);
    assertThat(itemRequests).isEqualTo(before+1);
    assertThat(states.run(run)).containsEntry("state","PAUSED").containsEntry("failure_code","ING_RETRY_EXHAUSTED");
    assertThat(sessions(run)).containsExactly("EXHAUSTED:1");
    assertThat(probe()).isEmpty();
    hourLater();fault=null;
    assertThat(probe()).contains(run);
    assertThat(execution().executeOne("reader")).contains(run);
    deliver(false);
    assertThat(accepted).hasSize(1);
    scheduledPoll();assertThat(state()).containsEntry("confirmed_cursor","c1").containsEntry("block_code",null);
  }
  @Test void aStoppedReadIsNotProbedBeforeTheInstantAskedByTheSource(){
    fault=new RuntimePorts.SourceFailure(429,RuntimePorts.SourceCode.SOURCE_RATE_LIMITED,null,version,epoch,new byte[0],
      AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofHours(30));
    UUID run=scheduledPoll();
    assertThat(states.run(run)).containsEntry("failure_code","ING_RETRY_EXHAUSTED");
    hourLater();
    db.sql("update ouf_ingestion.api_cursor set retry_at=clock_timestamp()+interval '29 hours' where source_id=:s").param("s",source).update();
    assertThat(probe()).isEmpty();
    hourLater();
    db.sql("update ouf_ingestion.ing_schedule set publication_enabled=false where schedule_id=:s").param("s",schedule).update();
    assertThat(probe()).isEmpty();
  }

  @Test void retryAfterAndExhaustionSurviveNewRuns(){
    fault=new RuntimePorts.SourceFailure(429,RuntimePorts.SourceCode.SOURCE_RATE_LIMITED,null,version,epoch,new byte[0],
      AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofHours(3));
    UUID run=scheduledPoll();var incident=state().get("incident_id");assertThat(incident).isNotNull();
    assertThat(db.sql("select retry_at>=retry_started_at+interval '3 hours' from ouf_ingestion.api_cursor where source_id=:s")
      .param("s",source).query(Boolean.class).single()).isTrue();
    assertThat(execution().executeOne("early")).isEmpty();
    assertThat(itemRequests).isOne();assertThat(state()).containsEntry("retry_attempts",1).containsEntry("confirmed_page",0L);
    db.sql("update ouf_ingestion.api_cursor set retry_started_at=clock_timestamp()-interval '25 hours' where source_id=:s")
      .param("s",source).update();assertThat(execution().executeOne("expired")).contains(run);
    assertThat(itemRequests).isOne();assertThat(state()).containsEntry("incident_id",incident);
    assertThat(state()).containsEntry("block_code","RETRY_EXHAUSTED").containsEntry("retry_attempts",1);
  }

  // UDP owns object identity and state. These fixtures assert the ingestion-side wire operation,
  // owner result, occurrence, and position barrier for each applicable rule.
  @org.junit.jupiter.params.ParameterizedTest(name="{0}")
  @org.junit.jupiter.params.provider.CsvSource({
    "R1,UPSERT,APPLIED",
    "R5,UPSERT,SUPERSEDED",
    "R6,UPSERT,APPLIED",
    "R7,DELETE,RETIRED",
    "R8,UPSERT,REACTIVATED",
    "R12_earlier,UPSERT,SUPERSEDED",
    "R12_later,UPSERT,REACTIVATED",
    "R13_equal,DELETE,DUPLICATE",
    "R13_greater,DELETE,REVISION_ADVANCED",
    "R14,DELETE,RETIRED"
  })
  void definitiveDeltaOutcomeConfirmsExactlyOnce(String rule,String operation,String ownerOutcome)throws Exception{
    var item=event(rule,1,operation);
    journal.add(List.of(item));poll();deliver(false);
    var wire=accepted.keySet().iterator().next();
    assertThat(accepted.get(wire).at("/apiObservation/kind").textValue()).isEqualTo("EVENT");
    assertThat(accepted.get(wire).path("operation").textValue()).isEqualTo("DELETE".equals(operation)?"TOMBSTONE":"UPSERT");
    assertThat(state()).containsEntry("confirmed_page",0L);
    udp.put(wire,RuntimePorts.UdpOutcomePort.Outcome.valueOf(ownerOutcome));
    journal.add(List.of(item));poll();
    assertThat(state()).containsEntry("confirmed_cursor","c2");
    assertThat(occurrences()).isEqualTo(2);
    assertThat(accepted).hasSize(1);
    assertThat(db.sql("select coalesce(rev4_outcome,outcome) from ouf_ingestion.api_event where handoff_id=:h")
      .param("h",wire).query(String.class).single()).isEqualTo(ownerOutcome);
  }

  @Test void r2ReplayUsesOriginalEnvelopeAndAddsAnOccurrence()throws Exception{
    var item=event(" exact id ",1,"UPSERT");
    journal.add(List.of(item));poll();deliver(false);
    var wire=accepted.keySet().iterator().next();
    var first=accepted.get(wire).deepCopy();
    journal.add(List.of(item));poll();deliver(false);
    assertThat(accepted).containsOnlyKeys(wire).containsEntry(wire,first);
    assertThat(occurrences()).isEqualTo(2);
    assertThat(state()).containsEntry("confirmed_cursor","c2");
  }

  @Test void r3SecondRenderingGetsItsOwnEvidenceAndR4ChecksThatRenderingFirst()throws Exception{
    var item=event("rendered",1,"UPSERT");
    journal.add(List.of(item));poll();deliver(false);poll();
    version="second-rendering";observed=version;replacePublication();
    var second=new LinkedHashMap<>(item);
    second.put("properties",Map.of("id","rendered","name","second rendering"));
    journal.add(List.of(second));poll();deliver(false);
    var wire=accepted.entrySet().stream().filter(e->version.equals(e.getValue().at("/apiObservation/renderedSchemaVersion").textValue()))
      .findFirst().orElseThrow().getKey();
    udp.put(wire,RuntimePorts.UdpOutcomePort.Outcome.DUPLICATE_REPUBLISHED);
    journal.add(List.of(item));poll();
    assertThat(accepted).hasSize(2);
    assertThat(state()).containsEntry("confirmed_cursor","c2").containsEntry("block_code","EVENT_CONFLICT");
    assertThat(db.sql("select original_handoff from ouf_ingestion.api_occurrence where rejected and scope_id=:s")
      .param("s",state().get("scope_id")).query(String.class).single()).isEqualTo(wire);
  }

  @Test void r4TerminalDiscardMatchesOnlyTheRejectedOccurrenceAndFingerprint()throws Exception{
    var item=event("conflict",1,"UPSERT");
    journal.add(List.of(item));poll();deliver(false);
    String wire=accepted.keySet().iterator().next();
    var changed=new LinkedHashMap<>(item);
    changed.put("properties",Map.of("id","conflict","name","discordant"));
    journal.add(List.of(changed,changed));poll();
    var scope=(UUID)state().get("scope_id");
    String ref="api-page:"+scope+"/2/0",hash=VerticalSourceAdapter.itemDigest(json.valueToTree(changed));
    poll();
    assertThat(conflictReports).containsExactly(new ConflictReport(wire,new RuntimePorts.UdpOutcomePort.ConflictEvidence(ref,hash)));
    conclusions.put(wire,List.of(new RuntimePorts.UdpOutcomePort.Conclusion("decision-1","TERMINAL_DISCARD",ref,"0".repeat(64))));
    poll();
    assertThat(state()).containsEntry("confirmed_cursor","c1").containsEntry("block_code","EVENT_CONFLICT");
    conclusions.put(wire,List.of(new RuntimePorts.UdpOutcomePort.Conclusion("decision-1","TERMINAL_DISCARD",ref,hash)));
    poll();
    assertThat(state()).containsEntry("confirmed_cursor","c1").containsEntry("block_code","EVENT_CONFLICT");
    assertThat(db.sql("""
      select terminal_decision_ref from ouf_ingestion.api_occurrence
      where scope_id=:s and rejected order by item_index
      """).param("s",scope).query((rs,n)->rs.getString(1)).list()).containsExactly("decision-1",null);
    conclusions.put(wire,List.of(new RuntimePorts.UdpOutcomePort.Conclusion("decision-1","TERMINAL_DISCARD",ref,hash),
      new RuntimePorts.UdpOutcomePort.Conclusion("decision-2","TERMINAL_DISCARD","api-page:"+scope+"/2/1",hash)));
    poll();
    assertThat(state()).containsEntry("confirmed_cursor","c2");
    assertThat(accepted).hasSize(1);
    assertThat(conflictReports).containsExactly(
      new ConflictReport(wire,new RuntimePorts.UdpOutcomePort.ConflictEvidence(ref,hash)),
      new ConflictReport(wire,new RuntimePorts.UdpOutcomePort.ConflictEvidence("api-page:"+scope+"/2/1",hash)));
  }

  @Test void r9UnchangedPresenceCarriesGenerationAndTracksSeenOutcome()throws Exception{
    mode="SNAPSHOT";
    snapshotPages=List.of(List.of(event("existing",1,"UPSERT")));
    poll();poll();deliver(false);
    String wire=accepted.keySet().iterator().next();
    udp.put(wire,RuntimePorts.UdpOutcomePort.Outcome.SEEN);
    poll();
    assertThat(accepted.get(wire).at("/apiObservation/kind").textValue()).isEqualTo("PRESENCE");
    assertThat(accepted.get(wire).at("/changeRepresentation/eventSequence").longValue()).isEqualTo(1L);
    assertThat(state()).containsEntry("confirmed_page",1L);
  }

  @Test void r10AbsenceUsesTheFrozenBaseAndASeparateTombstone()throws Exception{
    mode="SNAPSHOT";
    var base=new ArrayList<Map<String,Object>>();
    for(int i=0;i<6;i++)base.add(event("base-"+i,1,"UPSERT"));
    snapshotPages=List.of(base);
    poll();poll();deliver(false);poll();
    snapshotId="fixture-snapshot-two";
    snapshotPages=List.of(base.subList(0,5));
    poll();poll();deliver(false);poll();deliver(false);
    var absence=accepted.entrySet().stream().filter(e->"ABSENCE".equals(e.getValue().at("/apiObservation/kind").textValue()))
      .findFirst().orElseThrow();
    assertThat(absence.getValue().at("/sourceIdentity/sourceObjectId").textValue()).isEqualTo("base-5");
    assertThat(absence.getValue().at("/sourceIdentity/sourceRevision").textValue()).isEqualTo("1");
    assertThat(absence.getValue().has("canonicalPayload")).isFalse();
    assertThat(state()).containsEntry("confirmed_page",1L);
    udp.put(absence.getKey(),RuntimePorts.UdpOutcomePort.Outcome.RETIRED);
    poll();
    assertThat(state()).containsEntry("confirmed_page",3L);
  }

  @Test void r11IncompleteSnapshotDoesNotPublishItsCandidatePresence()throws Exception{
    mode="SNAPSHOT";
    snapshotPages=List.of(List.of(event("candidate",1,"UPSERT")),List.of());
    poll();deliver(false);
    assertThat(accepted).isEmpty();
    assertThat(state()).containsEntry("confirmed_page",0L);
    poll();deliver(false);
    assertThat(accepted).isEmpty();
    poll();deliver(false);
    String wire=accepted.keySet().iterator().next();
    udp.put(wire,RuntimePorts.UdpOutcomePort.Outcome.REACTIVATED);
    poll();
    assertThat(state()).containsEntry("confirmed_page",2L);
  }

  @Test void watermarkStartsWithInclusiveLookbackAndKeepsContinuationSeparate()throws Exception{
    mode="WATERMARK";
    snapshotPages=List.of(List.of());
    poll();poll();
    var later=new LinkedHashMap<>(event("watermark",1,"UPSERT"));
    Instant at=snapshotCut.plus(Duration.ofMinutes(20));
    later.put("changedAt",at.toString());
    journal.add(List.of(later));journal.add(List.of());
    // The mock sink checks changedAt against revision for ordinary fixture events.
    later.put("revision",at.getEpochSecond());
    poll();deliver(false);poll();poll();
    assertThat(watermarkRequests).hasSizeGreaterThanOrEqualTo(3);
    assertThat(watermarkRequests.get(0)).containsEntry("changedSince",snapshotCut.minus(Duration.ofMinutes(10)).toString());
    assertThat(watermarkRequests.get(1)).containsEntry("cursor","w1").doesNotContainKey("changedSince");
    assertThat(watermarkRequests.get(2)).containsEntry("changedSince",at.minus(Duration.ofMinutes(11)).toString());
  }
  @ParameterizedTest
  @ValueSource(strings={"partial first page","partial continuation","between slices"})
  void interruptedWatermarkRestartsFromTheFirstRequest(String interruption)throws Exception{
    mode="WATERMARK";
    snapshotPages=List.of(List.of());
    poll();poll();
    long confirmed=(long)state().get("confirmed_page");
    var first=event("already-admitted",1,"UPSERT");
    var next=event("unread",2,"UPSERT");
    boolean hasContinuation=!"partial first page".equals(interruption);
    if(hasContinuation){
      journal.add(List.of(first));journal.add(List.of(next));
      poll();
    }else journal.add(List.of(first,next));
    if("between slices".equals(interruption))workerInstance=UUID.randomUUID();
    else{
      crashRawAt=1;
      assertThatThrownBy(this::poll).isInstanceOf(AssertionError.class).hasMessage("fixture crash during RAW persistence");
      crashRawAt=-1;
    }
    deliver(false);
    assertThat(state()).containsEntry("confirmed_page",confirmed);
    int requestsBeforeRestart=watermarkRequests.size();
    poll();
    assertThat(watermarkRequests.get(requestsBeforeRestart)).isEqualTo(watermarkRequests.getFirst())
      .doesNotContainKeys("cursor","afterId");
    if(hasContinuation)poll();
    deliver(false);poll();
    assertThat(accepted.values()).extracting(body->body.at("/sourceIdentity/sourceObjectId").textValue())
      .containsExactlyInAnyOrder("already-admitted","unread");
    assertThat(posts).isEqualTo(2);
  }

  @Test void snapshotGuardStopsAtTheExactThresholdBeforeAnyNewPublication()throws Exception{
    mode="SNAPSHOT";
    var base=new ArrayList<Map<String,Object>>();
    for(int i=0;i<5;i++)base.add(event("guard-"+i,1,"UPSERT"));
    snapshotPages=List.of(base);
    poll();poll();deliver(false);poll();
    int before=posts;
    snapshotId="guard-next";snapshotPages=List.of(base.subList(0,4));
    poll();poll();deliver(false);
    assertThat(posts).isEqualTo(before);
    assertThat(state()).containsEntry("confirmed_page",1L).containsEntry("block_code","MASS_DELETION_GUARD");
    assertThat(db.sql("""
      select active_count,missing_count,manifest_sha256 from ouf_ingestion.api_snapshot
      where scope_id=:s and state='VALIDATED'
      """).param("s",state().get("scope_id")).query().singleRow())
      .containsEntry("active_count",5L).containsEntry("missing_count",1L).containsKey("manifest_sha256");
  }

  // D-154: the source is downloaded in full, then the checks work on the copy.
  private int pageSize=10;
  private boolean stopBeforeAbandon;
  private boolean copyTouched,stopBeforeChecks;
  private void copySettings(boolean enabled,long max,long reserve,Duration retention){
    copyTouched=true;
    var set=Map.of("copyEnabled",enabled,"copyMaxBytes",max,"copyReserveBytes",reserve,"copyRetention",retention);
    set.forEach((name,value)->org.springframework.test.util.ReflectionTestUtils.setField(cursors,name,value));
  }
  /**
   * The first page is already at work when the schema of the next one changes. With the whole copy that cannot happen:
   * see anotherSchemaDuringTheDownloadStopsItBeforeAnyCheck.
   */
  private void pageByPage(){copySettings(false,1L<<30,1024,Duration.ofDays(7));}
  private void copyFirst(){copySettings(true,1L<<30,1024,Duration.ofDays(7));}
  /** Three pages of the mode, ready for a reading that begins now. */
  private void threePages(String kind)throws Exception{
    mode=kind;
    var pages=List.of(List.of(event("one",1,"UPSERT"),event("two",1,"UPSERT")),List.of(event("three",1,"UPSERT")),
        List.of(event("four",1,"UPSERT")));
    if("SNAPSHOT".equals(kind)){snapshotPages=pages;return;}
    if("WATERMARK".equals(kind)){
      snapshotPages=List.of(List.of());
      poll();poll();
    }
    journal.addAll(pages);
    steps.clear();itemRequests=0;sourceRequests=0;
  }
  private void untilDelivered(int objects)throws Exception{
    for(int i=0;i<12 && accepted.size()<objects;i++){makeReadDue();poll();deliver(false);}
    assertThat(accepted.values()).extracting(body->body.at("/sourceIdentity/sourceObjectId").textValue()).doesNotHaveDuplicates().hasSize(objects);
    assertThat(state().get("block_code")).isNull();
  }
  private void allRequestsBeforeTheFirstCheck(){
    int first=steps.indexOf("check");
    assertThat(first).as(steps.toString()).isPositive();
    assertThat(steps.subList(first,steps.size())).as(steps.toString()).doesNotContain("source");
  }
  private String copyState(){
    return db.sql("""
      select state from ouf_ingestion.api_copy where scope_id=:s order by started_at desc limit 1
      """).param("s",state().get("scope_id")).query(String.class).single();
  }
  private int copiedPages(){
    return db.sql("""
      select count(*) from ouf_ingestion.api_copy_page where copy_id=
        (select copy_id from ouf_ingestion.api_copy where scope_id=:s order by started_at desc limit 1)
      """)
      .param("s",state().get("scope_id")).query(Integer.class).single();
  }
  private void retentionPassed(){
    db.sql("update ouf_ingestion.api_copy set changed_at=changed_at-interval '8 days' where scope_id=:s")
      .param("s",state().get("scope_id")).update();
  }
  private RuntimePorts.SourceFailure expired(){
    return new RuntimePorts.SourceFailure(410,RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED,"RETENTION",version,epoch,new byte[0],
      AdapterSpi.ErrorClass.CONFIGURATION,null);
  }

  private String opaque;

  @Test void copyCanSaveAndReadAFullLengthOpaqueCursor()throws Exception{
    copyFirst();
    threePages("SNAPSHOT");
    var random=new byte[3072];
    new Random(1409).nextBytes(random);
    opaque=Base64.getUrlEncoder().encodeToString(random);
    poll();
    assertThat(copiedPages()).isEqualTo(3);
    assertThat(db.sql("""
        select from_cursor from ouf_ingestion.api_copy_page join ouf_ingestion.api_copy using(copy_id)
        where scope_id=:s and copy_page=2
        """).param("s",state().get("scope_id")).query(String.class).single()).isEqualTo(opaque);
    untilDelivered(4);
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void theSourceIsFreeBeforeTheFirstCheck(String kind)throws Exception{
    copyFirst();threePages(kind);
    onRequest=number->assertThat(steps).doesNotContain("check");
    poll();
    assertThat(itemRequests).isEqualTo(3);
    assertThat(copyState()).isEqualTo("SNAPSHOT".equals(kind)?"APPLIED":"COMPLETE");
    untilDelivered(4);
    assertThat(copyState()).isEqualTo("APPLIED");
    assertThat(itemRequests).isEqualTo(3);
    allRequestsBeforeTheFirstCheck();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void aStoppedDownloadGoesOnFromTheLastSavedPage(String kind)throws Exception{
    copyFirst();threePages(kind);
    onRequest=number->{if(number==3)throw new AssertionError("fixture stop");};
    assertThatThrownBy(this::poll).isInstanceOf(AssertionError.class).hasMessage("fixture stop");
    assertThat(copyState()).isEqualTo("DOWNLOADING");
    assertThat(copiedPages()).isEqualTo(2);
    assertThat(steps).doesNotContain("check");
    onRequest=number->{};workerInstance=UUID.randomUUID();
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(4);
    allRequestsBeforeTheFirstCheck();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void anUnavailableSourceIsWaitedForWithoutLosingPages(String kind)throws Exception{
    copyFirst();threePages(kind);
    onRequest=number->{if(number==2)throw new RuntimePorts.SourceFailure(503,RuntimePorts.SourceCode.SOURCE_UNAVAILABLE,null,version,epoch,
      new byte[0],AdapterSpi.ErrorClass.TRANSIENT_SOURCE,null);};
    poll();
    assertThat(state().get("block_code")).isNull();
    assertThat(state().get("retry_at")).isNotNull();
    assertThat(copiedPages()).isEqualTo(1);
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(4);
    allRequestsBeforeTheFirstCheck();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void anExpiredCursorStartsTheDownloadAgainByItself(String kind)throws Exception{
    copyFirst();threePages(kind);
    onRequest=number->{if(number==3)throw expired();};
    poll();
    assertThat(state().get("block_code")).isNull();
    assertThat(state().get("retry_at")).isNotNull();
    assertThat(copyState()).isEqualTo("ABANDONED");
    assertThat(copiedPages()).isZero();
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(6);
    allRequestsBeforeTheFirstCheck();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void aWithdrawalDuringTheDownloadStopsItAndDeletesTheCopy(String kind)throws Exception{
    copyFirst();threePages(kind);
    onRequest=number->{if(number==2)
      db.sql("update ouf_ingestion.ing_schedule set state='DISABLED',publication_enabled=false where schedule_id=:s").param("s",schedule).update();};
    try{poll();}catch(IllegalStateException refused){assertThat(refused).hasMessage("ING_PARTITION_LEASE_LOST");}
    deliver(false);
    assertThat(itemRequests).isEqualTo(2);
    assertThat(steps).doesNotContain("check");
    assertThat(accepted).isEmpty();
    assertThat(copiedPages()).isEqualTo(1);
    new VerticalCopyCleaner(cursors).clean();
    assertThat(copyState()).isEqualTo("ABANDONED");
    assertThat(copiedPages()).isZero();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void theChecksStartAgainFromTheCopy(String kind)throws Exception{
    copyFirst();threePages(kind);
    crashRawAt=rawWrites+1;
    var run=newRun();
    assertThatThrownBy(()->{poll(run);poll(leasePartition(run.runId()));}).isInstanceOf(AssertionError.class)
      .hasMessage("fixture crash during RAW persistence");
    crashRawAt=-1;
    assertThat(itemRequests).isEqualTo(3);
    workerInstance=UUID.randomUUID();
    fault=new RuntimePorts.SourceFailure(503,RuntimePorts.SourceCode.SOURCE_UNAVAILABLE,null,version,epoch,new byte[0],
      AdapterSpi.ErrorClass.TRANSIENT_SOURCE,null);
    poll(leasePartition(run.runId()));
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(3);
    allRequestsBeforeTheFirstCheck();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void anotherPublicationWithTheSameContractUsesTheSameCopy(String kind)throws Exception{
    copyFirst();threePages(kind);
    if("SNAPSHOT".equals(kind))poll();
    else{
      stopBeforeChecks=true;
      assertThatThrownBy(this::poll).isInstanceOf(AssertionError.class).hasMessage("fixture stop before the checks");
      stopBeforeChecks=false;
    }
    assertThat(steps).doesNotContain("check");
    replacePublication();workerInstance=UUID.randomUUID();
    fault=new RuntimePorts.SourceFailure(503,RuntimePorts.SourceCode.SOURCE_UNAVAILABLE,null,version,epoch,new byte[0],
      AdapterSpi.ErrorClass.TRANSIENT_SOURCE,null);
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(3);
    allRequestsBeforeTheFirstCheck();
  }

  @Test void onlyTheApprovedFieldsAreKeptAndTheProofIsOfTheOriginal()throws Exception{
    schemaFields=List.of(schemaFields.get(0),schemaFields.get(1),
      Map.of("name","zSecret","type","string","nullable",false,"description","Not approved"));
    fields=VerticalCanonicalJson.hash(json.valueToTree(schemaFields));
    var item=event("one",1,"UPSERT");
    item.put("properties",Map.of("id","one","name","value-1","zSecret","never-here"));
    journal.add(List.of(item));journal.add(List.of(event("two",1,"DELETE")));
    copyFirst();
    poll();
    assertThat(db.sql("""
      select bool_or(position('never-here' in convert_from(k.body,'UTF8'))>0) from ouf_ingestion.api_copy_page k
      join ouf_ingestion.api_copy x using(copy_id) where x.scope_id=:s
      """).param("s",state().get("scope_id")).query(Boolean.class).single()).isFalse();
    assertThat(copiedPages()).isEqualTo(2);
    deliver(false);
    var sent=accepted.values().stream().filter(body->"one".equals(body.at("/sourceIdentity/sourceObjectId").textValue())).findFirst().orElseThrow();
    assertThat(sent.toString()).doesNotContain("never-here");
    assertThat(sent.at("/apiObservation/itemSha256").textValue()).isEqualTo(VerticalSourceAdapter.itemDigest(json.valueToTree(item)));
  }

  @Test void anInvalidLastPageIsAskedAgainAndNothingIsChecked()throws Exception{
    copyFirst();threePages("CURSOR");
    var good=journal.get(2);
    // More items than a page may have.
    journal.set(2,java.util.stream.IntStream.range(0,11).mapToObj(i->event("extra-"+i,1,"UPSERT")).toList());
    poll();
    assertThat(steps).doesNotContain("check");
    assertThat(copiedPages()).isEqualTo(2);
    assertThat(state().get("block_code")).isNull();
    journal.set(2,good);
    untilDelivered(4);
    allRequestsBeforeTheFirstCheck();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void anotherSchemaDuringTheDownloadStopsItBeforeAnyCheck(String kind)throws Exception{
    copyFirst();threePages(kind);
    onRequest=number->{if(number==2)observed="changed";};
    poll();
    assertThat(state()).containsEntry("block_code","SCHEMA_CHANGED");
    assertThat(steps).doesNotContain("check");
    assertThat(copyState()).isEqualTo("ABANDONED");
    assertThat(copiedPages()).isZero();
    // The source goes back to the approved schema: the reading begins again from the confirmed position.
    onRequest=number->{};observed=version;
    untilDelivered(4);
    allRequestsBeforeTheFirstCheck();
  }

  @Test void anItemOutsideTheContractIsRefusedByTheChecksAfterTheCopy()throws Exception{
    copyFirst();threePages("CURSOR");
    var bad=event("two",1,"UPSERT");
    bad.put("properties",Map.of("id","two","name","value-1","surplus","never-here"));
    journal.set(0,List.of(event("one",1,"UPSERT"),bad));
    poll();
    assertThat(state()).containsEntry("block_code","SCHEMA_INCOMPATIBLE");
    assertThat(itemRequests).isEqualTo(3);
    allRequestsBeforeTheFirstCheck();
  }

  @Test void withoutSpaceTheSourceIsNotAskedAndTheReadingWaits()throws Exception{
    copySettings(true,100,200,Duration.ofDays(7));threePages("CURSOR");
    poll();
    assertThat(itemRequests).isZero();
    assertThat(state().get("block_code")).isNull();
    assertThat(state().get("retry_at")).isNotNull();
    copyFirst();
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(3);
  }

  @Test void aCopyIsDeletedAtItsExpiryButNotWhileItsPagesAreStillNeeded()throws Exception{
    copyFirst();threePages("CURSOR");
    poll();retentionPassed();
    new VerticalCopyCleaner(cursors).clean();
    assertThat(copiedPages()).isEqualTo(3);
    UUID used=db.sql("select copy_id from ouf_ingestion.api_copy where scope_id=:s").param("s",state().get("scope_id")).query(UUID.class).single();
    untilDelivered(4);poll();
    assertThat((long)state().get("confirmed_page")).isGreaterThanOrEqualTo(3L);
    retentionPassed();
    new VerticalCopyCleaner(cursors).clean();
    assertThat(db.sql("select count(*) from ouf_ingestion.api_copy_page where copy_id=:c").param("c",used).query(Integer.class).single()).isZero();
  }

  @Test void anotherContractDoesNotUseTheCopyOfThePreviousOne()throws Exception{
    copyFirst();threePages("CURSOR");
    onRequest=number->{if(number==3)throw new AssertionError("fixture stop");};
    assertThatThrownBy(this::poll).hasMessage("fixture stop");
    onRequest=number->{};
    schemaFields=List.of(schemaFields.get(0),schemaFields.get(1),
      Map.of("name","zExtra","type","string","nullable",true,"description","Added"));
    fields=VerticalCanonicalJson.hash(json.valueToTree(schemaFields));version=observed="second";
    journal.replaceAll(page->page.stream().map(item->{
      var changed=new LinkedHashMap<>(item);
      var values=new HashMap<String,Object>((Map<String,Object>)item.get("properties"));
      values.put("zExtra",null);changed.put("properties",values);
      return (Map<String,Object>)changed;
    }).toList());
    replacePublication();
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(6);
    allRequestsBeforeTheFirstCheck();
  }

  @Test void aPredecessorCannotTakeAScopeWithPagesOnlyInTheCopy()throws Exception{
    copyFirst();threePages("CURSOR");
    crashRawAt=1;
    assertThatThrownBy(this::poll).isInstanceOf(AssertionError.class);
    assertThat(db.sql("update ouf_ingestion.api_cursor set generation=generation+1,writer_run=started_run from ouf_ingestion.api_copy x where x.scope_id=api_cursor.scope_id and source_id=:s").param("s",source).update()).isZero();
  }


  private void revRound()throws Exception{
    makeReadDue();poll();deliver(false);
  }
  private void smallerPublication(){
    pageSize=1;checksum="sha256:smaller";
    replacePublication();
    workerInstance=UUID.randomUUID();
    var small=List.of(List.of(event("one",1,"UPSERT")),List.of(event("two",1,"UPSERT")),
        List.of(event("three",1,"UPSERT")),List.of(event("four",1,"UPSERT")));
    if("SNAPSHOT".equals(mode))snapshotPages=small;
    else{journal.clear();journal.addAll(small);}
  }
  private void checkFourObjects()throws Exception{
    for(int i=0;i<16 && revObjects().size()<4;i++)revRound();
    assertThat(state().get("block_code")).isNull();
    assertThat(revObjects()).containsExactlyInAnyOrder("one","two","three","four");
    assertThat(revAbsences()).isZero();
  }
  @Test void revControlSmallerPagesWithoutTheCopy()throws Exception{
    pageByPage();threePages("SNAPSHOT");
    poll();
    smallerPublication();
    checkFourObjects();
    assertThat(db.sql("select count(*) from ouf_ingestion.api_copy").query(Integer.class).single()).isZero();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void revControlSizeOneFromTheStart(String kind)throws Exception{
    pageSize=1;copyFirst();threePages(kind);
    smallerPublication();
    checkFourObjects();
    assertThat(itemRequests).isEqualTo(4);
  }
  private long revAbsences(){
    return accepted.values().stream().filter(b->"ABSENCE".equals(b.at("/apiObservation/kind").textValue())).count();
  }
  private Set<String> revObjects(){
    var ids=new TreeSet<String>();
    accepted.values().forEach(b->ids.add(b.at("/sourceIdentity/sourceObjectId").textValue()));
    return ids;
  }
  private void revSchedule(boolean on){
    db.sql("update ouf_ingestion.ing_schedule set state=:st,publication_enabled=:on,discovery_verified_at=clock_timestamp() where schedule_id=:s")
      .param("st",on?"ACTIVE":"DISABLED").param("on",on).param("s",schedule).update();
  }
  private List<List<Map<String,Object>>> revTen(){
    var all=java.util.stream.IntStream.range(0,10).mapToObj(i->event("o"+i,1,"UPSERT")).toList();
    return List.of(all.subList(0,5),all.subList(5,8),all.subList(8,10));
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void revSmallerPagesInTheNextPublication(String kind)throws Exception{
    copyFirst();threePages(kind);
    stopBeforeChecks=true;
    assertThatThrownBy(this::poll).hasMessage("fixture stop before the checks");
    stopBeforeChecks=false;
    assertThat(copyState()).isEqualTo("COMPLETE");
    smallerPublication();
    checkFourObjects();
    assertThat(itemRequests).isEqualTo(3);
  }

  private UUID revScope(String name){
    UUID id=UUID.randomUUID();
    db.sql("insert into ouf_ingestion.api_cursor(scope_id,tenant_id,source_id,collection,epoch,binding_ref) values(:i,:t,:s,'places','e','b')")
      .param("i",id).param("t",tenant).param("s",name+id).update();
    return id;
  }
  private VerticalCopy.Saved revSave(VerticalCopy copies,UUID scope,int n,int pages,VerticalCopy.Settings settings){
    var body=json.createObjectNode().put("snapshotId","s").put("snapshotAt","2026-01-01T00:00:00Z").put("hasMore",n<pages).put("filler","x".repeat(2000));
    body.putArray("items");
    var page=new VerticalSourceAdapter.Page(body,"v","f","e",null,null,new VerticalSourceAdapter.Copied(null,0,null,List.of()));
    return tx.execute(t->copies.save(copies.open(scope).orElseThrow(),page,n<pages?"p"+(n+1):null,settings));
  }
  private boolean startDownload(UUID scope,UUID run,VerticalCopy.Settings settings){
    return tx.execute(status->new VerticalCopy(db,json).start(scope,run,"pub","c",null,"SNAPSHOT",null,null,10,settings));
  }
  @Test void revTwoDownloadsThatFitAloneFinishInTurn(){
    var copies=new VerticalCopy(db,json);
    var settings=new VerticalCopy.Settings(true,10_000,1000,Duration.ofDays(7));
    UUID run=newRun().runId(),a=revScope("a"),b=revScope("b");
    for(UUID scope:List.of(a,b))assertThat(startDownload(scope,run,settings)).isTrue();
    for(int n=1;n<3;n++)for(UUID scope:List.of(a,b))
      assertThat(revSave(copies,scope,n,3,settings)).isEqualTo(VerticalCopy.Saved.MORE);
    assertThat(revSave(copies,a,3,3,settings)).isEqualTo(VerticalCopy.Saved.NO_SPACE);
    assertThat(revSave(copies,b,3,3,settings)).isEqualTo(VerticalCopy.Saved.COMPLETE);
    assertThat(startDownload(a,run,settings)).isFalse();
    tx.executeWithoutResult(status->copies.applied(b));
    assertThat(startDownload(a,run,settings)).isTrue();
    for(int n=1;n<=3;n++)assertThat(revSave(copies,a,n,3,settings))
        .isEqualTo(n==3?VerticalCopy.Saved.COMPLETE:VerticalCopy.Saved.MORE);
  }
  @Test void revACopyLargerThanTheLimitReleasesSpaceWithoutReadingAgain()throws Exception{
    copyFirst();threePages("CURSOR");
    onRequest=number->{if(number==3)throw new AssertionError("fixture stop");};
    assertThatThrownBy(this::poll).hasMessage("fixture stop");
    onRequest=number->{};
    long stored=db.sql("select stored_bytes from ouf_ingestion.api_copy where scope_id=:s")
        .param("s",state().get("scope_id")).query(Long.class).single();
    var settings=new VerticalCopy.Settings(true,stored+10,50,Duration.ofDays(7));
    copySettings(true,settings.maxBytes(),settings.reserveBytes(),settings.retention());
    revRound();
    assertThat(copyState()).isEqualTo("ABANDONED");
    assertThat(copiedPages()).isZero();
    assertThat(state().get("block_code")).isNull();
    assertThat(db.sql("select issue_code from ouf_ingestion.runtime_issue where issue_id=:i and status='OPEN'")
        .param("i",state().get("incident_id")).query(String.class).single()).isEqualTo("ING_API_COPY_TOO_LARGE");
    workerInstance=UUID.randomUUID();
    db.sql("update ouf_ingestion.api_copy set changed_at=now()-interval '9 days',purged_at=now()-interval '9 days'").update();
    new VerticalCopyCleaner(cursors).clean();
    var incident=state().get("incident_id");
    db.sql("update ouf_ingestion.api_cursor set retry_started_at=now()-interval '25 hours' where source_id=:s")
        .param("s",source).update();
    for(int i=0;i<5;i++)revRound();
    assertThat(state()).containsEntry("incident_id",incident).containsEntry("block_code",null);
    assertThat(state().get("retry_at")).isNotNull();
    assertThat(itemRequests).isEqualTo(4);
    assertThat(accepted).isEmpty();
    assertThat(startDownload(revScope("small"),newRun().runId(),settings)).isTrue();
    copyFirst();
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(7);
  }

  @Test void aReducedLimitCanRuleOutTheSavedPrefixBeforeAnotherRequest()throws Exception{
    copyFirst();threePages("CURSOR");
    onRequest=number->{if(number==2)throw new AssertionError("fixture stop");};
    assertThatThrownBy(this::poll).hasMessage("fixture stop");
    onRequest=number->{};
    copySettings(true,100,50,Duration.ofDays(7));
    workerInstance=UUID.randomUUID();
    revRound();
    assertThat(itemRequests).isEqualTo(2);
    assertThat(copyState()).isEqualTo("ABANDONED");
    assertThat(copiedPages()).isZero();
    replacePublication();
    revRound();
    assertThat(itemRequests).isEqualTo(3);
    assertThat(copiedPages()).isZero();
    copyFirst();
    untilDelivered(4);
  }

  @Test void revOnlyApprovedFieldsAlsoOutsideProperties()throws Exception{
    var item=event("one",1,"UPSERT");item.put("note","never-here-1");
    var refused=event("two",1,"UPSERT");refused.put("properties",List.of("never-here-2"));
    journal.add(List.of(item));journal.add(List.of(refused));
    copyFirst();
    poll();
    var kept=db.sql("""
      select convert_from(k.body,'UTF8') from ouf_ingestion.api_copy_page k join ouf_ingestion.api_copy x using(copy_id) where x.scope_id=:s
      """).param("s",state().get("scope_id")).query(String.class).list();
    assertThat(kept).hasSize(2);
    assertThat(kept.toString()).doesNotContain("never-here-1").doesNotContain("never-here-2");
  }

  @Test void revABadCopyNeverRetiresObjects()throws Exception{
    copyFirst();mode="SNAPSHOT";snapshotPages=revTen();
    untilDelivered(10);
    for(int i=0;i<6 && (long)state().get("confirmed_page")<3;i++)revRound();
    assertThat(state()).containsEntry("confirmed_page",3L);
    var ten=revTen();
    int from=sourceRequests;
    onRequest=number->{if(number==from+2)snapshotId="second";};
    revRound();
    assertThat(copyState()).isEqualTo("ABANDONED");
    onRequest=number->{};
    snapshotPages=List.of(ten.get(0),List.of(event("o5",1,"UPSERT"),event("o6",1,"UPSERT"),event("o0",1,"UPSERT")),ten.get(2));
    revRound();
    assertThat(copyState()).isEqualTo("ABANDONED");
    snapshotPages=ten;
    int again=sourceRequests;
    onRequest=number->{if(number==again+2)throw expired();};
    revRound();
    assertThat(copyState()).isEqualTo("ABANDONED");
    assertThat(sourceRequests).isEqualTo(from+7);
    assertThat(state()).containsEntry("confirmed_page",3L);
    assertThat(revAbsences()).isZero();
    onRequest=number->{};
    snapshotId="third";
    snapshotPages=List.of(ten.get(0),ten.get(1),List.of(event("o8",1,"UPSERT")));
    for(int i=0;i<12 && revAbsences()==0;i++)revRound();
    assertThat(accepted.values().stream().filter(b->"ABSENCE".equals(b.at("/apiObservation/kind").textValue()))
        .map(b->b.at("/sourceIdentity/sourceObjectId").textValue()).toList()).containsExactly("o9");
  }

  @Test void revAStopBeforeDiscardingAnInconsistentCopy()throws Exception{
    copyFirst();mode="SNAPSHOT";
    snapshotPages=List.of(List.of(event("one",1,"UPSERT"),event("one",1,"UPSERT")));
    stopBeforeAbandon=true;
    assertThatThrownBy(this::poll).hasMessage("fixture stop before abandon");
    stopBeforeAbandon=false;
    assertThat(copyState()).isEqualTo("ABANDONED");
    assertThat(copiedPages()).isZero();
    snapshotPages=List.of(List.of(event("one",1,"UPSERT"),event("two",1,"UPSERT")));
    workerInstance=UUID.randomUUID();
    untilDelivered(2);
    assertThat(revObjects()).containsExactlyInAnyOrder("one","two");
    assertThat(itemRequests).isEqualTo(2);
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void revTwoInstancesOnTheSameSource(String kind)throws Exception{
    copyFirst();threePages(kind);
    onRequest=number->{
      if(number!=2)return;
      db.sql("update ouf_ingestion.api_cursor set lease_until=clock_timestamp()-interval '1 second' where source_id=:s").param("s",source).update();
      var mine=workerInstance;workerInstance=UUID.randomUUID();
      try{poll();}finally{workerInstance=mine;}
    };
    assertThatThrownBy(this::poll).hasMessage("ING_PARTITION_LEASE_LOST");
    assertThat(copiedPages()).isEqualTo(3);
    onRequest=number->{};
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(4);
    assertThat(revAbsences()).isZero();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void revWithdrawnWhileCheckingThenApprovedAgain(String kind)throws Exception{
    copyFirst();threePages(kind);
    crashRawAt=rawWrites+1;
    assertThatThrownBy(()->{poll();poll();}).hasMessage("fixture crash during RAW persistence");
    crashRawAt=-1;
    revSchedule(false);
    new VerticalCopyCleaner(cursors).clean();
    assertThat(copiedPages()).isZero();
    assertThat(db.sql("select count(*) from ouf_ingestion.api_copy where scope_id=:s and purged_at is null")
      .param("s",state().get("scope_id")).query(Integer.class).single()).isZero();
    revSchedule(true);workerInstance=UUID.randomUUID();
    checkFourObjects();
  }

  @ParameterizedTest @ValueSource(strings={"SNAPSHOT","CURSOR","WATERMARK"})
  void revExpiryNeverTakesACopyInUse(String kind)throws Exception{
    copyFirst();threePages(kind);
    stopBeforeChecks=true;
    assertThatThrownBy(this::poll).hasMessage("fixture stop before the checks");
    stopBeforeChecks=false;
    retentionPassed();new VerticalCopyCleaner(cursors).clean();
    assertThat(copiedPages()).isEqualTo(3);
    workerInstance=UUID.randomUUID();
    poll();poll();
    retentionPassed();new VerticalCopyCleaner(cursors).clean();
    assertThat(copiedPages()).isEqualTo(3);
    untilDelivered(4);
    assertThat(itemRequests).isEqualTo(3);
  }
}
