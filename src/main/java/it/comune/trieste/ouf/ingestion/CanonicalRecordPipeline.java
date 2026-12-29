package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Record-level boundary: configured mapping, immutable lake evidence, rc3 contracts and durable outbox. */
public final class CanonicalRecordPipeline {
  private static final Logger LOG=LoggerFactory.getLogger(CanonicalRecordPipeline.class);
  private static final String ENVELOPE="/contracts/rc3/canonical-data-envelope-v1.json",LINEAGE="/contracts/rc3/lineage-record-v1.json",HANDOFF="/contracts/rc3/handoff-payload-v1.json";
  private final ObjectMapper json;private final FrozenContractValidator contracts;private final DurablePipelineRepository durable;private final QuarantineService quarantine;private final RuntimePorts.DataLakePort lake;private final Clock clock;
  @org.springframework.beans.factory.annotation.Autowired(required=false) private CodelistIndexCache codelists;
  private static Map<String,Object> proofs(Command c,Config cfg,RecordMetadata metadata,String observed,Map<String,Object> mapped){
    if(!cfg.mapping().controlled() || metadata.operation()!=Operation.UPSERT)return null;
    var result=cfg.mapping().resolve(c.record().payload(),observed,mapped,cfg.changeProfile().mode()!=ChangeMode.FULL_SNAPSHOT);
    return result.isEmpty()?null:result;
  }
  private byte[] deliveryBytes(Map<String,Object> values,Map<String,Object> proofs){
    return proofs==null?bytes(values):LotJson.canonical(CodelistValue.content(json.valueToTree(values),json.valueToTree(proofs)));
  }
  public CanonicalRecordPipeline(ObjectMapper json,FrozenContractValidator contracts,DurablePipelineRepository durable,QuarantineService quarantine,RuntimePorts.DataLakePort lake){this(json,contracts,durable,quarantine,lake,Clock.systemUTC());}
  CanonicalRecordPipeline(ObjectMapper json,FrozenContractValidator contracts,DurablePipelineRepository durable,QuarantineService quarantine,RuntimePorts.DataLakePort lake,Clock clock){this.json=json;this.contracts=contracts;this.durable=durable;this.quarantine=quarantine;this.lake=lake;this.clock=clock;}

  /** Executes the production mapping and all frozen output validators without any persistence. */
  public void validateForCompatibility(Command c){
    Config cfg=configuration(c.bundle());Instant acquired=clock.instant();
    String observed=observedAt(c.record(),cfg,acquired),rawRef=sourceRef(c.record());
    RecordMetadata metadata=metadata(c.record());
    Map<String,Object> mapped=metadata.operation()==Operation.UPSERT?cfg.mapping().apply(c.record().payload(),c.record().ordinal()):Map.of();
    var resolutions=proofs(c,cfg,metadata,observed,mapped);
    Map<String,Object> propertyProvenance=propertyProvenance(c,cfg,metadata);
    Map<String,Object> envelope=envelope(c,cfg,metadata,mapped,observed,acquired,rawRef);
    if(!propertyProvenance.isEmpty())envelope.put(RowProvenance.FIELD,propertyProvenance);
    contracts.validate(ENVELOPE,envelope);
    String rawHash=hash(bytes(c.record().payload())),normalizedHash=hash(bytes(envelope));
    Map<String,Object> curated=metadata.operation()==Operation.UPSERT?mapped:tombstoneEvidence(c,metadata);
    String outputHash=hash(deliveryBytes(curated,resolutions));
    UUID attempt=UUID.randomUUID(),lineage=UUID.randomUUID(),handoff=UUID.randomUUID();
    Map<String,Object> refs=contractRefs(c.bundle(),cfg);
    contracts.validate(LINEAGE,lineage(c,cfg,metadata,attempt,lineage,handoff,rawRef,rawHash,normalizedHash,outputHash,observed,acquired,refs));
    var payload=handoff(c,cfg,metadata,lineage,handoff,rawRef,outputHash,observed,acquired,refs,mapped,propertyProvenance);
    if(resolutions!=null)payload.put("codeResolutions",resolutions);
    CodelistValue.validate(contracts,HANDOFF,payload);
  }

  public Result process(Command c){
    return process(c,null);
  }
  Result process(Command c,VerticalCursorRepository.Admission admission){
    UUID attempt=UUID.randomUUID(),lineage=UUID.randomUUID(),handoff=UUID.randomUUID();String rawRef=sourceRef(c.record());
    try{
      Config cfg=configuration(c.bundle());
      RecordMetadata metadata=metadata(c.record());
      Map<String,Object> propertyProvenance=propertyProvenance(c,cfg,metadata);
      Instant acquired=c.claim()==null?clock.instant():durable.acquiredAt(c.claim(),c.sequenceNo(),clock.instant());
      String observed=admission==null?observedAt(c.record(),cfg,acquired):(String)c.record().provenance().get("observedAt");
      byte[] raw=admission!=null && "ABSENCE".equals(admission.event().kind())
          ?VerticalCanonicalJson.bytes(admission.item()):bytes(admission==null?c.record().payload():admission.item());String rawHash=hash(raw);
      RuntimePorts.DataLakePort.Receipt rawReceipt=persist(RuntimePorts.DataLakePort.Zone.RAW,c,raw,rawHash,"raw",admission);rawRef=rawReceipt.objectRef();
      Map<String,Object> mapped=metadata.operation()==Operation.UPSERT?cfg.mapping().apply(c.record().payload(),c.record().ordinal()):Map.of();
      var resolutions=proofs(c,cfg,metadata,observed,mapped);
      Map<String,Object> envelope=envelope(c,cfg,metadata,mapped,observed,acquired,rawRef);
      if(!propertyProvenance.isEmpty())envelope.put(RowProvenance.FIELD,propertyProvenance);
      contracts.validate(ENVELOPE,envelope);byte[] normalized=c.claim()==null?bytes(envelope):stableBytes(envelope);String normalizedHash=hash(normalized);
      persist(RuntimePorts.DataLakePort.Zone.NORMALIZED,c,normalized,normalizedHash,"normalized",admission);
      Map<String,Object> candidate=Collections.unmodifiableMap(new LinkedHashMap<>(mapped));Map<String,Object> curatedValue=metadata.operation()==Operation.UPSERT?candidate:tombstoneEvidence(c,metadata);
      byte[] delivery=deliveryBytes(curatedValue,resolutions);
      String outputHash=hash(delivery);
      // The protected outbox binds the full proof. The curated zone gets only publishable properties.
      byte[] curated=CodelistValue.curated(curatedValue,resolutions,delivery);
      persist(RuntimePorts.DataLakePort.Zone.CURATED,c,curated,curated==delivery?outputHash:hash(curated),"curated",admission);
      Map<String,Object> refs=contractRefs(c.bundle(),cfg);
      Map<String,Object> evidence=lineage(c,cfg,metadata,attempt,lineage,handoff,rawRef,rawHash,normalizedHash,outputHash,observed,acquired,refs);
      Map<String,Object> payload=handoff(c,cfg,metadata,lineage,handoff,rawRef,outputHash,observed,acquired,refs,candidate,propertyProvenance);
      if(resolutions!=null)payload.put("codeResolutions",resolutions);
      if(admission!=null && admission.repository().schemaChangeEnabled())payload.put("publicationRef",refs.get("bundleRef"));
      String key=idempotency(c,"handoff");
      if(admission!=null){
        key=admission.event().wireId();
        evidence.put("handoffId",key);
        payload.put("handoffId",key);
        payload.put("apiObservation",c.record().provenance().get("apiObservation"));
      }
      contracts.validate(LINEAGE,evidence);CodelistValue.validate(contracts,HANDOFF,payload);
      var stage=new DurablePipelineRepository.StageCommand(c.runId(),c.partitionKey(),c.sequenceNo(),c.record().sourceObjectId(),c.attemptNo(),c.adapterId(),c.bundle().bundleVersion(),bundleRef(c.bundle()),key,payload,evidence,c.restartCheckpoint(),c.candidateWatermark(),c.claim());
      if(admission==null)durable.stage(stage,attempt,lineage,handoff);
      else admission.repository().admit(admission,stage,attempt,lineage,handoff);
      return new Result(attempt,lineage,handoff,null);
    }catch(RuntimeException failure){
      if(controlFailure(failure))throw failure;
      String code=safeCode(failure);
      String evidenceRef="contract-or-mapping:"+code;
      if(failure instanceof ConfiguredValueTransform.InvalidValue data)evidenceRef+=":row:"+data.rowOrdinal();
      if(admission!=null)return admission.repository().rejectProcessing(admission,c,code,rawRef,evidenceRef);
      UUID failed=durable.recordFailure(c.runId(),c.record().sourceObjectId(),c.attemptNo(),c.adapterId(),c.bundle().bundleVersion(),code);
      boolean blocking=!nonBlocking(c.bundle(),code);UUID quarantineId=quarantine.quarantine(c.runId(),failed,c.record().sourceObjectId(),code,rawRef,evidenceRef,c.correlationId(),blocking);
      return new Result(failed,null,null,quarantineId,blocking);
    }
  }
  private static Map<String,Object> propertyProvenance(Command c,Config cfg,RecordMetadata metadata){
    if(VerticalSourceAdapter.MODE.equals(c.bundle().acquisitionMode()))
      return metadata.operation()==Operation.UPSERT?RowProvenance.render(c.bundle(),c.record().payload()):Map.of();
    return cfg.provenance().extract(c.record().payload());
  }

  public Result reject(Command c,String reasonCode){
    durable.requireRecoveryBudget(c.runId(),c.claim());
    String code=reasonCode!=null&&reasonCode.matches("ING_[A-Z0-9_]{1,76}")?reasonCode:"ING_PROCESSING_REJECTED";String rawRef=sourceRef(c.record());
    try{
      RowProvenance.compile(c.bundle().configuration()).extract(c.record().payload());
      byte[] raw=bytes(c.record().payload());String rawHash=hash(raw);
      rawRef=persist(RuntimePorts.DataLakePort.Zone.RAW,c,raw,rawHash,"rejected-raw",null).objectRef();
    }catch(RuntimeException ignored){if(controlFailure(ignored))throw ignored;}
    durable.requireRecoveryBudget(c.runId(),c.claim());
    UUID failed=durable.recordFailure(c.runId(),c.record().sourceObjectId(),c.attemptNo(),c.adapterId(),c.bundle().bundleVersion(),code);UUID quarantineId=quarantine.quarantine(c.runId(),failed,c.record().sourceObjectId(),code,rawRef,"schema-surveillance:"+code,c.correlationId());return new Result(failed,null,null,quarantineId,true);
  }

  private Config configuration(ExecutionBundle b){Map<String,Object> c=b.configuration();var compiled=compile(b);return new Config(required(c,"sourceSchemaRef"),required(c,"sourceSchemaId"),required(c,"sourceSchemaVersion"),required(c,"typeCode"),required(c,"semanticPublicationSetRef"),required(c,"adapterProfileRef"),optional(c,"authorityPolicyRef"),strings(c.get("mappingRefs")),strings(c.get("relationshipResolutionStrategyRefs")),labels(c.get("dataAccessLabels")),compiled.mapping(),compiled.provenance(),required(c,"observationPolicy"),changeProfile(c.get("changeRepresentationProfile")));}
  void validateConfiguration(ExecutionBundle bundle) { configuration(bundle); }
  private record Compiled(ExecutionBundle bundle, ConfiguredValueMapping mapping, RowProvenance provenance) {}
  private volatile Compiled lastConfiguration;
  private Compiled compile(ExecutionBundle bundle) {
    Compiled previous = lastConfiguration;
    if (previous != null && previous.bundle() == bundle) return previous;
    var config = bundle.configuration();
    var pins = config.containsKey("publishedBundle")
        ? ValuePins.embedded(PublishedActivation.map(config,"publishedBundle").getOrDefault("semanticReferenceBindings",List.of()))
        : ValuePins.EMPTY;
    var provenance = RowProvenance.compile(config);
    if (!provenance.fields().isEmpty()) {
      if (!config.containsKey("publishedBundle")
          || !Set.of("INTERNAL_MANAGED_CSV", "INTERNAL_MANAGED_XLSX").contains(bundle.acquisitionMode()))
        throw failure("ING_PROVENANCE_MAPPING_INVALID");
    }
    var compiled = new Compiled(bundle,new ConfiguredValueMapping(config,pins,provenance.fields().values(),codelists,bundle.sourceId()),provenance);
    lastConfiguration = compiled;
    return compiled;
  }
  private String observedAt(AdapterSpi.SourceRecord record,Config cfg,Instant acquired){if("ACQUISITION_TIME".equals(cfg.observationPolicy()))return acquired.toString();if("PROVENANCE_OBSERVED_AT".equals(cfg.observationPolicy())){Object v=record.provenance().get("observedAt");if(v==null)throw failure("ING_OBSERVED_AT_MISSING");try{return OffsetDateTime.parse(String.valueOf(v)).toInstant().toString();}catch(Exception e){throw failure("ING_OBSERVED_AT_INVALID");}}throw failure("ING_OBSERVATION_POLICY_UNSUPPORTED");}
  private Map<String,Object> envelope(Command c,Config cfg,RecordMetadata metadata,Map<String,Object> data,String observed,Instant acquired,String rawRef){Map<String,Object> p=new LinkedHashMap<>(c.record().provenance());p.put("correlationId",c.correlationId());Map<String,Object> e=linked("envelopeVersion","1.0","ingestionId",idempotency(c,"ingestion"),"runId",c.runId().toString(),"sourceId",c.bundle().sourceId(),"typeCode",cfg.typeCode(),"sourceObjectId",c.record().sourceObjectId(),"sourceSchemaId",cfg.sourceSchemaId(),"sourceSchemaVersion",cfg.sourceSchemaVersion(),"configurationBundleId",c.bundle().bundleId(),"configurationBundleVersion",c.bundle().bundleVersion(),"operation",metadata.operation().name(),"observedAt",observed,"acquiredAt",acquired.toString(),"contentType","application/json","sourceDataRef",rawRef,"provenance",p);if(metadata.operation()==Operation.UPSERT)e.put("data",data);return e;}
  private Map<String,Object> lineage(Command c,Config cfg,RecordMetadata metadata,UUID attempt,UUID lineage,UUID handoff,String rawRef,String rawHash,String normalizedHash,String outputHash,String observed,Instant acquired,Map<String,Object> refs){Map<String,Object> source=linked("sourceId",c.bundle().sourceId(),"typeCode",cfg.typeCode(),"sourceObjectId",c.record().sourceObjectId(),"sourceObservedAt",observed);put(source,"sourceRevision",metadata.sourceRevision());return linked("lineageId",lineage.toString(),"ingestionRunId",c.runId().toString(),"ingestionId",idempotency(c,"ingestion"),"handoffId",handoff.toString(),"source",source,"contracts",refs,"processing",linked("pipelineVersion","1.1.0","transformationIds",cfg.mapping().transformations(),"processingAttemptId",attempt.toString()),"data",linked("rawObjectRef",rawRef,"rawHash",rawHash,"normalizedHash",normalizedHash,"outputHash",outputHash),"times",linked("acquiredAt",acquired.toString(),"processedAt",acquired.toString()),"trace",linked("correlationId",c.correlationId()),"outcome",linked("status","SUCCESS","issueRefs",List.of()));}
  private Map<String,Object> handoff(Command c,Config cfg,RecordMetadata metadata,UUID lineage,UUID handoff,String rawRef,String outputHash,String observed,Instant acquired,Map<String,Object> refs,Map<String,Object> candidate,Map<String,Object> provenance){Map<String,Object> identity=linked("sourceId",c.bundle().sourceId(),"typeCode",cfg.typeCode(),"sourceObjectId",c.record().sourceObjectId(),"observedAt",observed);put(identity,"sourceRevision",metadata.sourceRevision());put(identity,"validFrom",metadata.validFrom());put(identity,"validTo",metadata.validTo());Map<String,Object> payload=linked("handoffId",handoff.toString(),"ingestionRunId",c.runId().toString(),"ingestionId",idempotency(c,"ingestion"),"sourceIdentity",identity,"operation",metadata.operation().name(),"rawObjectRef",rawRef,"contractRefs",refs,"lineageId",lineage.toString(),"contentHash",outputHash,"occurredAt",observed,"acquiredAt",acquired.toString(),"changeRepresentation",changeRepresentation(cfg.changeProfile(),metadata,metadata.operation()==Operation.UPSERT?outputHash:null),"correlationId",c.correlationId());if(metadata.operation()==Operation.UPSERT)payload.put("canonicalPayload",candidate);if(!provenance.isEmpty()){payload.put(RowProvenance.FIELD,provenance);payload.put("publicationRef",bundleRef(c.bundle()));}if(!cfg.dataAccessLabels().isEmpty())payload.put("dataAccessLabels",cfg.dataAccessLabels());return payload;}
  private Map<String,Object> contractRefs(ExecutionBundle b,Config cfg){Map<String,Object> m=linked("sourceSchemaRef",cfg.sourceSchemaRef(),"bundleRef",bundleRef(b),"semanticPublicationSetRef",cfg.semanticPublicationSetRef(),"adapterProfileRef",cfg.adapterProfileRef());if(!cfg.mappingRefs().isEmpty())m.put("mappingRefs",cfg.mappingRefs());if(!cfg.relationshipResolutionStrategyRefs().isEmpty())m.put("relationshipResolutionStrategyRefs",cfg.relationshipResolutionStrategyRefs());put(m,"authorityPolicyRef",cfg.authorityPolicyRef());return m;}
  private static boolean controlFailure(RuntimeException e){
    return e instanceof LotRuntime.Transient || e instanceof RuntimePorts.GatewayFailure || e instanceof AdapterSpi.AdapterException
      || !LotFailure.of(e).definitive()
      || Set.of("ING_PARTITION_LEASE_LOST","ING_RECOVERY_BUDGET_EXHAUSTED","ING_RECOVERY_CLAIM_REQUIRED","ING_ACTIVE_PUBLICATION_CHANGED","ING_LAKE_EVIDENCE_CONFLICT","ING_LAKE_RECONCILE_REQUIRED").contains(String.valueOf(e.getMessage()));
  }

  private RuntimePorts.DataLakePort.Receipt persist(RuntimePorts.DataLakePort.Zone zone,Command c,byte[] content,String hash,String suffix,
      VerticalCursorRepository.Admission admission){
    durable.requireRecoveryBudget(c.runId(),c.claim());
    String key=idempotency(c,suffix);
    if(c.claim()==null){
      var receipt=lake.persist(zone,c.runId(),c.record().sourceObjectId(),content,hash,key);
      if(!receipt.durable())throw failure("ING_DATALAKE_NOT_DURABLE");
      return receipt;
    }
    var intent=admission==null?durable.beginLakeWrite(c,suffix,hash):admission.repository().beginLakeWrite(admission,c,suffix,hash);
    if(intent.blocked())throw new IllegalStateException("ING_LAKE_RECONCILE_REQUIRED");
    if(!hash.equals(intent.hash()))
      throw reconcile(c.claim(),c.sequenceNo(),suffix,"ING_LAKE_CONTENT_DIVERGED",Disposition.ABORT,null);
    if(intent.receipt()!=null)return new RuntimePorts.DataLakePort.Receipt(intent.receipt(),true);
    RuntimePorts.DataLakePort.Receipt receipt;
    try {
      receipt=checked(lake.persist(zone,c.runId(),c.record().sourceObjectId(),content,hash,key));
    }catch(RuntimeException failure){
      var error=RunCoordinator.classify(failure);
      String cause=error.code();
      var disposition=disposition(cause);
      if(disposition==Disposition.UNSENT){
        // Refusal during a replay cannot undo the original possible write.
        if(intent.fresh())durable.finishLakeWrite(c,suffix,hash,null);
        else durable.recordLakeFailure(c.claim(),c.sequenceNo(),suffix,cause,false,false);
        // Same propagation as the released runtime: a gateway failure pauses the run, any other refusal is a record failure.
        throw failure;
      }
      if(disposition==Disposition.UNKNOWN){
        // beginLakeWrite pinned the hash and the operation key before I/O. A retry compares both
        // and reuses an existing receipt. A proven refusal must never turn into a replay.
        if(LotFailure.of(failure).definitive())disposition=Disposition.ABORT;
        else{
          cause="ING_LAKE_OUTCOME_UNKNOWN";
          disposition=Disposition.RETRY;
        }
      }
      throw reconcile(c.claim(),c.sequenceNo(),suffix,cause,disposition,error.retryAfter());
    }
    try{
      durable.finishLakeWrite(c,suffix,hash,receipt.objectRef());
    }catch(org.springframework.dao.DataAccessException unavailable){
      throw reconcile(c.claim(),c.sequenceNo(),suffix,"ING_LAKE_RECEIPT_STORE_UNCONFIRMED",
          Disposition.RETRY,null);
    }
    return receipt;
  }

  private static RuntimePorts.DataLakePort.Receipt checked(RuntimePorts.DataLakePort.Receipt receipt){
    if(receipt==null)throw new RuntimePorts.GatewayFailure("ING_EXECUTION_RECEIPT_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    if(!receipt.durable())throw new RuntimePorts.GatewayFailure("ING_DATALAKE_NOT_DURABLE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    return receipt;
  }

  List<DurablePipelineRepository.PendingEffect> pendingEffects(RunExecutionRepository.Claim claim){
    return durable.pendingEffects(claim);
  }

  void verifyPending(RunExecutionRepository.Claim claim,List<DurablePipelineRepository.PendingEffect> pending,
      Long ordinal,boolean rejected){
    for(var effect:pending){
      if(effect.sequence()!=pending.getFirst().sequence())break;
      if(effect.blocked())throw new IllegalStateException("ING_LAKE_RECONCILE_REQUIRED");
      boolean expected=rejected?"rejected-raw".equals(effect.effect()):Set.of("raw","normalized","curated").contains(effect.effect());
      if(ordinal==null || effect.sequence()!=ordinal || !expected)
        throw reconcile(claim,effect.sequence(),effect.effect(),"ING_LAKE_CONTENT_DIVERGED",Disposition.ABORT,null);
    }
  }

  private RuntimeException reconcile(RunExecutionRepository.Claim c,long sequence,String effect,String cause,Disposition disposition,Duration retryAfter){
    LOG.atWarn()
        .addKeyValue("event","INGESTION_LAKE_RECONCILE_REQUIRED").addKeyValue("runId",c.runId())
        .addKeyValue("partition",c.partitionKey()).addKeyValue("sequence",sequence).addKeyValue("effect",effect)
        .addKeyValue("errorCode","ING_LAKE_RECONCILE_REQUIRED").addKeyValue("causeCode",cause).log("Lake write requires reconciliation");
    durable.recordLakeFailure(c,sequence,effect,cause,disposition==Disposition.ABORT,false);
    return new RuntimePorts.GatewayFailure("ING_LAKE_RECONCILE_REQUIRED",
        disposition==Disposition.RETRY?AdapterSpi.ErrorClass.TRANSIENT_SOURCE:AdapterSpi.ErrorClass.CONFIGURATION,retryAfter);
  }

  private enum Disposition { UNSENT, RETRY, ABORT, UNKNOWN }

  private static Disposition disposition(String code){
    if(code==null)return Disposition.UNKNOWN;
    // Gateway or UDP refused the request before any lake effect (auth, route, size, input or hash check).
    if(code.matches("ING_(EXECUTION_)?GATEWAY_(400|401|403|404|413|422|429)"))return Disposition.UNSENT;
    // An ambiguous service failure is reconciled with the original key.
    if(code.matches("ING_(EXECUTION_)?GATEWAY_[0-9]{3}")
        && RetryPolicy.waitForService(Integer.parseInt(code.substring(code.length()-3))))return Disposition.RETRY;
    if(code.matches("ING_(EXECUTION_)?GATEWAY_4[0-9]{2}"))return Disposition.ABORT;
    if(code.matches("ING_(EXECUTION_)?GATEWAY_[1-5][0-9]{2}"))return Disposition.RETRY;
    return switch(code){
      case "ING_GATEWAY_PACING_WAIT","ING_GATEWAY_PACING_INTERRUPTED","ING_WORKLOAD_TOKEN_INVALID","ING_WORKLOAD_TOKEN_UNREADABLE","ING_TOKEN_READ_INTERRUPTED",
           "ING_LAKE_CONTENT_INVALID","ING_LAKE_REQUEST_CONFIG_INVALID","ING_EXECUTION_CONNECT_FAILED",
           "ING_EXECUTION_REQUEST_INVALID","ING_EXECUTION_REQUEST_TOO_LARGE","ING_EXECUTION_SERIALIZATION_FAILED" -> Disposition.UNSENT;
      case "ING_LAKE_CONTENT_DIVERGED","ING_LAKE_OBJECT_UNUSABLE" -> Disposition.ABORT;
      case "ING_DATALAKE_NOT_DURABLE","ING_LAKE_RESPONSE_TIMEOUT","ING_LAKE_TRANSPORT_UNCONFIRMED",
           "ING_EXECUTION_RECEIPT_INVALID","ING_RESPONSE_LIMIT",
           "ING_EXECUTION_TLS_FAILED","ING_EXECUTION_INTERRUPTED","ING_DEPENDENCY_UNAVAILABLE" -> Disposition.RETRY;
      default -> Disposition.UNKNOWN;
    };
  }
  private byte[] stableBytes(Object value){
    try{return json.writer().with(com.fasterxml.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsBytes(value);}
    catch(JsonProcessingException e){throw failure("ING_JSON_INVALID");}
  }
  private byte[] bytes(Object value){try{return json.writeValueAsBytes(value);}catch(JsonProcessingException e){throw failure("ING_JSON_INVALID");}}
  private static String hash(byte[] value){try{return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));}catch(Exception e){throw new IllegalStateException("ING_HASH_UNAVAILABLE",e);}}
  private static String idempotency(Command c,String suffix){return c.runId()+":"+c.partitionKey()+":"+c.sequenceNo()+":"+suffix;}
  static String bundleRef(ExecutionBundle b){return b.bundleId()+":"+b.bundleVersion()+":"+b.checksum();}
  private static boolean nonBlocking(ExecutionBundle bundle,String code){Object value=bundle.configuration().get("nonBlockingQuarantineReasonCodes");return value instanceof Collection<?> codes&&codes.stream().map(String::valueOf).anyMatch(code::equals);}
  private static String sourceRef(AdapterSpi.SourceRecord r){Object ref=r.provenance().get("managedObjectRef");return ref==null?"source-object:"+r.sourceObjectId():String.valueOf(ref);}
  private static RecordMetadata metadata(AdapterSpi.SourceRecord r){Map<String,Object> p=r.provenance();Operation operation=parseOperation(p.get("operation"));String validFrom=instant(p,"validFrom"),validTo=instant(p,"validTo");if(validFrom!=null&&validTo!=null&&Instant.parse(validTo).isBefore(Instant.parse(validFrom)))throw failure("ING_VALID_TIME_INVALID");return new RecordMetadata(operation,optional(p,"sourceRevision"),validFrom,validTo,optional(p,"baseRevisionRef"),optional(p,"baseContentHash"),scalar(p,"eventSequence"),optional(p,"geometryHash"),optional(p,"relationshipsHash"),optional(p,"contractEvidenceHash"));}
  private static Operation parseOperation(Object value){if(value==null)return Operation.UPSERT;try{return Operation.valueOf(String.valueOf(value));}catch(Exception e){throw failure("ING_OPERATION_UNSUPPORTED");}}
  private static ChangeProfile changeProfile(Object value){if(value==null)return new ChangeProfile(ChangeMode.FULL_SNAPSHOT);Object mode=value instanceof Map<?,?> m?m.get("mode"):value;try{return new ChangeProfile(ChangeMode.valueOf(String.valueOf(mode)));}catch(Exception e){throw failure("ING_CHANGE_REPRESENTATION_UNSUPPORTED");}}
  private static Map<String,Object> changeRepresentation(ChangeProfile profile,RecordMetadata metadata,String outputHash){Map<String,Object> out=linked("mode",profile.mode().name());put(out,"canonicalContentHash",outputHash);if(profile.mode()==ChangeMode.DELTA_PATCH&&metadata.baseRevisionRef()==null&&metadata.baseContentHash()==null)throw failure("ING_DELTA_BASE_REQUIRED");if(profile.mode()==ChangeMode.PROPERTY_EVENTS&&metadata.eventSequence()==null)throw failure("ING_EVENT_SEQUENCE_REQUIRED");put(out,"baseRevisionRef",metadata.baseRevisionRef());put(out,"baseContentHash",metadata.baseContentHash());put(out,"eventSequence",metadata.eventSequence());put(out,"geometryHash",metadata.geometryHash());put(out,"relationshipsHash",metadata.relationshipsHash());put(out,"contractEvidenceHash",metadata.contractEvidenceHash());return out;}
  private static Map<String,Object> tombstoneEvidence(Command c,RecordMetadata metadata){Map<String,Object> value=linked("operation",metadata.operation().name(),"sourceObjectId",c.record().sourceObjectId());put(value,"sourceRevision",metadata.sourceRevision());return value;}
  private static String instant(Map<String,Object> values,String key){String value=optional(values,key);if(value==null)return null;try{return OffsetDateTime.parse(value).toInstant().toString();}catch(Exception e){throw failure("ING_TEMPORAL_METADATA_INVALID");}}
  private static String required(Map<String,Object> c,String key){Object v=c.get(key);if(v==null||String.valueOf(v).isBlank())throw failure("ING_PIPELINE_CONFIG_MISSING");return String.valueOf(v);}
  private static String optional(Map<?,?> values,String key){Object value=values.get(key);return value==null||String.valueOf(value).isBlank()?null:String.valueOf(value);}
  private static Object scalar(Map<String,Object> values,String key){Object value=values.get(key);if(value==null||value instanceof String||value instanceof Number)return value;throw failure("ING_PIPELINE_METADATA_INVALID");}
  private static List<String> strings(Object v){if(v==null)return List.of();if(!(v instanceof Collection<?> x))throw failure("ING_PIPELINE_CONFIG_INVALID");List<String> out=x.stream().map(String::valueOf).toList();if(out.stream().anyMatch(String::isBlank)||new HashSet<>(out).size()!=out.size())throw failure("ING_PIPELINE_CONFIG_INVALID");return out;}
  private static List<Map<String,Object>> labels(Object value){if(value==null)return List.of();if(!(value instanceof Collection<?> items))throw failure("ING_PIPELINE_CONFIG_INVALID");List<Map<String,Object>> out=new ArrayList<>();for(Object item:items){if(!(item instanceof Map<?,?> raw))throw failure("ING_PIPELINE_CONFIG_INVALID");Map<String,Object> label=new LinkedHashMap<>();raw.forEach((k,v)->label.put(String.valueOf(k),v));out.add(Collections.unmodifiableMap(label));}if(new HashSet<>(out).size()!=out.size())throw failure("ING_PIPELINE_CONFIG_INVALID");return List.copyOf(out);}
  private static IllegalArgumentException failure(String code){return new IllegalArgumentException(code);}
  private static String safeCode(RuntimeException e){if(e instanceof FrozenContractValidator.ContractViolation c)return c.safeCode();String m=e.getMessage();return m!=null&&m.matches("ING_[A-Z0-9_]{1,76}")?m:"ING_PROCESSING_FAILED";}
  private static Map<String,Object> linked(Object... values){Map<String,Object> m=new LinkedHashMap<>();for(int i=0;i<values.length;i+=2)m.put((String)values[i],values[i+1]);return m;}
  private static void put(Map<String,Object> target,String key,Object value){if(value!=null)target.put(key,value);}
  private enum Operation { UPSERT,DELETE,TOMBSTONE }
  private enum ChangeMode { FULL_SNAPSHOT,DELTA_PATCH,PROPERTY_EVENTS }
  private record ChangeProfile(ChangeMode mode){}
  private record RecordMetadata(Operation operation,String sourceRevision,String validFrom,String validTo,String baseRevisionRef,String baseContentHash,Object eventSequence,String geometryHash,String relationshipsHash,String contractEvidenceHash){}
  private record Config(String sourceSchemaRef,String sourceSchemaId,String sourceSchemaVersion,String typeCode,String semanticPublicationSetRef,String adapterProfileRef,String authorityPolicyRef,List<String> mappingRefs,List<String> relationshipResolutionStrategyRefs,List<Map<String,Object>> dataAccessLabels,ConfiguredValueMapping mapping,RowProvenance provenance,String observationPolicy,ChangeProfile changeProfile){}
  public record Command(UUID runId,String partitionKey,long sequenceNo,int attemptNo,String adapterId,ExecutionBundle bundle,AdapterSpi.SourceRecord record,String correlationId,Map<String,Object> restartCheckpoint,Map<String,Object> candidateWatermark,RunExecutionRepository.Claim claim){
    public Command(UUID runId,String partitionKey,long sequenceNo,int attemptNo,String adapterId,ExecutionBundle bundle,AdapterSpi.SourceRecord record,String correlationId,Map<String,Object> restartCheckpoint,Map<String,Object> candidateWatermark){this(runId,partitionKey,sequenceNo,attemptNo,adapterId,bundle,record,correlationId,restartCheckpoint,candidateWatermark,null);}
    public Command{Objects.requireNonNull(runId);Objects.requireNonNull(bundle);Objects.requireNonNull(record);restartCheckpoint=Map.copyOf(restartCheckpoint);candidateWatermark=Map.copyOf(candidateWatermark);}}
  public record Result(UUID processingAttemptId,UUID lineageId,UUID handoffId,UUID quarantineId,boolean blockingFailure){public Result(UUID processingAttemptId,UUID lineageId,UUID handoffId,UUID quarantineId){this(processingAttemptId,lineageId,handoffId,quarantineId,false);}public boolean succeeded(){return handoffId!=null;}}
}
