package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.*;
import java.util.function.Supplier;
import org.slf4j.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Private integration point. Discovery is never an activation. Missing owner evidence denies admission. */
@Component
@ConditionalOnProperty(name="ouf.ingestion.mapping-bundle.enabled",havingValue="true")
final class MappingWorker implements LotRuntime.Owner {
  interface Installation {
    /** Check current SERVICE client, mTLS, capability, source, run, fresh authority and revocations. */
    void authorize(JsonNode lot,String capability);
    void verifyHumanGrant(JsonNode lot,String operation,LotRuntime.Renewal renewal);
    /** Exact owner association including approved extraction, readers, generation, policies and UDP compatibility. */
    MappingPlan.Archive verifiedArchive(JsonNode lot);
    /** Vertical sends only fields. Managed files must come from the approved immutable unit. */
    LotRuntime.Page page(JsonNode lot,List<String> fields,String cursor);
    /** Idempotent per lot/ordinal/projection/index. Must resolve durable RAW and native identity before returning. */
    LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution);
    LotQuality.Evidence evidence(JsonNode lot);
    /** Verify ouf.udp-handoff-outcomes.v1 scope and cursor against the original request. */
    LotRuntime.Feed verifiedFeed(JsonNode lot,String after,JsonNode response);
  }
  private static final Logger LOG=LoggerFactory.getLogger(MappingWorker.class);
  private final ObjectProvider<Installation> installation;
  private final ObjectProvider<PublicationGatewayClient> publications;
  private final ObjectProvider<ExecutionGatewayClient> gateway;
  private final String checksums;
  private final LotJournal journal;
  private final LotRuntime runtime;
  private int next;
  MappingWorker(ObjectProvider<Installation> installation,ObjectProvider<PublicationGatewayClient> publications,
      ObjectProvider<ExecutionGatewayClient> gateway,
      @Value("${ouf.ingestion.mapping-bundle.publication-checksums:}") String checksums,
      @Value("${ouf.ingestion.mapping-bundle.directory:}") String directory,
      @Value("${ouf.ingestion.mapping-bundle.max-partition-bytes:33554432}") long limit,
      @Value("${ouf.ingestion.vertical.enabled:false}") boolean vertical){
    this.installation=installation;this.publications=publications;this.gateway=gateway;
    this.checksums=checksums;
    journal=directory.isBlank()?null:new LotJournal(Path.of(directory),limit);
    runtime=new LotRuntime(journal,this,Clock.systemUTC(),journal!=null,vertical);
  }
  void activate(JsonNode lot){runtime.activate(lot);}
  void revoke(JsonNode lot){runtime.revoke(lot);}
  void renew(JsonNode lot,String operation,LotRuntime.Renewal renewal){
    runtime.renew(lot,operation,renewal,installation.getObject()::verifyHumanGrant);
  }

  @Scheduled(fixedDelayString="${ouf.ingestion.mapping-bundle.poll-ms:1000}")
  void poll(){
    if(journal==null || installation.getIfAvailable()==null)return;
    try{
      var ids=journal.partitions();
      for(int i=0;i<ids.size();i++){
        var id=ids.get(Math.floorMod(next++,ids.size()));
        try{if(runtime.tick(id))return;}
        catch(RuntimeException blocked){LOG.warn("ING_LOT_PARTITION_UNAVAILABLE");}
      }
    }catch(IOException unavailable){LOG.warn("ING_LOT_STORE_UNAVAILABLE");}
  }
  private static <T> T call(Supplier<T> request){
    try{return request.get();}
    catch(RuntimePorts.GatewayFailure f){
      if(f.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE)throw new LotRuntime.Transient(f.retryAfter().orElse(null));
      throw f;
    }
  }
  @Override public void authorize(JsonNode lot,String capability){
    installation.getObject().authorize(lot,capability);
    require(gateway.getIfAvailable()!=null && publications.getIfAvailable()!=null);
  }
  @Override public MappingPlan verify(JsonNode lot){
    var a=installation.getObject().verifiedArchive(lot);
    require(a.scope().equals(lot.required("scope")) && a.contracts().equals(MappingPlan.PROFILE));
    return call(()->publications.getObject().resolveMapping(a,checksums));
  }
  @Override public LotRuntime.Page read(JsonNode lot,List<String> fields,String after){
    return call(()->installation.getObject().page(lot,fields,after));
  }
  @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution){
    return call(()->installation.getObject().metadata(lot,ordinal,row,contribution));
  }
  @Override public LotQuality.Evidence evidence(JsonNode lot){return installation.getObject().evidence(lot);}
  @Override public JsonNode send(String route,JsonNode document,String key){
    return call(()->gateway.getObject().postLot(route,document,key));
  }
  @Override public LotRuntime.Feed outcomes(JsonNode lot,String after){
    var response=call(()->gateway.getObject().lotOutcomes(lot,after));
    return installation.getObject().verifiedFeed(lot,after,response);
  }
}
