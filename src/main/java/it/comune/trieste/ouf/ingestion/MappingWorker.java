package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Clock;
import java.util.*;
import java.util.function.Supplier;
import org.slf4j.*;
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
    MappingPlan verify(JsonNode lot);
    /** Vertical sends only fields. Managed files must come from the approved immutable unit. */
    LotRuntime.Page page(JsonNode lot,MappingPlan plan,String cursor);
    /** Idempotent per lot/ordinal/projection/index. Must resolve durable RAW and native identity before returning. */
    LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution);
    LotQuality.Evidence evidence(JsonNode lot);
  }
  private static final Logger LOG=LoggerFactory.getLogger(MappingWorker.class);
  private final MappingInstallation installation;
  private final ExecutionGatewayClient gateway;
  private final LotJournal journal;
  private final LotRuntime runtime;
  private int next,command;
  MappingWorker(MappingInstallation installation,ExecutionGatewayClient gateway,
      @Value("${ouf.ingestion.vertical.enabled:false}") boolean vertical){
    this.installation=installation;this.gateway=gateway;
    journal=installation.journal;
    runtime=new LotRuntime(journal,this,Clock.systemUTC(),true,vertical);
  }
  void activate(JsonNode lot){runtime.activate(lot);}
  void revoke(JsonNode lot){runtime.revoke(lot);}
  void renew(JsonNode lot,String operation,LotRuntime.Renewal renewal){
    runtime.renew(lot,operation,renewal,installation::verifyHumanGrant);
  }

  @Scheduled(fixedDelayString="${ouf.ingestion.mapping-bundle.poll-ms:1000}")
  void poll(){
    // The owner projects explicit, immutable commands separately from publication/discovery.
    try{
      var commands=installation.authority.commands();
      if(!commands.isEmpty()){
        var request=installation.authority.command(commands.get(Math.floorMod(command++,commands.size())));
        var lot=request.required("lot");
        var state=journal.read(LotJournal.partition(lot));
        if(!lot.equals(state.path("lot")))activate(lot);
        if(request.has("renewal")){
          var renewal=JSON.treeToValue(request.required("renewal"),LotRuntime.Renewal.class);
          String operation=str(request,"operation");
          var job=state.path("jobs").path(operation);
          if("EXHAUSTED".equals(job.path("stop").textValue()) && job.path("session").asInt()==renewal.expectedSession())
            renew(lot,operation,renewal);
        }
      }
    }catch(IOException|RuntimeException refused){LOG.warn("ING_LOT_COMMAND_UNAVAILABLE");}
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
    installation.authorize(lot,capability);
  }
  @Override public MappingPlan verify(JsonNode lot){
    return call(()->installation.verify(lot));
  }
  @Override public LotRuntime.Page read(JsonNode lot,MappingPlan plan,String after){
    return call(()->installation.page(lot,plan,after));
  }
  @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution){
    return call(()->installation.metadata(lot,ordinal,row,contribution));
  }
  @Override public LotQuality.Evidence evidence(JsonNode lot){return installation.evidence(lot);}
  @Override public JsonNode send(String route,JsonNode document,String key){
    return call(()->gateway.postLot(route,document,key,installation.credentials));
  }
  @Override public JsonNode outcomes(JsonNode lot,String after){
    return call(()->gateway.lotOutcomes(lot,after,installation.credentials));
  }
  @Override public JsonNode conclusions(JsonNode lot,String id){
    return call(()->gateway.lotConclusions(id,installation.credentials));
  }
}
