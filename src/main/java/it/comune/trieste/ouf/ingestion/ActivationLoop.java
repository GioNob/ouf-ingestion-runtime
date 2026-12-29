package it.comune.trieste.ouf.ingestion;

import java.util.UUID;
import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Bounded automatic control loop. No data transfer or remote call holds a DB transaction. */
@Component
@ConditionalOnProperty(name="ouf.ingestion.activation.enabled",havingValue="true")
public class ActivationLoop {
 private static final Logger LOG=LoggerFactory.getLogger(ActivationLoop.class);
 private final PublicationGatewayClient gateway;private final ActivationRepository publications;private final RunCoordinator coordinator;
 private PeriodicActivation periodic;
 private DiscoveryRetry retries;
 private String discoveryKey;
 @org.springframework.beans.factory.annotation.Autowired
 void recovery(DiscoveryRetry retries,@org.springframework.beans.factory.annotation.Value("${ouf.ingestion.activation.tenant-id}") String tenant){
   this.retries=retries;
   this.discoveryKey="publications:"+tenant;
 }
 private PeriodicSlotDispatcher slots;
 private final String worker="activation-"+UUID.randomUUID();private String cursor="";
 public ActivationLoop(PublicationGatewayClient gateway,ActivationRepository publications,RunCoordinator coordinator){this.gateway=gateway;this.publications=publications;this.coordinator=coordinator;}
 @org.springframework.beans.factory.annotation.Autowired
 void configurePeriodic(PeriodicActivation periodic){this.periodic=periodic;}
 @org.springframework.beans.factory.annotation.Autowired
 void configureSlots(PeriodicSlotDispatcher slots){this.slots=slots;}
 @Scheduled(fixedDelayString="${ouf.ingestion.activation.poll-ms:10000}",initialDelayString="${ouf.ingestion.activation.initial-delay-ms:1000}")
 public void tick(){
  try{discover();}catch(RuntimeException unavailable){LOG.warn("ING_ACTIVATION_DISCOVERY_UNAVAILABLE");}
  try{coordinator.dispatchOne(worker);}catch(RuntimeException failure){LOG.warn("ING_ACTIVATION_DISPATCH_FAILED");}
  try{if(slots!=null)slots.dispatch(worker);}catch(RuntimeException failure){LOG.warn("ING_PERIODIC_SLOT_RECOVERY_REQUIRED");}
 }
 private void discover(){
  var claim=retries==null?null:retries.claim(discoveryKey).orElse(null);
  if(retries!=null && claim==null)return;
  try{
    var page=gateway.discover(claim==null?cursor:claim.checkpoint());
    for(var item:page.items())try{
      var publication=gateway.decode(item);
      if(periodic==null || !periodic.reconcile(publication))publications.reconcile(publication);
    }catch(RuntimeException invalid){LOG.warn("ING_ACTIVATION_PUBLICATION_REJECTED");}
    if(claim==null)cursor=page.nextAfter();
    else retries.success(claim,page.nextAfter());
  }catch(RuntimeException unavailable){
    if(claim!=null)retries.failed(claim,RunCoordinator.classify(unavailable).retryAfter());
    throw unavailable;
  }
 }
}
