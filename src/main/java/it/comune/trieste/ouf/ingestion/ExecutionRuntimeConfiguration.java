package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;

@Configuration(proxyBeanMethods=false)
@ConditionalOnProperty(name="ouf.ingestion.execution.enabled",havingValue="true")
public class ExecutionRuntimeConfiguration {
  @Bean RuntimePorts.AdapterResolver executionAdapters(ExecutionGatewayClient gateway,ObjectMapper json){
    return bundle->switch(bundle.acquisitionMode()){
      case "INTERNAL_MANAGED_GEOPACKAGE" -> new ManagedGeoPackageAdapter(gateway);
      case "INTERNAL_MANAGED_CSV","INTERNAL_MANAGED_XLSX" -> new ManagedTabularAdapter(gateway);
      case "REST_JSON" -> new GatewayJsonAdapter(gateway,json);
      case "WFS" -> new GatewayWfsAdapter(gateway);
      default -> throw new IllegalArgumentException("ING_ADAPTER_MODE_UNSUPPORTED");
    };
  }
  @Bean CanonicalRecordPipeline executionPipeline(ObjectMapper json,FrozenContractValidator contracts,DurablePipelineRepository durable,QuarantineService quarantine,ExecutionGatewayClient gateway){
    return new CanonicalRecordPipeline(json,contracts,durable,quarantine,gateway,Clock.systemUTC());
  }
  @Bean RunExecutionWorker executionWorker(RunExecutionRepository runs,RuntimePorts.AdapterResolver adapters,CanonicalRecordPipeline pipeline,SchemaSurveillanceService schemas,RunStateRepository health,
      org.springframework.beans.factory.ObjectProvider<PublicationGatewayClient> publications){
    return new RunExecutionWorker(runs,adapters,pipeline,schemas,health,snapshot->{
      var gateway=publications.getIfAvailable();
      if(gateway==null)throw new IllegalStateException("ING_PUBLICATION_VERIFIER_REQUIRED");
      gateway.verifyForRetry(snapshot);
    });
  }
  @Bean OutboxDispatcher executionDispatcher(DurablePipelineRepository repository,ExecutionGatewayClient gateway,IngestionMetrics metrics,
      @Value("${ouf.ingestion.provenance.row.enabled:false}") boolean rowDeliveryEnabled){
    return new OutboxDispatcher(repository,gateway,metrics,rowDeliveryEnabled);
  }
}
