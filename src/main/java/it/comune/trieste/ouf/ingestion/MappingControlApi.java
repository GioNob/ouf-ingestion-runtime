package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

import java.nio.file.Path;
import java.time.Clock;

@RestController
@ConditionalOnProperty(name={"ouf.ingestion.mapping-bundle.controls-enabled","ouf.ingestion.iam.enabled"},havingValue="true")
@RequestMapping("/api/internal/v1/ingestion/row-model")
final class MappingControlApi {
  private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(MappingControlApi.class);
  private final MappingServiceIdentity identity;
  private final MappingWithdrawals controls;
  private final PeriodicReservationRepository reservations;
  private final PeriodicProfile periodic;
  MappingControlApi(MappingServiceIdentity identity,PeriodicReservationRepository reservations,PeriodicProfile periodic,
      @Value("${ouf.ingestion.mapping-bundle.directory}") String directory,
      @Value("${ouf.ingestion.mapping-bundle.max-partition-bytes:33554432}") long limit,
      @Value("${ouf.ingestion.mapping-bundle.ingestion-reader}") String reader,
      @Value("${ouf.ingestion.mapping-bundle.udp-reader}") String udp){
    this.identity=identity;
    this.reservations=reservations;
    this.periodic=periodic;
    controls=new MappingWithdrawals(new LotJournal(Path.of(directory),limit),Clock.systemUTC(),identity.tenant,reader,udp);
  }
  @PostMapping(value={"/onboarding/withdrawals","/onboarding/withdrawals/lookup",
      "/onboarding/decisions","/onboarding/decisions/lookup",
      "/authorization/decisions","/authorization/decisions/lookup"},consumes="application/json",produces="application/json")
  ResponseEntity<JsonNode> control(HttpServletRequest request)throws IOException{
    String path=request.getRequestURI().substring(request.getContextPath().length());
    String base="/api/internal/v1/ingestion/row-model/";
    require(path.startsWith(base) && request.getQueryString()==null);
    String route=path.substring(base.length());
    boolean lookup=route.endsWith("/lookup");
    if(lookup)route=route.substring(0,route.length()-7);
    require(Set.of("onboarding/withdrawals","onboarding/decisions","authorization/decisions").contains(route));
    boolean iam=route.startsWith("authorization/");
    int limit=lookup?4096:65536;
    var bytes=request.getInputStream().readNBytes(limit+1);
    require(bytes.length<=limit);
    var body=parse(bytes);
    var keys=Collections.list(request.getHeaders("Idempotency-Key"));
    require(keys.size()==1);
    var profile=identity.verify(request,body,"ouf.ingestion."+route.replace('/','.')+".write",
        Map.of("recipient","INGESTION_RUNTIME","eventId",str(body,"eventId")),iam);
    String owner=iam?"AUTHORIZATION":"ONBOARDING";
    String source=str(body,"sourceId");
    require(profile!=null);
    boolean csv=profile==MappingServiceIdentity.Profile.CSV;
    require(csv==reservations.csvSource(identity.tenant,source));
    boolean decision=route.endsWith("decisions");
    var saved=controls.saved(owner,body);
    if(!saved.isMissingNode()){
      require(identity.tenant.equals(str(saved,"tenant")));
      String original=str(saved,"sourceId");
      // The inbox records cross-source collisions for both writes and lookups between API sources.
      if(!source.equals(original))require(!csv && !reservations.csvSource(identity.tenant,original));
    }
    if(csv){
      require(!periodic.contains(identity.tenant,source));
      if(!lookup || !saved.isMissingNode()){
        var event=lookup?saved:body;
        var proof=reservations.control(event,!lookup && MappingWithdrawals.positive(owner,decision,event));
        identity.csvProof(proof.scope(),proof.body());
      }else require(reservations.confirmedSource(identity.tenant,source));
    }
    var result=controls.exchange(owner,decision,lookup,body,keys.getFirst(),saved,
        ()->{if(csv)MappingServiceIdentity.current(request);});
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
  }
  @ExceptionHandler({RuntimeException.class,IOException.class})
  ResponseEntity<Void> refused(Exception failure,HttpServletRequest request){
    // A defect of this module is not a refusal: the sender must go on, above all with a withdrawal.
    boolean defect=failure instanceof ClassCastException || failure instanceof NullPointerException
        || failure instanceof IndexOutOfBoundsException || failure instanceof UnsupportedOperationException;
    if(defect)LOG.error("ING_CONTROL_DEFECT cause={}",MappingApi.trace(failure));
    int fallback=failure instanceof MappingWithdrawals.Collision?409:
        defect || failure instanceof IllegalStateException || failure instanceof MappingWithdrawals.Unreadable?503:403;
    return MappingApi.failureResponse(failure,fallback,MappingServiceIdentity.csvRequest(request)).build();
  }
}
