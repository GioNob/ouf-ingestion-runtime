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
  private final MappingServiceIdentity identity;
  private final MappingWithdrawals controls;
  MappingControlApi(MappingServiceIdentity identity,
      @Value("${ouf.ingestion.mapping-bundle.directory}") String directory,
      @Value("${ouf.ingestion.mapping-bundle.max-partition-bytes:33554432}") long limit,
      @Value("${ouf.ingestion.mapping-bundle.ingestion-reader}") String reader,
      @Value("${ouf.ingestion.mapping-bundle.udp-reader}") String udp){
    this.identity=identity;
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
    identity.verify(request,body,"ouf.ingestion."+route.replace('/','.')+".write",
        Map.of("recipient","INGESTION_RUNTIME","eventId",str(body,"eventId")),iam);
    var result=controls.exchange(iam?"AUTHORIZATION":"ONBOARDING",route.endsWith("decisions"),lookup,body,keys.getFirst());
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
  }
  @ExceptionHandler({RuntimeException.class,IOException.class})
  ResponseEntity<Void> refused(Exception failure){
    int code=failure instanceof MappingWithdrawals.Collision?409:(failure instanceof IllegalStateException || failure instanceof LotRuntime.Transient)?503:403;
    return ResponseEntity.status(code).cacheControl(CacheControl.noStore()).build();
  }
}
