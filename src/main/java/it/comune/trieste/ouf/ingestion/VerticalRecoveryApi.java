package it.comune.trieste.ouf.ingestion;

import it.comune.trieste.ouf.authorization.LocalAuthorization;
import it.comune.trieste.ouf.authorization.ResourceContext;
import it.comune.trieste.ouf.authorization.ServletAuthorization;
import jakarta.servlet.http.HttpServletRequest;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Owner boundary for THS decisions about a frozen delta position or absence manifest. */
@RestController
@ConditionalOnProperty(name="ouf.ingestion.vertical.enabled",havingValue="true")
@RequestMapping("/api/trusted-human/v1/ingestion/runs/{id}/delta-decision")
public class VerticalRecoveryApi {
  private final VerticalCursorRepository cursors;
  private final RunExecutionRepository runs;
  private final TrustedAuthorizationContext authorization;

  public VerticalRecoveryApi(VerticalCursorRepository cursors,RunExecutionRepository runs,TrustedAuthorizationContext authorization){
    this.cursors=cursors;this.runs=runs;this.authorization=authorization;
  }

  @GetMapping
  Map<String,Object> evidence(@PathVariable("id") UUID run,HttpServletRequest request){
    var owner=authorize(run,request,"ingestion.run.read");
    return cursors.recoveryEvidence(run,owner.tenantId());
  }

  @PostMapping
  @ResponseStatus(HttpStatus.NO_CONTENT)
  void decide(@PathVariable("id") UUID run,@RequestBody VerticalCursorRepository.RecoveryDecision decision,HttpServletRequest request){
    var owner=authorize(run,request,"ingestion.run.resume");
    var bundle=PublishedExecutionMapper.map(runs.bundle(run));
    if(!(request.getServletContext().getAttribute(ServletAuthorization.RUNTIME) instanceof LocalAuthorization policy))throw denied();
    cursors.recover(run,owner,policy,bundle,decision);
  }

  private TrustedAuthorizationContext.Context authorize(UUID run,HttpServletRequest request,String capability){
    var actor=authorization.owner(request,capability);
    if(!"HUMAN".equals(actor.actorType()))throw denied();
    String source=cursors.recoverySource(run,actor.tenantId());
    var resource=new ResourceContext("run",run.toString(),actor.tenantId(),null,
      Map.of("module","INGESTION","sourceRef",source,"jobRef",run.toString()));
    if(!actor.owner().decide(capability,resource).allowed())throw denied();
    return actor;
  }

  static ResponseStatusException denied(){
    return new ResponseStatusException(HttpStatus.FORBIDDEN,"ING_DELTA_DECISION_NOT_AUTHORIZED");
  }
}
