package it.comune.trieste.ouf.ingestion;

import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequestWrapper;
import java.time.Instant;
import java.util.function.Function;
import jakarta.servlet.http.HttpServletRequest;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
public class TrustedAuthorizationContext {
  public static final String ACTOR_TYPE="ouf.actorType",TENANT="ouf.tenantId",CAPABILITIES="ouf.capabilities",DECISION="ouf.authorizationDecisionRef";
  public Context resolve(HttpServletRequest request){
    try{var c=ServletAuthorization.resolve(request);return new Context(c.principal().subjectId(),c.principal().actorType().name(),c.principal().tenantId(),c.capabilities(),c.decisionRef());}
    catch(SecurityException e){throw new ResponseStatusException(HttpStatus.FORBIDDEN,e.getMessage());}
  }
  public Context require(HttpServletRequest request,String capability,boolean human){Context c=resolve(request);if(human&&!"HUMAN".equals(c.actorType()))throw new ResponseStatusException(HttpStatus.FORBIDDEN,"ING_HUMAN_USER_REQUIRED");if(!c.capabilities().contains(capability))throw new ResponseStatusException(HttpStatus.FORBIDDEN,"ING_CAPABILITY_REQUIRED");return c;}
  public Context owner(HttpServletRequest request,String capability){
    try{var owner=it.comune.trieste.ouf.authorization.OwnerAuthorization.bind(request);if(!owner.candidates().contains(capability))throw new SecurityException("ING_CAPABILITY_REQUIRED");return new Context(owner.principal().subjectId(),owner.principal().actorType().name(),owner.principal().tenantId(),owner.candidates(),owner.decisionRef(),owner);}
    catch(SecurityException e){throw new ResponseStatusException(HttpStatus.FORBIDDEN,e.getMessage());}
  }
  /** Re-run read-only projections after a policy transition. Keep the authenticated
   * principal and the original request binding untouched, including on retries. */
  public <T> T read(HttpServletRequest request,String capability,Function<Context,T> projection){
    for(int attempt=0;attempt<3;attempt++){
      if(!(request.getServletContext().getAttribute(ServletAuthorization.RUNTIME) instanceof LocalAuthorization runtime))
        throw unavailable();
      try{
        var started=Instant.now();
        var snapshot=runtime.currentSnapshot();
        var view=bindSnapshot(request,snapshot);
        if(RuntimeIssueService.SEARCH.equals(capability))require(view,capability,false);
        var actor=owner(view,capability);
        var bundle=snapshot.bundle();
        if(!actor.decisionRef().equals(bundle.bundleId()+":"+bundle.version()))continue;
        var window=window(actor,capability,bundle,started);
        var result=projection.apply(new Context(actor.subject(),actor.actorType(),actor.tenantId(),
            actor.capabilities(),actor.decisionRef(),actor.owner(),window.limited()));
        if(runtime==request.getServletContext().getAttribute(ServletAuthorization.RUNTIME)
            && runtime.currentSnapshot().sha256().equals(snapshot.sha256())
            && Instant.now().isBefore(window.until()))return result;
      }catch(SecurityException failure){
        if(!LotFailure.policyUnavailable(failure))throw failure;
      }catch(ResponseStatusException failure){
        if(!"STALE_POLICY_BUNDLE".equals(failure.getReason()) && !"NO_POLICY_BUNDLE".equals(failure.getReason()))throw failure;
      }
    }
    throw unavailable();
  }
  // The SDK pins a PolicySnapshot on the servlet request. A second resolve on
  // that same request would continue using the superseded policy.
  private static HttpServletRequest bindSnapshot(HttpServletRequest request,LocalAuthorization.PolicySnapshot snapshot){
    return new HttpServletRequestWrapper(request){
      @Override public Object getAttribute(String name){
        var value=super.getAttribute(name);
        return value instanceof LocalAuthorization.PolicySnapshot?snapshot:value;
      }
      @Override public void setAttribute(String name,Object value){
        if(!(value instanceof LocalAuthorization.PolicySnapshot))super.setAttribute(name,value);
      }
    };
  }

  private record Window(boolean limited,Instant until){}

  // Conservative scan bounds only. All admission and resource decisions stay in the SDK.
  private static Window window(Context actor,String capability,AuthorizationPolicy.PolicyBundle bundle,Instant started){
    // A broad allow may be narrowed by a resource-specific deny. Report
    // coverage from the policy even when the data set happens to be empty.
    boolean limited=false;
    var boundary=Instant.MAX;
    var principal=actor.owner().principal();
    for(var grant:bundle.grants()){
      if(!capability.equals(grant.capabilityId()) || !actor.tenantId().equals(grant.tenantId())
          || grant.subjectId()!=null && !grant.subjectId().isBlank() && !actor.subject().equals(grant.subjectId())
          || grant.servicePrincipalId()!=null && !grant.servicePrincipalId().isBlank()
              && !grant.servicePrincipalId().equals(principal.servicePrincipalId()))continue;
      var constraints=grant.constraints();
      var until=grant.validUntil();
      if(constraints!=null && constraints.maxAuthenticationAgeSeconds()!=null && principal.claims()!=null
          && principal.claims().authenticatedAt()!=null){
        var at=principal.claims().authenticatedAt();
        if(at.isAfter(started) && at.isBefore(boundary))boundary=at;
        var expiry=at.plusSeconds(constraints.maxAuthenticationAgeSeconds());
        if(expiry.isBefore(until))until=expiry;
      }
      if(!until.isAfter(started))continue;
      if(grant.validFrom().isAfter(started)){
        if(grant.validFrom().isBefore(boundary))boundary=grant.validFrom();
        continue;
      }
      if(until.isBefore(boundary))boundary=until;
      if(constraints!=null && "DENY".equals(constraints.effect()))limited=true;
    }
    return new Window(limited,boundary);
  }

  private static ResponseStatusException unavailable(){
    return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"ING_OPERATIONAL_POLICY_UNAVAILABLE");
  }

  public record Context(String subject,String actorType,String tenantId,Set<String> capabilities,String decisionRef,
                        OwnerAuthorization owner,boolean limited){
    public Context(String subject,String type,String tenant,Set<String> capabilities,String ref,OwnerAuthorization owner){
      this(subject,type,tenant,capabilities,ref,owner,false);
    }
    public Context(String subject,String type,String tenant,Set<String> capabilities,String ref){this(subject,type,tenant,capabilities,ref,null);}
  }
}
