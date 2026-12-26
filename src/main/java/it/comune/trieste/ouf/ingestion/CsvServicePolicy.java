package it.comune.trieste.ouf.ingestion;

import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import jakarta.servlet.ServletContext;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;

/** The same tenant rule as UDP. A servlet snapshot can outlive a policy change. */
final class CsvServicePolicy {
  private CsvServicePolicy(){}

  static LocalAuthorization engine(ServletContext context){
    if(context!=null && context.getAttribute(ServletAuthorization.RUNTIME) instanceof LocalAuthorization policy)
      return policy;
    throw new SecurityException("NO_POLICY_BUNDLE");
  }

  private static LocalAuthorization.PolicySnapshot active(LocalAuthorization engine){
    if(engine==null)throw new SecurityException("NO_POLICY_BUNDLE");
    var snapshot=engine.currentSnapshot();
    var health=engine.health();
    if(snapshot==null || health==null || !health.ready() || health.lastError()!=null || health.version()!=snapshot.bundle().version()
        || !snapshot.bundle().bundleId().equals(health.bundleId()))
      throw new SecurityException("STALE_POLICY_BUNDLE");
    return snapshot;
  }

  private static boolean member(PolicyBundle policy,String tenant,String role,String client,String capability,
                                String resource,Instant now){
    String id="csv-execution-v2:"+UUID.nameUUIDFromBytes(tenant.getBytes(StandardCharsets.UTF_8))+":"+role+":"+capability;
    var constraints=new GrantConstraints("ALLOW",null,resource,null,
        Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null);
    boolean reader="published-configuration".equals(resource);
    return policy.grants().stream().anyMatch(g->(id.equals(g.grantId()) || reader && (id+":2").equals(g.grantId()))
        && tenant.equals(g.tenantId()) && client.equals(g.servicePrincipalId())
        && capability.equals(g.capabilityId()) && g.subjectId()==null && g.organizationId()==null
        && !now.isBefore(g.validFrom()) && now.isBefore(g.validUntil()) && constraints.equals(g.constraints()));
  }

  static void reader(LocalAuthorization engine,String tenant,String client){
    var snapshot=active(engine);
    var policy=snapshot.bundle();
    var now=Instant.now();
    String cap=LotRuntime.READ,resource="published-configuration";
    if(policy.capabilities().stream().noneMatch(c->cap.equals(c.capabilityId())
            && c.allowedActors().contains(PrincipalContext.ActorType.SERVICE))
        || !member(policy,tenant,"ingestion",client,cap,resource,now)
        || member(policy,tenant,"udp",client,cap,resource,now)
        || policy.grants().stream().anyMatch(g->tenant.equals(g.tenantId()) && cap.equals(g.capabilityId())
            && client.equals(g.servicePrincipalId()==null?g.subjectId():g.servicePrincipalId())
            && !now.isBefore(g.validFrom()) && now.isBefore(g.validUntil())
            && g.constraints()!=null && "DENY".equals(g.constraints().effect())
            && (g.constraints().resourceType()==null || resource.equals(g.constraints().resourceType()))))
      throw new SecurityException();
    unchanged(engine,snapshot);
  }

  static void producer(LocalAuthorization engine,PrincipalContext principal,boolean iam,String capability,
                       ResourceContext resource){
    var snapshot=active(engine);
    var policy=snapshot.bundle();
    var descriptor=policy.capabilities().stream().filter(c->capability.equals(c.capabilityId())).findFirst()
        .orElseThrow(SecurityException::new);
    if(!engine.evaluate(snapshot,principal,resource,capability,descriptor.operation()).allowed()
        || !member(policy,principal.tenantId(),iam?"authorization":"onboarding",principal.servicePrincipalId(),
            capability,"source",Instant.now()))throw new SecurityException();
    unchanged(engine,snapshot);
  }

  private static void unchanged(LocalAuthorization engine,LocalAuthorization.PolicySnapshot snapshot){
    if(!snapshot.sha256().equals(active(engine).sha256()))throw new SecurityException("STALE_POLICY_BUNDLE");
  }
}
