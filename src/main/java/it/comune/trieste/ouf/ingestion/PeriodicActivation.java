package it.comune.trieste.ouf.ingestion;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

@Component
final class PeriodicActivation {
  private final PeriodicProfile profile;
  private final PeriodicReservationRepository reservations;
  private final PeriodicScheduleRepository schedules;
  private final ObjectProvider<MappingInstallation> installations;

  PeriodicActivation(PeriodicProfile profile,PeriodicReservationRepository reservations,
      PeriodicScheduleRepository schedules,ObjectProvider<MappingInstallation> installations) {
    this.profile=profile;
    this.reservations=reservations;
    this.schedules=schedules;
    this.installations=installations;
  }

  /** True also for an isolated publication which cannot yet be scheduled. */
  boolean reconcile(PublishedActivation publication) {
    boolean assigned=profile.contains(publication.tenantId(),publication.sourceId());
    if(!assigned && !reservations.reserved(publication.tenantId(),publication.sourceId(),
        publication.execution().checksum()))return false;

    if(assigned && !publication.once() && publication.verticalCollection()!=null) {
      var scope=profile.scope(publication);
      reservations.observe(publication,scope);
      var installation=installations.getIfAvailable();
      if(installation!=null && publication.enabled() && installation.verifyDiscovery(publication)
          && publication.timeZeroReceipt()!=null && profile.matches(publication,scope)) {
        PeriodicPreflight proof;
        try{proof=reservations.read(scope,true);}
        catch(LotRuntime.Transient missing){schedules.suspend(publication);return true;}
        if(!installation.local(proof))return true;
        var claim=reservations.beginVerification(proof);
        if(claim.isEmpty())return true;
        var verification=claim.orElseThrow();
        try {
          var validity=ExchangeScope.run(installation.exchange(proof.body()),
              ()->installation.verifyPeriodicPublication(publication,proof));
          schedules.reconcile(publication,proof,verification,validity);
        } catch(RuntimeException failure) {
          schedules.failed(publication,proof,verification,failure);
          throw failure;
        }
        return true;
      }
    }
    schedules.suspend(publication);
    return true;
  }
}
