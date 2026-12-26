package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="ouf.ingestion.activation.enabled",havingValue="true")
record PeriodicSlotDispatcher(PeriodicProfile profile, PeriodicReservationRepository reservations,
    PeriodicSlotRepository slots, PublicationGatewayClient gateway, ObjectProvider<MappingInstallation> installations) {

  Optional<UUID> dispatch(String worker) {
    var installation = installations.getIfAvailable();
    if (installation==null || !installation.periodicEnabled()) return Optional.empty();
    var claimed = slots.claim(worker);
    if (claimed.isEmpty()) return Optional.empty();
    var attempt = claimed.get();
    try {
      var activation = slots.publication(attempt);
      if(!profile.contains(activation.tenantId(),activation.sourceId()))throw new LotRuntime.Transient(null);
      var scope = profile.scope(activation);
      if(!profile.matches(activation,scope))throw new LotRuntime.Transient(null);
      var proof = reservations.read(scope,true);
      var journal = installation.journal;
      String before = journal.inbox(root -> sourceEvidence(root,scope));
      installation.authority.withdrawals.open(scope); // One that arrives later changes the evidence.
      var verified = gateway.verifySlot(activation,proof,installation,() -> slots.renew(attempt,proof));
      // Same lock order as MappingAuthority.commit. The transaction commits before
      // releasing the inbox, so a late positive cannot race a local veto.
      return journal.control(scope,control -> {
        require(!control.has("revoked"));
        return journal.inbox(root -> {
          if(!before.equals(sourceEvidence(root,scope)))throw new LotRuntime.Transient(null);
          return Optional.of(slots.prepare(attempt,proof,verified));
        });
      });
    } catch (RuntimeException error) {
      // The generation check makes a lost prepare reply harmless after commit.
      slots.failed(attempt,error);
      return Optional.empty();
    }
  }

  static String sourceEvidence(JsonNode root, JsonNode scope) {
    String tenant = str(scope,"tenant"), source = str(scope,"sourceId");
    require(!root.path("conflicts").has(h(arr().add(tenant).add(source)))
        && !root.path("legacyBlocked").has(h(arr().add("V61").add(tenant).add(source)).substring(7)));
    var events = obj();
    for (String owner : List.of("ONBOARDING","AUTHORIZATION")) {
      var stream = events.putObject(owner);
      // The key of the inbox, not the fields: an event that cannot be read never fails the other sources.
      for (var event : root.path(owner).properties()) {
        if (tenant.equals(event.getValue().path("tenant").asText()) && source.equals(event.getValue().path("sourceId").asText()))
          stream.set(event.getKey(),event.getValue());
      }
    }
    return h(events);
  }
}
