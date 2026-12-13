package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="ouf.ingestion.activation.enabled",havingValue="true")
record PeriodicSlotDispatcher(PeriodicProfile profile, PeriodicReservationRepository reservations,
    PeriodicSlotRepository slots, PublicationGatewayClient gateway, ObjectProvider<MappingInstallation> installations,
    @Value("${ouf.ingestion.mapping-bundle.ingestion-reader:}") String reader) {

  Optional<UUID> dispatch(String worker) {
    var installation = installations.getIfAvailable();
    if (installation==null || !installation.periodicEnabled()) return Optional.empty();
    var claimed = slots.claim(worker);
    if (claimed.isEmpty()) return Optional.empty();
    var attempt = claimed.get();
    try {
      var activation = slots.publication(attempt);
      var scope = profile.scope(activation);
      require(profile.matches(activation,scope));
      var proof = reservations.read(scope,true);
      var journal = installation.journal;
      var before = journal.inbox(root -> evidence(root,scope,reader));
      var verified = gateway.verifySlot(activation,proof,installation,() -> {
        Instant now = slots.renew(attempt,proof);
        // Release both journal locks before returning to the transport.
        before.fenced(journal,scope,now,() -> null);
      });
      var until = before.until().isBefore(verified.until()) ? before.until() : verified.until();
      var bounded = new PublicationGatewayClient.VerifiedSlot(verified.revision(),until,verified.head());
      return before.fenced(journal,scope,Instant.now(),() -> Optional.of(slots.prepare(attempt,proof,bounded)));
    } catch (RuntimeException error) {
      // The generation check makes a lost prepare reply harmless after commit.
      slots.failed(attempt,error);
      return Optional.empty();
    }
  }

  private record Evidence(String digest,Instant effective,Instant until) {
    // Same lock order as MappingAuthority.commit. On the final check, keep
    // the inbox fenced until the preparation transaction has committed.
    <T> T fenced(LotJournal journal,JsonNode scope,Instant now,Supplier<T> action) {
      return journal.control(scope,control -> {
        require(!control.has("revoked"));
        return journal.inbox(root -> {
          require(digest.equals(sourceEvidence(root,scope)));
          if (now.isBefore(effective) || !now.isBefore(until))
            throw PeriodicSlotRepository.requalification();
          return action.get();
        });
      });
    }
  }

  // MappingAuthority.preventive enforces continuity and vetoes. Only the latest
  // positive in each reader stream supplies a time window for this bundle.
  private static Evidence evidence(JsonNode root,JsonNode scope,String reader) {
    require(!reader.isBlank());
    Instant effective=Instant.MIN, until=Instant.MAX;
    for (String owner : List.of("ONBOARDING","AUTHORIZATION")) {
      JsonNode head=null;
      for (var event : root.path(owner)) {
        if (!event.has("producer") || !scope.required("tenant").equals(event.path("tenant"))
            || !scope.required("sourceId").equals(event.path("sourceId"))
            || !scope.required("bundleRef").equals(event.path("bundleRef"))) continue;
        if ("AUTHORIZATION".equals(owner)
            && !reader.equals(parse(str(event,"scope").getBytes(StandardCharsets.UTF_8)).required(2).textValue())) continue;
        require(event.path("allowed").booleanValue());
        if (head==null || LotFeed.position(event.required("sequence"))>LotFeed.position(head.required("sequence")))
          head=event;
      }
      if (head==null) throw PeriodicSlotRepository.requalification();
      var start=Instant.parse(str(head,"effectiveAt"));
      var end=Instant.parse(str(head,"freshUntil"));
      if (start.isAfter(effective)) effective=start;
      if (end.isBefore(until)) until=end;
    }
    return new Evidence(sourceEvidence(root,scope),effective,until);
  }

  static String sourceEvidence(JsonNode root, JsonNode scope) {
    String tenant = str(scope,"tenant"), source = str(scope,"sourceId");
    require(!root.path("conflicts").has(h(arr().add(tenant).add(source)))
        && !root.path("legacyBlocked").has(h(arr().add("V61").add(tenant).add(source)).substring(7)));
    var events = obj();
    for (String owner : List.of("ONBOARDING","AUTHORIZATION")) {
      var stream = events.putObject(owner);
      for (var event : root.path(owner)) {
        if (tenant.equals(str(event,"tenant")) && source.equals(str(event,"sourceId")))
          stream.set(str(event,"eventId"),event);
      }
    }
    return h(events);
  }
}
