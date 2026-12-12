package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.UUID;

/** V61 is ordered per source, independently of both authority histories. */
final class MappingWithdrawals {
  static final String WRITE="ouf.ingestion.mapping-withdrawal.write";
  private final LotJournal store;
  private final Clock clock;
  private final String tenant;

  MappingWithdrawals(LotJournal store,Clock clock,String tenant){
    this.store=store;this.clock=clock;this.tenant=tenant;
  }

  private JsonNode source(JsonNode document){
    require(tenant.equals(str(document,"tenant")));
    return arr().add("V61").add(tenant).add(str(document,"sourceId"));
  }

  void check(JsonNode scope,long expected){
    boolean valid=store.control(source(scope),s->!s.has("conflict") && !s.has("gap")
        && s.path("events").size()==expected && !s.path("withdrawn").has(str(scope,"bundleRef")));
    require(valid);
  }

  JsonNode receive(JsonNode event,String key){
    String id=str(event,"eventId"),bundle=str(event,"bundleRef"),version=str(event,"version");
    require(event.isObject() && event.size()==7 && id.equals(key) && UUID.fromString(id).toString().equals(id)
        && UUID.fromString(version).toString().equals(version)
        && !Instant.parse(str(event,"effectiveAt")).isAfter(clock.instant()));
    long seq=LotFeed.position(event.required("sequence"));
    require(seq>0);
    String hash=h(event);
    var ack=store.control(source(event),s->{
      var history=s.withObject("/events");
      var pending=s.withObject("/pending");
      boolean duplicate=history.has(id);
      String position=Long.toString(seq);
      if((duplicate && !history.path(id).equals(event)) || (!duplicate && seq<=history.size())
          || (pending.has(id) && !hash.equals(pending.path(id).textValue()))
          || (pending.has(position) && !id.equals(pending.path(position).textValue()))){
        s.put("conflict",true);
        return null;
      }
      if(!duplicate){
        if(seq>history.size()+1L){
          pending.put(position,id).put(id,hash);
          s.put("gap",Math.max(seq,s.path("gap").asLong()));
          return null;
        }
        pending.remove(position);
        pending.remove(id);
        history.set(id,event.deepCopy());
        s.withObject("/withdrawn").put(bundle,id);
        if(seq==s.path("gap").asLong())s.remove("gap");
      }
      return obj().put("eventId",id).put("bodyHash",hash).put("receiptRef","ingestion:"+hash.substring(7))
          .put("duplicate",duplicate);
    });
    require(ack!=null);
    return ack;
  }
}
