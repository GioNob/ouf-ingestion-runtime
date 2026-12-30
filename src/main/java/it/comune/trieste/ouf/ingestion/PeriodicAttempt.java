package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

/** One synchronous worker claim. A second slot read can invalidate it, never upgrade it.
 * The SQL transaction and the HTTP submission check the same expected H(P). */
final class PeriodicAttempt implements AutoCloseable {
  private static final ThreadLocal<PeriodicAttempt> ACTIVE=new ThreadLocal<>();
  private PeriodicRunRepository.Slot expected;

  PeriodicAttempt(){
    require(ACTIVE.get()==null);
    ACTIVE.set(this);
  }

  static void observe(PeriodicRunRepository.Slot slot){
    var attempt=ACTIVE.get();
    if(attempt==null)return;
    if(attempt.expected==null)attempt.expected=slot;
    else if(!attempt.expected.preflightHash().equals(slot.preflightHash())
        || !attempt.expected.request().equals(slot.request()))throw new LotRuntime.Transient(null);
  }

  static PeriodicRunRepository.Slot slot(){
    var attempt=ACTIVE.get();
    if(attempt==null || attempt.expected==null)throw new LotRuntime.Transient(null);
    return attempt.expected;
  }

  static boolean historical(com.fasterxml.jackson.databind.JsonNode grant){
    if(!grant.has("dueAt") || generation()==null)return false;
    var selected=slot();
    return !selected.issuer(grant).hash().equals(selected.preflightHash());
  }

  static String generation(){
    var attempt=ACTIVE.get();
    return attempt==null || attempt.expected==null?null:attempt.expected.preflightHash();
  }

  @Override public void close(){ACTIVE.remove();}
}
