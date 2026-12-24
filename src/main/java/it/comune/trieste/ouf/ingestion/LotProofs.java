package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import java.util.function.Supplier;

/**
 * What this process has proven of each journal, kept in memory only.
 *
 * <pre>
 * UNVERIFIED -- complete proof at head X --> VERIFIED(X) -- commit of this process X to Y --> EXTENDED(Y)
 * EXTENDED(Y) -- proof of what was added --> VERIFIED(Y)
 * any state -- another head, another approval, a rewritten CHECK copy, a refusal, eviction or restart --> UNVERIFIED
 * </pre>
 *
 * The head is the digest of the whole history: the same head is the same content. An unknown head, null
 * included, is never extended. Permissions and withdrawals are not here: they are asked at every job.
 */
final class LotProofs {
  private enum Phase { VERIFIED, EXTENDED }
  private record Proof(Phase phase,String head,LotLog.Stamp source,CsvLocalKey.Replay replay){}
  private final int limit;
  private final Map<String,Proof> proofs=new LinkedHashMap<>(16,.75f,true);
  LotProofs(int limit){this.limit=limit;}

  /** This process has just moved the journal from one head to the other. */
  synchronized void committed(String id,String before,String after){
    var proof=proofs.get(id);
    if(proof==null || proof.head.equals(after))return;
    if(after==null || !proof.head.equals(before))proofs.remove(id);
    else proofs.put(id,new Proof(Phase.EXTENDED,after,proof.source,proof.replay));
  }
  /**
   * Proves the state read at that head, against the CHECK copy with that stamp, taken before reading the copy.
   * Without a head or a stamp the proof is complete and is not remembered.
   */
  void prove(String id,String head,LotLog.Stamp source,JsonNode state,JsonNode binding,JsonNode grant,Supplier<CsvLocalKey.Replay> complete){
    boolean kept=head!=null && source!=null;
    var proof=kept?take(id):null;
    boolean known=proof!=null && proof.head.equals(head) && proof.source.equals(source) && proof.replay.proves(binding,grant);
    var replay=known?proof.replay:complete.get();
    if(!known || proof.phase==Phase.EXTENDED)replay.advance(state);
    if(kept)keep(id,new Proof(Phase.VERIFIED,head,source,replay));
  }
  // Out of the map while it advances: a refusal or a concurrent proof leaves UNVERIFIED.
  private synchronized Proof take(String id){return proofs.remove(id);}
  private synchronized void keep(String id,Proof proof){
    proofs.put(id,proof);
    for(var eldest=proofs.keySet().iterator();proofs.size()>limit;){
      eldest.next();
      eldest.remove();
    }
  }
  synchronized void forget(String id){proofs.remove(id);}
}
