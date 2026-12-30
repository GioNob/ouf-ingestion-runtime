package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import org.slf4j.*;

/**
 * What a file delivered one element at a time would weigh in its journal and in its outcome, before its first effect.
 * A file that cannot end waits here, with nothing written. Both limits belong to the installation: a person cannot
 * correct them in the file, and the lot begins by itself when they are raised.
 */
final class LotForecast {
  private static final Logger LOG=LoggerFactory.getLogger(LotForecast.class);
  // What the journal adds to an element besides its message and its trace: keys, receipts, times and conclusion.
  // Less than the least one seen, because a file that fits must never be refused here.
  static final int ELEMENT=600;
  /** A value listed in the outcome, with its hash and its count. */
  private static final int LISTED=100;
  /** Longer than this, the lot begins and the limits are checked as they are reached. */
  private static final Duration PATIENCE=Duration.ofSeconds(30);
  private final MappingPlan plan;
  private final long journal;
  private final int outcome;
  LotForecast(MappingPlan plan,long journal,int outcome){
    this.plan=plan;
    this.journal=journal;
    this.outcome=outcome;
  }

  /** False when even the heaviest rows fit: a small file is not read twice. */
  boolean needed(){
    long rows=LotFeed.position(plan.source.at("/observed/rowCount"));
    long bytes=PublishedActivation.number(plan.execution.configuration(),"expectedSize");
    long fields=plan.fields.size(),nodes=Math.max(1,plan.bundle.path("projections").size());
    return rows*nodes*(8192+fields*2048)+8*bytes>journal || (rows+20)*fields*LISTED+65536>outcome;
  }

  void check(JsonNode lot,byte[] csv,Map<String,String> changes,LotQuality.Evidence refs,Clock clock){
    long[] weight;
    try{weight=weigh(lot,csv,changes,refs,clock.instant().plus(PATIENCE),clock);}
    catch(IllegalArgumentException wrong){return;} // Whatever is wrong in the file has its own check, with its reason.
    if(weight==null)return;
    if(weight[0]>journal){
      LOG.atError().addKeyValue("event","LOT_JOURNAL_FORECAST").addKeyValue("requestedBytes",weight[0])
          .addKeyValue("limitBytes",journal).log("ING_LOT_JOURNAL_FULL");
      throw new LotLog.Full();
    }
    outcome(weight[1],outcome);
  }
  static void outcome(long bytes,int limit){
    if(bytes<=limit)return;
    LOG.atError().addKeyValue("event","LOT_OUTCOME_FORECAST").addKeyValue("requestedBytes",bytes)
        .addKeyValue("limitBytes",limit).log("ING_LOT_OUTCOME_TOO_LARGE");
    throw outcomeTooLarge();
  }
  /** The limit is a setting of four services: the lot waits for them, and nobody can correct it in the file. */
  static RuntimePorts.GatewayFailure outcomeTooLarge(){
    return new RuntimePorts.GatewayFailure("ING_LOT_OUTCOME_TOO_LARGE",AdapterSpi.ErrorClass.CONFIGURATION);
  }

  /** Journal and outcome, or null when it takes too long. It stops as soon as the journal is certainly too small. */
  long[] weigh(JsonNode lot,byte[] csv,Map<String,String> changes,LotQuality.Evidence refs,Instant until,Clock clock){
    var bundle=plan.execution;
    String acquiredAt=clock.instant().toString();
    var position=MappingInput.position(lot,plan,bundle,acquiredAt);
    var fields=List.copyOf(plan.fields.keySet());
    var reading=ManagedTabularAdapter.Reading.current(plan);
    var measured=new LotQuality.Rows(plan.bundle,lot,false,reading==null?null:reading.asset.get("version"));
    long bytes=canonical(plan.bundle).length;
    int elements=0,ordinal=0;
    try(var records=ManagedTabularAdapter.csvV2((ref,size,hash)->{
      require(bundle.bindingRef().equals(ref) && csv.length==size && digest(csv).equals(hash));
      return csv;
    }).open(bundle,new AdapterSpi.Checkpoint(Map.of("ordinal",0L)))){
      if(reading!=null && reading.relations()!=null)bytes+=canonical(reading.relations()).length;
      for(var record=records.next();record.isPresent();record=records.next(),ordinal++){
        if(!clock.instant().isBefore(until))return null;
        var row=new LotCells(plan,changes).read(MappingInput.selected(fields,record.get().payload()),false,acquiredAt);
        LotRuntime.stageRow(lot,row,0,0,ordinal);
        for(var contribution:row.path("contributions")){
          var identity=LotSource.inFile(lot,position,row,contribution,"forecast");
          ObjectNode message=LotHandoff.reconstruct(plan,lot,row,contribution,identity).message();
          bytes+=canonical(message).length+ELEMENT;
          elements++;
        }
        bytes+=canonical(row).length;
        measured.add(row);
        // The acquisition ends with the first row that blocks the lot.
        if(row.has("block"))break;
        if(bytes>journal)return new long[]{bytes,0};
      }
    }
    return new long[]{bytes,canonical(measured.finish(elements,digest(new byte[0]),refs,obj())).length};
  }
}
