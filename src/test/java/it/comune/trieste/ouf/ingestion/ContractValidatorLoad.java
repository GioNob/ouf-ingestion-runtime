package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;

/**
 * The time of the contracts for the elements of an approved file, and of the conversion that contains them. Not part of
 * the suite: run it by name with -Dtest=ContractValidatorLoad. It proves nothing about the time, it only prints it.
 */
class ContractValidatorLoad {
  private static final String HANDOFF="/contracts/rc3/handoff-payload-v1.json",
      LOT=CodelistResolver.BASE+"lot-outcome.v1.codelist-v1.schema.json";
  @FunctionalInterface private interface Work{void run(int item);}

  /** The approved rows repeated, each time with other keys, as if Onboarding had approved the longer file. */
  private static LotBulkGroupTest.Approved repeated(LotBulkGroupTest.Approved approved,int times)throws Exception{
    var lines=new String(approved.csv(),StandardCharsets.UTF_8).split("\n");
    var text=new StringBuilder(lines[0]).append('\n');
    for(int i=0;i<times;i++)for(int l=1;l<lines.length;l++)
      text.append(i*(lines.length-1)+l).append(lines[l],lines[l].indexOf(';'),lines[l].length()).append('\n');
    byte[] csv=text.toString().getBytes(StandardCharsets.UTF_8);
    var source=approved.source();
    var plan=source.plan();
    int rows=times*(lines.length-1);
    var old=plan.execution;
    var configuration=new HashMap<>(old.configuration());
    configuration.putAll(Map.of("expectedHash",digest(csv),"expectedSize",(long)csv.length,"maxRows",rows));
    var execution=new ExecutionBundle(old.bundleId(),old.bundleVersion(),old.checksum(),old.sourceId(),old.acquisitionMode(),
        old.bindingRef(),configuration);
    var field=MappingPlan.class.getDeclaredField("execution");
    field.setAccessible(true);
    field.set(plan,execution);
    ((ObjectNode)plan.source.required("observed")).put("rowCount",rows).put("fileHash",digest(csv));
    var asset=((ObjectNode)source.asset().deepCopy()).put("fileHash",digest(csv));
    var hashes=asset.putArray("rowHashes");
    var groups=asset.putArray("rowGroups");
    var fields=List.copyOf(plan.fields.keySet());
    try(var records=ManagedTabularAdapter.csvV2((ref,size,hash)->csv).open(execution,new AdapterSpi.Checkpoint(Map.of("ordinal",0L)))){
      for(var record=records.next();record.isPresent();record=records.next()){
        hashes.add(digest(MappingInput.selected(fields,record.get().payload())));
        groups.add(source.asset().at("/rowGroups/0"));
      }
    }
    return new LotBulkGroupTest.Approved(new LotBulkFile.Source(source.lot(),plan,source.position(),asset,source.changes(),
        source.reference()),csv,null);
  }

  @Test void elementsOfAnApprovedFile()throws Exception{
    var approved=LotBulkGroupTest.approved();
    var payloads=new ArrayList<JsonNode>();
    var envelopes=new ArrayList<JsonNode>();
    var proofs=new ArrayList<JsonNode>();
    try(var pool=Executors.newFixedThreadPool(1)){
      for(var row:rows(approved,pool))for(var contribution:row.trace().path("contributions")){
        var source=approved.source();
        var message=LotHandoff.reconstruct(source.plan(),source.lot(),row.trace(),contribution,
            LotSource.inFile(source.lot(),source.position(),row.trace(),contribution,source.reference())).message();
        var payload=(ObjectNode)message.required("payload").deepCopy();
        var resolved=payload.remove("codeResolutions");
        if(resolved!=null)resolved.forEach(proofs::add);
        payloads.add(payload);
        envelopes.add(message.deepCopy().set("payload",payload));
      }
    }
    var interpreted=new InterpretedContractValidator(JSON);
    int threads=Integer.getInteger("load.threads",8);
    try(var pool=Executors.newFixedThreadPool(threads)){
      if(!Boolean.getBoolean("load.conversion")){
        measure("interpreted",pool,threads,payloads.size(),60_000,i->{
          interpreted.validate(HANDOFF,payloads.get(i));
          interpreted.validateDefinition(LOT,"lotHandoff",envelopes.get(i));
        });
        measure("compiled",pool,threads,payloads.size(),600_000,i->{
          CONTRACTS.validate(HANDOFF,payloads.get(i));
          CONTRACTS.validateDefinition(LOT,"lotHandoff",envelopes.get(i));
        });
        measure("proof interpreted",pool,threads,proofs.size(),60_000,i->interpreted.exchange(CodelistV3.SCHEMA,"value",proofs.get(i)));
        measure("proof compiled",pool,threads,proofs.size(),600_000,i->CONTRACTS.exchange(CodelistV3.SCHEMA,"value",proofs.get(i)));
      }
      var file=repeated(approved,Integer.getInteger("load.times",10_000));
      for(int round=0;round<Integer.getInteger("load.rounds",4);round++){
        long cpu=cpu(),started=System.nanoTime(),elements=0;
        var hash=java.security.MessageDigest.getInstance("SHA-256");
        try(var reading=new LotBulkFile(file.source(),file.csv(),0,true,n->true,pool,2*threads)){
          for(var row=reading.next();row!=null;row=reading.next()){
            hash.update(row.json());
            if(round==0)hash.update(canonical(row.trace()));
            for(var element:row.elements()){
              hash.update(element.json());
              elements++;
            }
          }
        }
        print("whole conversion",threads,System.nanoTime()-started,cpu()-cpu,elements);
        System.out.println("LOAD bytes "+HexFormat.of().formatHex(hash.digest()));
      }
    }
  }
  private static List<LotBulkFile.Row> rows(LotBulkGroupTest.Approved file,ExecutorService pool){
    var rows=new ArrayList<LotBulkFile.Row>();
    try(var reading=new LotBulkFile(file.source(),file.csv(),0,true,n->true,pool,4)){
      for(var row=reading.next();row!=null;row=reading.next())rows.add(row);
    }
    return rows;
  }
  private static void measure(String name,ExecutorService pool,int threads,int items,int each,Work work)throws Exception{
    for(int round=0;round<5;round++){
      long cpu=cpu(),started=System.nanoTime();
      var futures=new ArrayList<Future<?>>();
      for(int t=0;t<threads;t++)futures.add(pool.submit(()->{for(int i=0;i<each;i++)work.run(i%items);}));
      for(var future:futures)future.get();
      print(name,threads,System.nanoTime()-started,cpu()-cpu,(long)threads*each);
    }
  }
  /** Of the whole process: other programs lengthen the elapsed time, not this one. */
  private static long cpu(){
    return ((com.sun.management.OperatingSystemMXBean)java.lang.management.ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime();
  }
  private static void print(String name,int threads,long nanos,long cpu,long elements){
    System.out.printf(Locale.ROOT,"LOAD %-18s threads=%d elements=%d ms=%d cpuMicrosPerElement=%.1f%n",name,threads,elements,
        nanos/1_000_000,cpu/1000.0/elements);
  }
}
