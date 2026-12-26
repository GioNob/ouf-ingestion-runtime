package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class CsvKeyFileTest {
  @Test void admissionOfOneHundredThousandCollisions()throws Exception{
    int collisions=100_000;
    var file=new StringBuilder("sigla;lista;voce\n");
    var asset=obj();
    var hashes=asset.putArray("rowHashes");
    var labels=asset.putArray("rowGroups");
    for(int i=0;i<=collisions;i++){
      String key=i==collisions?"unique":"same";
      file.append(key).append(";A;").append(i).append('\n');
      hashes.add(h(obj().put("sigla",key).put("lista","A").put("voce",String.valueOf(i))));
      labels.add(i==collisions?"all":"!KEY_REPEATED");
    }
    var bytes=file.toString().getBytes(StandardCharsets.UTF_8);
    var hash=digest(bytes);
    var config=Map.<String,Object>of("expectedHash",hash,"expectedSize",bytes.length,"maxRows",collisions+1,
        "maxColumns",3,"maxCellChars",64,"identityFields",List.of("sigla"),"csvDelimiter",";");
    var bundle=new ExecutionBundle("bundle","1",hash,"source","INTERNAL_MANAGED_CSV","object:fixture",config);
    var doc=LotVectors.fixture("esempi/bundle-liste");
    var plan=new MappingPlan(doc,LotVectors.archive("liste",doc),bundle);
    ((ObjectNode)plan.source.required("observed")).put("fileHash",hash).put("rowCount",collisions+1);
    asset.put("fileHash",hash).set("unitProfileRef",plan.source.required("unitProfileRef"));
    var adapter=ManagedTabularAdapter.csvV2((ref,size,digest)->bytes);
    var heap=ManagementFactory.getMemoryMXBean();
    var peak=new AtomicLong(heap.getHeapMemoryUsage().getUsed());
    try(var sampler=Executors.newSingleThreadScheduledExecutor()){
      sampler.scheduleAtFixedRate(()->peak.accumulateAndGet(heap.getHeapMemoryUsage().getUsed(),Math::max),0,5,TimeUnit.MILLISECONDS);
      long start=System.nanoTime();
      new ManagedTabularAdapter.Reading(plan,asset,collisions).run(()->{
        try(var cursor=adapter.open(bundle,new AdapterSpi.Checkpoint(Map.of("ordinal",collisions)))){
          assertEquals("unique",cursor.next().orElseThrow().payload().get("sigla"));
          assertTrue(cursor.next().isEmpty());
        }
        return null;
      });
      System.out.printf("CSV file 100000 collisions %d ms peak %d KiB%n",(System.nanoTime()-start)/1000000,peak.get()/1024);
    }
  }
}
