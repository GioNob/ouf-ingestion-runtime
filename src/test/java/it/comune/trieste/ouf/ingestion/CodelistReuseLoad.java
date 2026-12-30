package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * What a vocabulary already present for the Ente costs to a new source, on the real database.
 * Not part of the suite: run it by name, -Dtest=CodelistReuseLoad.
 */
@SpringBootTest
@EnabledIfEnvironmentVariable(named="OUF_LOT_RETURN_FIXTURE",matches="synthetic")
class CodelistReuseLoad {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;

  private static ObjectNode source(ObjectNode index,String tenant,String name)throws Exception{
    index.withObject("/evidence/context").put("tenant",tenant);
    index.withObject("/receipt").put("tenant",tenant);
    return VocabularyMemory.source(index,name);
  }
  private long stage(JsonNode f,String tenant,int pages){
    var semantic=new CodelistIndexReuseTest.Semantic(f);
    long from=System.nanoTime();
    new CodelistSemanticClient(db,tx,semantic.gateway,tenant,536870912).stageV2(CodelistIndexReuseTest.mapping(f));
    long spent=(System.nanoTime()-from)/1_000_000;
    assertEquals(pages,semantic.pages().size());
    return spent;
  }
  private long compile(CodelistIndexCache cache,JsonNode f){
    long from=System.nanoTime();
    assertTrue(VocabularyMemory.compile(cache,f).resolve(VocabularyMemory.cell(f,VocabularyMemory.name(7,"x"))).has("reason"));
    return (System.nanoTime()-from)/1_000_000;
  }

  @ParameterizedTest @ValueSource(ints={8_000,35_700})
  void aNewSourceOfAKnownVocabulary(int concepts)throws Exception{
    var index=VocabularyMemory.named(VocabularyMemory.rich(concepts,"x"));
    String tenant=CodelistIndexReuseTest.ente();
    int pages=index.get("pages").size();
    var out=new StringBuilder("XX concepts="+concepts+" pages="+pages+" first="+stage(source(index,tenant,"first"),tenant,pages));
    var later=new ArrayList<long[]>();
    var resident=VocabularyMemory.cache(db);
    for(int round=1;round<=6;round++){
      var mine=source(index,tenant,"source-"+round);
      long stage=stage(mine,tenant,0),again=stage(mine,tenant,0);
      long cold=compile(VocabularyMemory.cache(db),mine),warm=compile(resident,mine);
      long[] times={stage,again,cold,warm};
      if(round==1)out.append(" round1=").append(Arrays.toString(times));
      else later.add(times);
    }
    var median=new long[4];
    for(int i=0;i<4;i++){
      int k=i;
      median[i]=later.stream().mapToLong(times->times[k]).sorted().skip(later.size()/2).findFirst().orElseThrow();
    }
    // Stage of a new source, the same CHECK again, compilation with an empty memory and with the index already in it.
    System.out.println(out.append(" median[stage,again,compile,resident]=").append(Arrays.toString(median)));
  }
}
