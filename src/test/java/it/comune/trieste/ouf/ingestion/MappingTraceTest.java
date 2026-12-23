package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;

class MappingTraceTest {
  @Test void theTraceNamesTheReasonAndNeverAValue(){
    var failure=new IllegalStateException("Mario Rossi",new IllegalArgumentException("CODELIST_RULE"));
    var trace=MappingApi.trace(failure);
    assertTrue(trace.startsWith("IllegalStateException at MappingTraceTest.java:"),trace);
    assertTrue(trace.contains(" < IllegalArgumentException:CODELIST_RULE at "),trace);
    assertFalse(trace.contains("Rossi"));
    assertEquals("",MappingApi.trace(null));
  }
}
