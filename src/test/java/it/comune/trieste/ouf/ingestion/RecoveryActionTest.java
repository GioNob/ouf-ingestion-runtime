package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RecoveryActionTest {
  @ParameterizedTest @ValueSource(strings={"acquisition_retry_at","delivery_retry_at"})
  void aForbiddenReadOrDeliveryShowsTheReasonAndKeepsTheNextAttempt(String column){
    var row=new HashMap<String,Object>();
    var due=Instant.parse("2026-01-01T01:00:00Z");
    row.put("persisted_state","RUNNING");
    row.put("error_code","ING_EXECUTION_GATEWAY_403");
    row.put(column,Timestamp.from(due));
    var view=new OperationalRecovery(Duration.ofDays(1)).project(row);
    assertEquals("AUTOMATIC_RETRY",view.get("recoveryAction"));
    assertEquals(due.toString(),view.get("retryAt"));
    assertEquals(RecoveryAction.NOT_AUTHORIZED,view.get("personMessage"));
  }

  @Test void executionDenialsUseTheSourceAuthorizationMessage(){
    assertTrue(RecoveryAction.refused("ING_EXECUTION_GATEWAY_403"));
    assertTrue(RecoveryAction.NOT_AUTHORIZED.contains("la fonte non è autorizzata"));
    assertTrue(RecoveryAction.refused("ING_ACTIVATION_GATEWAY_403"));
    assertTrue(RecoveryAction.refused("ING_PUBLICATION_OMITTED"));
    assertFalse(RecoveryAction.refused("ING_EXECUTION_GATEWAY_401"));
    assertFalse(RecoveryAction.refused(null));
  }
}
