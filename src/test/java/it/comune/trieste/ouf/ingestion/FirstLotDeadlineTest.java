package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class FirstLotDeadlineTest {
  @Test void controlClaimCanOnlyCheckMandateEvenWithSourceBudgetSpent(){
    var request=CodelistExchangeTest.fresh();
    var db=mock(CodelistRecoveryRepository.class);
    var peer=mock(CodelistPrepublicationReader.Source.class);
    for(int fence=1;fence<=3;fence++){
      var claim=new CodelistRecoveryRepository.Claim("t1","src1",request.path("operationId").asText(),
          fence,request,null,null,true,129);
      when(db.claimMandate()).thenReturn(Optional.of(claim));
      if(fence==2)when(peer.probeMandate(request,fence)).thenThrow(new LotRuntime.Transient(java.time.Duration.ofHours(5)));
      else when(peer.probeMandate(request,fence)).thenReturn(
          CodelistRecoveryRuntimeTest.mandateProbe(request,fence,fence==1?"CURRENT":"REVOKED"));
      new CodelistPrepublicationReader(db,peer).tick();
      if(fence==3)verify(db).pause(eq(claim),argThat(f->"ING_CODELIST_MANDATE_REVOKED".equals(f.getMessage())));
      else verify(db).checkedMandate(claim,fence==1?null:java.time.Duration.ofHours(5));
    }
    verify(peer,times(3)).probeMandate(eq(request),anyLong());
    verifyNoMoreInteractions(peer);
    verify(db,never()).resume(any(),any());
    verify(db,never()).page(any(),any(),any(),anyBoolean());
  }

  @Test void pollChecksLocalDeadlinesEvenWithoutRemoteCandidate(){
    var sql=mock(JdbcTemplate.class);
    var source=mock(CodelistPrepublicationReader.Source.class);
    new CodelistPrepublicationReader(new CodelistRecoveryRepository(sql,null,10),source).tick();
    verifyNoInteractions(source);
    verify(sql).update(argThat((String statement)->statement.contains("MANDATE_EXPIRED")
        && statement.contains("24 hours") && statement.contains("incident_open")
        && !statement.contains("due<=")));
  }
}
