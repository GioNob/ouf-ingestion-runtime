package it.comune.trieste.ouf.ingestion;

import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AcquisitionEvidenceApiTest {
  @Test void onlyTheAcquisitionPolicyDenialHasAPublicCode()throws Exception{
    var service=mock(AcquisitionEvidenceService.class);
    String code="ING_ACQUISITION_NOT_AUTHORIZED";
    when(service.read(any(),any()))
        .thenThrow(new org.springframework.web.server.ResponseStatusException(403,code,null))
        .thenThrow(new org.springframework.web.server.ResponseStatusException(403,"private",null))
        .thenThrow(new org.springframework.web.server.ResponseStatusException(404,code,null));
    var http=MockMvcBuilders.standaloneSetup(new AcquisitionEvidenceApi(service,new TrustedAuthorizationContext()))
        .addFilters(new OwnerReadFilter()).build();
    var request=post(GatewayReadReceiptVerifier.ACQUISITION_PATH).contentType("application/json")
        .content("{\"sourceId\":\"s\",\"runId\":\""+UUID.randomUUID()+"\"}")
        .with(r->{TestAuthorization.bind(r,"reader","HUMAN",AcquisitionEvidenceService.CAPABILITIES);return r;});
    http.perform(request).andExpect(status().isForbidden()).andExpect(content().string("{\"code\":\""+code+"\"}"))
        .andExpect(header().string("Cache-Control","no-store"));
    http.perform(request).andExpect(status().isForbidden()).andExpect(content().string(""));
    http.perform(request).andExpect(status().isNotFound()).andExpect(content().string(""));
  }

  @Test void aStalledReadReturnsWaitBeforeTwentySecondsAndDiscardsLateEvidence()throws Exception{
    var service=mock(AcquisitionEvidenceService.class);
    when(service.read(any(),any())).thenAnswer(call->{
      Thread.sleep(20_100);
      return Map.of("items",List.of("private"));
    });
    var http=MockMvcBuilders.standaloneSetup(new AcquisitionEvidenceApi(service,new TrustedAuthorizationContext()))
        .addFilters(new OwnerReadFilter()).build();
    var request=post(GatewayReadReceiptVerifier.ACQUISITION_PATH).contentType("application/json")
        .content("{\"sourceId\":\"s\",\"runId\":\""+UUID.randomUUID()+"\"}")
        .with(r->{TestAuthorization.bind(r,"reader","HUMAN",AcquisitionEvidenceService.CAPABILITIES);return r;});
    long start=System.nanoTime();
    http.perform(request).andExpect(status().isServiceUnavailable()).andExpect(header().string("Retry-After","5"))
        .andExpect(jsonPath("$.state").value("WAITING")).andExpect(jsonPath("$.items").doesNotExist());
    org.junit.jupiter.api.Assertions.assertTrue(System.nanoTime()-start<20_000_000_000L);
  }

  @Test void missingPolicyWaitsBeforeDatabaseAccess()throws Exception{
    var service=mock(AcquisitionEvidenceService.class);
    var http=MockMvcBuilders.standaloneSetup(new AcquisitionEvidenceApi(service,new TrustedAuthorizationContext()))
        .addFilters(new OwnerReadFilter()).build();
    String body="{\"sourceId\":\"s\",\"runId\":\""+UUID.randomUUID()+"\"}";
    http.perform(post(GatewayReadReceiptVerifier.ACQUISITION_PATH).contentType("application/json").content(body)
        .with(r->{
          r.setUserPrincipal(TestAuthorization.principal("reader","HUMAN",AcquisitionEvidenceService.CAPABILITIES));
          return r;
        })).andExpect(status().isServiceUnavailable()).andExpect(header().string("Retry-After","5"));
    verifyNoInteractions(service);
  }

  @Test void policyReplacedDuringReadCannotReleaseTheOldResult()throws Exception{
    var service=mock(AcquisitionEvidenceService.class);
    var http=MockMvcBuilders.standaloneSetup(new AcquisitionEvidenceApi(service,new TrustedAuthorizationContext()))
        .addFilters(new OwnerReadFilter()).build();
    final var runtime=TestAuthorization.runtime("reader","HUMAN",AcquisitionEvidenceService.CAPABILITIES);
    when(service.read(any(),any())).thenAnswer(call->{
      var b=runtime.currentSnapshot().bundle();
      TestAuthorization.install(runtime,new it.comune.trieste.ouf.authorization.AuthorizationPolicy.PolicyBundle(
          b.bundleId(),2,b.publishedAt(),b.capabilities(),List.of()));
      return Map.of("items",List.of("private"));
    });
    String body="{\"sourceId\":\"s\",\"runId\":\""+UUID.randomUUID()+"\"}";
    http.perform(post(GatewayReadReceiptVerifier.ACQUISITION_PATH).contentType("application/json").content(body)
        .with(r->{
          r.setUserPrincipal(TestAuthorization.principal("reader","HUMAN",AcquisitionEvidenceService.CAPABILITIES));
          r.getServletContext().setAttribute(it.comune.trieste.ouf.authorization.ServletAuthorization.RUNTIME,runtime);
          return r;
        })).andExpect(status().isServiceUnavailable()).andExpect(jsonPath("$.items").doesNotExist());
  }

  @Test void databaseOutageReturnsOnlyRetryAdviceAndNextAuthorizedRequestCanProceed()throws Exception{
    var service=mock(AcquisitionEvidenceService.class);
    when(service.read(any(),any())).thenThrow(new org.springframework.transaction.CannotCreateTransactionException("private"))
        .thenReturn(Map.of("schema","ouf.ingestion.acquisition-evidence.v1","items",List.of(),"partial",false));
    var http=MockMvcBuilders.standaloneSetup(new AcquisitionEvidenceApi(service,new TrustedAuthorizationContext()))
        .addFilters(new OwnerReadFilter()).build();
    String body="{\"sourceId\":\"source\",\"runId\":\""+UUID.randomUUID()+"\",\"limit\":100,\"afterLineageId\":\""+UUID.randomUUID()+"\"}";
    var request=post(GatewayReadReceiptVerifier.ACQUISITION_PATH).contentType("application/json").content(body)
        .with(r->{TestAuthorization.bind(r,"reader","HUMAN",AcquisitionEvidenceService.CAPABILITIES);return r;});
    http.perform(request).andExpect(status().isServiceUnavailable()).andExpect(header().string("Retry-After","5"))
        .andExpect(jsonPath("$.state").value("WAITING")).andExpect(jsonPath("$.items").doesNotExist());
    http.perform(request).andExpect(status().isOk()).andExpect(jsonPath("$.schema").value("ouf.ingestion.acquisition-evidence.v1"));
  }
  @Test void closedDecoderRejectsDuplicateUnknownNullCoercedAndOversizedRequestsBeforeServiceIo()throws Exception{
    var service=mock(AcquisitionEvidenceService.class);
    var http=MockMvcBuilders.standaloneSetup(new AcquisitionEvidenceApi(service,new TrustedAuthorizationContext()))
        .addFilters(new OwnerReadFilter()).build();
    String id=UUID.randomUUID().toString(),valid="{\"sourceId\":\"s\",\"runId\":\""+id+"\"}";
    for(String body:List.of("{}",valid+"{}",valid.replace("\"s\"","null"),valid.replace("\"s\"","4"),
        valid.replace("\"sourceId\"","\"sourceId\":\"other\",\"sourceId\""),valid.replace("}",",\"unknown\":true}"),
        valid.replace("}",",\"limit\":1.5}"),valid.replace("}",",\"limit\":\"1\"}"),valid.replace("}",",\"limit\":101}"),
        valid.replace("}",",\"afterHandoffId\":\"udp\"}"),valid.replace("}",",\"limit\":0}"),valid.replace("}",",\"afterLineageId\":null}"),valid.replace(id,"00000000-0000-0000-0000-000000000000"),
        valid.replace("\"s\"","\""+"s".repeat(4097)+"\"")))
      http.perform(post("/api/internal/v1/ingestion/operations/acquisition").contentType("application/json").content(body)).andExpect(status().isBadRequest());
    verifyNoInteractions(service);
    when(service.read(any(),any())).thenReturn(Map.of("partial",false));
    http.perform(post("/api/internal/v1/ingestion/operations/acquisition").contentType("application/json").content(valid)
      .with(r->{TestAuthorization.bind(r,"reader","HUMAN",AcquisitionEvidenceService.CAPABILITIES);return r;}))
      .andExpect(status().isOk()).andExpect(jsonPath("$.partial").value(false));
    verify(service).read(eq(new AcquisitionEvidenceApi.Query("s",UUID.fromString(id),50,null)),any());
  }
}
