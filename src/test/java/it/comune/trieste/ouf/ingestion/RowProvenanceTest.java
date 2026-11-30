package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;

import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RowProvenanceTest {
  private static final Map<String,Object> MAPPING=Map.of("version",1,"mappings",List.of(
    Map.of("sourceField","consultation","target","ROW","type","CONSULTED_ON")));

  @Test void onlyTheApprovedColumnSuppliesTheCivilDate(){
    var bundle=bundle(Map.of("publishedBundle",Map.of("provenanceMappings",MAPPING)));
    assertThat(RowProvenance.render(bundle,Map.of("consultation","2024-02-29","observedAt","2026-11-30T10:00:00Z")))
      .isEqualTo(Map.of("version",1,"row",Map.of("consultedOn",Map.of("value","2024-02-29","sourceField","consultation"))));
    assertThat(RowProvenance.render(bundle,Map.of("consultation"," "))).isEmpty();
    assertThat(RowProvenance.render(bundle(Map.of("provenanceMappings",MAPPING)),Map.of("consultation","2024-02-29"))).isEmpty();
  }

  @ParameterizedTest @ValueSource(strings={"2025-02-29","2026-11-30T10:00:00Z","2026-1-02"})
  void invalidDatesNeverProduceProvenance(String date){
    var bundle=bundle(Map.of("publishedBundle",Map.of("provenanceMappings",MAPPING)));
    assertThatThrownBy(()->RowProvenance.render(bundle,Map.of("consultation",date))).hasMessage("ING_PROPERTY_PROVENANCE_INVALID");
  }

  @Test void urlIsPreservedAsTextAndEncodedCredentialsAreRejected(){
    var mapping=Map.of("version",1,"mappings",List.of(Map.of("sourceField","citation","target","ROW","type","SOURCE_URL")));
    var bundle=bundle(Map.of("publishedBundle",Map.of("provenanceMappings",mapping)));
    String url="https://"+String.join(".","fixture","invalid")+"/catalogue?page=1";
    assertThat(RowProvenance.render(bundle,Map.of("citation",url))).isEqualTo(
      Map.of("version",1,"row",Map.of("sourceUrl",Map.of("value",url,"sourceField","citation"))));
    assertThatThrownBy(()->RowProvenance.render(bundle,Map.of("citation",url+"&%74oken=fixture")))
      .hasMessage("ING_PROPERTY_PROVENANCE_INVALID");
  }

  @ParameterizedTest @ValueSource(strings={"?passwd=fixture","?%70aSsWd=fixture","#passwd=fixture"})
  void passwordAliasesAreRejectedBeforeProvenanceIsRendered(String suffix){
    var mapping=Map.of("version",1,"mappings",List.of(Map.of("sourceField","citation","target","ROW","type","SOURCE_URL")));
    var bundle=bundle(Map.of("publishedBundle",Map.of("provenanceMappings",mapping)));
    assertThatThrownBy(()->RowProvenance.render(bundle,Map.of("citation","https://fixture.invalid/catalogue"+suffix)))
      .hasMessage("ING_PROPERTY_PROVENANCE_INVALID");
  }

  private static ExecutionBundle bundle(Map<String,Object> config){
    return new ExecutionBundle("bundle","1","fixture","source",VerticalSourceAdapter.MODE,null,config);
  }
}
