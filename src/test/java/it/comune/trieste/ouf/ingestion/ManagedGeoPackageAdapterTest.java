package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;
import it.comune.trieste.ouf.geopackage.GeoPackageFixtures;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ManagedGeoPackageAdapterTest {
  @TempDir Path temp;

  @Test void rejectsOnlyTheSelectedLayerAndReportsItsClassification() throws Exception {
    for (boolean rejectedFirst : List.of(true, false)) {
      byte[] bytes = GeoPackageFixtures.mixed(temp, rejectedFirst);
      String valid = rejectedFirst ? "z_valid" : "a_valid";
      String rejected = rejectedFirst ? "a_rejected" : "z_rejected";
      var rows = read(bytes, Map.of(), Map.of("layer", valid, "identityFields", List.of("fid")));
      assertThat(rows).extracting(row -> row.provenance().get("featureId")).containsExactly(4, 19);
      assertThatThrownBy(() -> read(bytes, Map.of(), Map.of("layer", rejected)))
          .isInstanceOfSatisfying(AdapterSpi.AdapterException.class, e -> {
            assertThat(e.code()).isEqualTo("ING_MANAGED_GPKG_GPKG_PRIMARY_KEY_INVALID");
            assertThat(e.errorClass()).isEqualTo(AdapterSpi.ErrorClass.DATA);
          });
    }
  }

  @Test void stableFeatureKeysSurviveReloadAndResumeWhileLayersRemainSeparate()throws Exception{
    var first=read("cameras",Map.of());var reload=read("cameras-reloaded",Map.of());
    assertThat(first.get(0).sourceObjectId()).isEqualTo(reload.get(1).sourceObjectId());
    assertThat(first.get(1).sourceObjectId()).isEqualTo(reload.get(0).sourceObjectId());
    assertThat(first.get(0).sourceObjectId()).isNotEqualTo(first.get(1).sourceObjectId());
    assertThat(read("cameras",Map.of("ordinal",1))).hasSize(1).first().isEqualTo(first.get(1));
    assertThat(first.get(0).provenance()).containsEntry("layer","cameras").containsKey("contentHash");
    assertThat(ManagedGeoPackageAdapter.identity("src","cabinets",Map.of("code","CAM-1"),List.of("code"))).isNotEqualTo(first.get(0).sourceObjectId());
  }
  @Test void interruptedReadCanResumeFromTheSameCheckpoint() throws Exception {
    var checkpoint = Map.<String,Object>of("ordinal", 1);
    Thread.currentThread().interrupt();
    try {
      assertThatThrownBy(() -> read("cameras", checkpoint))
          .isInstanceOfSatisfying(AdapterSpi.AdapterException.class, e -> {
            assertThat(e.code()).isEqualTo("ING_GPKG_CANCELLED");
            assertThat(e.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
          });
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
    assertThat(read("cameras", checkpoint)).containsExactly(read("cameras", Map.of()).getLast());
  }
  @Test void lengthEncodingPreventsCompositeDelimiterCollisions(){
    String a=ManagedGeoPackageAdapter.identity("s","l",Map.of("a","x\u001fb=y","b","z"),List.of("a","b"));
    String b=ManagedGeoPackageAdapter.identity("s","l",Map.of("a","x","b","y\u001fb=z"),List.of("a","b"));assertThat(a).isNotEqualTo(b);
  }
  @Test void failsClosedForMissingKeysUnknownLayersAndChangedCrsOrHash(){
    for(var change:List.of(Map.<String,Object>of("identityFields",List.of()),Map.<String,Object>of("identityFields",List.of("cabinet")),Map.<String,Object>of("layer","missing"),Map.<String,Object>of("sourceCrs","EPSG:6708"),Map.<String,Object>of("expectedHash","sha256:"+"0".repeat(64))))assertThatThrownBy(()->read("cameras",Map.of(),change)).isInstanceOf(AdapterSpi.AdapterException.class);
  }
  private List<AdapterSpi.SourceRecord> read(String fixture,Map<String,Object> checkpoint)throws Exception{
    return read(fixture,checkpoint,Map.of());
  }
  private List<AdapterSpi.SourceRecord> read(String fixture,Map<String,Object> checkpoint,Map<String,Object> changes)throws Exception{
    try (var input = getClass().getResourceAsStream("/geopackage/" + fixture + ".gpkg")) {
      return read(input.readAllBytes(), checkpoint, changes);
    }
  }
  private List<AdapterSpi.SourceRecord> read(byte[] bytes,Map<String,Object> checkpoint,Map<String,Object> changes)throws Exception{
    String hash="sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    var config=new LinkedHashMap<String,Object>(Map.<String,Object>of("expectedSize",bytes.length,"expectedHash",hash,"layer","cameras","sourceCrs","EPSG:4326","geometryColumn","geom","identityFields",List.of("code"),"maxRows",100,"maxCellChars",1000));config.putAll(changes);
    var adapter=new ManagedGeoPackageAdapter((ref,size,expected)->bytes);
    var bundle=new ExecutionBundle("b","1","checksum","src","INTERNAL_MANAGED_GEOPACKAGE","object://fixture",config);var rows=new ArrayList<AdapterSpi.SourceRecord>();
    try(var cursor=adapter.open(bundle,new AdapterSpi.Checkpoint(checkpoint))){for(var next=cursor.next();next.isPresent();next=cursor.next())rows.add(next.orElseThrow());}return rows;
  }
}
