package it.comune.trieste.ouf.geopackage;

import static it.comune.trieste.ouf.geopackage.GeoPackageFixtures.*;
import static org.assertj.core.api.Assertions.*;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class GeoPackageReaderTest {
  @TempDir Path temp;

  @Test void reusesTheHistoricalCamerasAndReloadFixtures() throws Exception {
    for (String fixture : List.of("cameras", "cameras-reloaded")) {
      try (var input = getClass().getResourceAsStream("/geopackage/" + fixture + ".gpkg");
           var reader = new GeoPackageReader(input.readAllBytes())) {
        var layers = reader.layers();
        assertThat(layers).hasSize(2);
        var cameras = reader.layer("cameras").orElseThrow();
        assertThat(cameras.crs()).isEqualTo("EPSG:4326");
        assertThat(cameras.primaryKey()).isEqualTo("fid");
        var rows = reader.features(cameras, 100, 1000);
        assertThat(rows).hasSize(2);
        assertThat(rows).anyMatch(row -> row.containsKey("cabinet") && row.get("cabinet") == null);
        assertThat(rows).allMatch(row -> String.valueOf(row.get("geom")).contains("EPSG:4326"));
        assertLimit("features", () -> reader.features(cameras, 1, 1000));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void preservesCatalogOrdinalsAndReadsOnlyTheSelectedLayer(boolean rejectedFirst) throws Exception {
    byte[] gpkg = mixed(temp, rejectedFirst);
    String valid = rejectedFirst ? "z_valid" : "a_valid";
    String rejected = rejectedFirst ? "a_rejected" : "z_rejected";

    try (var reader = new GeoPackageReader(gpkg)) {
      var layer = reader.layer(valid).orElseThrow();
      assertThat(reader.features(layer, 10, 100)).extracting(row -> row.get("fid")).containsExactly(4, 19);
      assertThat(reader.features(layer, 10, 100).getLast()).containsEntry("label", null);
      assertThatThrownBy(() -> reader.layer(rejected)).hasMessage("GPKG_PRIMARY_KEY_INVALID");
    }
    try (var reader = new GeoPackageReader(gpkg)) {
      var catalog = reader.catalog();
      assertThat(catalog).extracting(GeoPackageReader.LayerStatus::unitRef).containsExactly("layer:0", "layer:1");
      assertThat(catalog).extracting(GeoPackageReader.LayerStatus::name).containsExactlyElementsOf(
          rejectedFirst ? List.of(rejected, valid) : List.of(valid, rejected));
      var ready = catalog.get(rejectedFirst ? 1 : 0);
      assertThat(ready.featureCount()).isEqualTo(2L);
      assertThat(ready.extent()).isEqualTo(new GeoPackageReader.Extent(13, 45, 14, 46));
      assertThat(ready.layer().columns()).extracting(GeoPackageReader.Column::type)
          .containsExactly("INTEGER", "BLOB", "TEXT");
      assertThat(catalog.get(rejectedFirst ? 0 : 1).rejectionCode()).isEqualTo("GPKG_PRIMARY_KEY_INVALID");
    }
  }

  @Test void classifiesFirstDefectAcrossMetadataDimensionsKeyAndCrs() throws Exception {
    byte[] gpkg = file(temp, db -> {
      execute(db, "CREATE TABLE missing(fid TEXT PRIMARY KEY, geom BLOB)",
          "CREATE TABLE multiple(fid TEXT PRIMARY KEY, geom BLOB, other BLOB)",
          "CREATE TABLE dimensions(fid TEXT PRIMARY KEY, geom BLOB)",
          "CREATE TABLE detected(fid TEXT PRIMARY KEY, geom BLOB)",
          "CREATE TABLE envelope(fid TEXT PRIMARY KEY, geom BLOB)",
          "CREATE TABLE badkey(fid TEXT PRIMARY KEY, geom BLOB)",
          "CREATE TABLE crs(fid INTEGER PRIMARY KEY, geom BLOB)",
          "CREATE TABLE wrong_header(fid INTEGER PRIMARY KEY, geom BLOB)",
          "CREATE TABLE absent_srs(fid INTEGER PRIMARY KEY, geom BLOB)",
          "CREATE TABLE unaffiliated_epsg(fid INTEGER PRIMARY KEY, geom BLOB)");
      register(db, "missing", "geom", "POINT", 99, 9, 1, 0);
      declare(db, "missing", "not_a_column", "POINT", 9, 0, 0);
      register(db, "multiple", "geom", "POINT", 99, 9, 1, 0);
      declare(db, "multiple", "other", "POINT", 99, 0, 0);
      register(db, "dimensions", "geom", "POINT", 99, 9, 0, 2);
      register(db, "detected", "geom", "GEOMETRY", 99, 9, 0, 0);
      insert(db, "detected", "1", null, new byte[]{0});
      var nested = wkb(header(46, 9, 0, ByteOrder.LITTLE_ENDIAN), 7, ByteOrder.LITTLE_ENDIAN).putInt(1);
      wkb(nested, 1001, ByteOrder.BIG_ENDIAN).putDouble(1).putDouble(2).putDouble(3);
      insert(db, "detected", "2", null, nested.array());
      register(db, "envelope", "geom", "POINT", 99, 9, 0, 0);
      var withEnvelope = header(77, 9, 2, ByteOrder.LITTLE_ENDIAN);
      for (int i = 0; i < 6; i++) withEnvelope.putDouble(i);
      wkb(withEnvelope, 1, ByteOrder.LITTLE_ENDIAN).putDouble(1).putDouble(2);
      insert(db, "envelope", "1", null, withEnvelope.array());
      register(db, "badkey", "geom", "POINT", 99, 9, 0, 0);
      register(db, "crs", "geom", "POINT", null, 4326, 0, 0);
      register(db, "wrong_header", "geom", "POINT", 4326, 4326, 0, 0);
      insert(db, "wrong_header", 1, null, point(9, 1, 2, ByteOrder.LITTLE_ENDIAN));
      register(db, "absent_srs", "geom", "POINT", 1234, 1234, 0, 0);
      register(db, "unaffiliated_epsg", "geom", "POINT", 9, 9, 0, 0);
    });

    try (var reader = new GeoPackageReader(gpkg)) {
      var expected = Map.of("missing", "GPKG_METADATA_MISSING", "multiple", "GPKG_MULTIPLE_GEOMETRY_COLUMNS",
          "dimensions", "GPKG_GEOMETRY_3D", "detected", "GPKG_GEOMETRY_3D", "envelope", "GPKG_GEOMETRY_3D",
          "badkey", "GPKG_PRIMARY_KEY_INVALID", "crs", "GPKG_CRS_UNDECLARED", "wrong_header", "GPKG_CRS_UNDECLARED",
          "absent_srs", "GPKG_CRS_UNDECLARED", "unaffiliated_epsg", "GPKG_CRS_UNDECLARED");
      assertThat(reader.catalog()).hasSize(expected.size()).allSatisfy(status -> {
        assertThat(status.layer()).isNull();
        assertThat(status.rejectionCode()).isEqualTo(expected.get(status.name()));
      });
      assertThat(reader.layers()).isEmpty();
    }
  }

  @Test void skipsViewsVirtualTablesAndShadowTablesButAllowsQuotedOrdinaryNames() throws Exception {
    String quoted = "pier \"VIRTUAL\"";
    byte[] gpkg = file(temp, db -> {
      execute(db, "CREATE VIEW view_layer AS SELECT 1 AS fid, X'00' AS geom",
          "CREATE VIRTUAL TABLE spatial USING rtree(fid,min_x,max_x,min_y,max_y)",
          "CREATE TABLE \"pier \"\"VIRTUAL\"\"\"(fid INTEGER PRIMARY KEY, geom BLOB)");
      for (String name : List.of("view_layer", "spatial", "spatial_node", quoted)) {
        register(db, name, "geom", "POINT", 4326, 4326, 0, 0);
      }
      insert(db, quoted, 1, null, point(4326, 13.7, 45.6, ByteOrder.LITTLE_ENDIAN));
    });
    try (var reader = new GeoPackageReader(gpkg)) {
      var layer = reader.layer(quoted).orElseThrow();
      assertThat(reader.features(layer, 10, 100)).hasSize(1);
      assertThat(reader.catalog()).filteredOn(status -> !status.name().equals(quoted))
          .extracting(GeoPackageReader.LayerStatus::rejectionCode).containsOnly("GPKG_METADATA_MISSING");
    }
  }

  @Test void preservesProjectedMultiPolygonAndOmitsIncompleteExtent() throws Exception {
    byte[] gpkg = file(temp, db -> {
      execute(db, "CREATE TABLE footprints(fid INTEGER PRIMARY KEY, geom BLOB, label TEXT)");
      register(db, "footprints", "geom", "MULTIPOLYGON", 10000, 10000, 0, 0);
      execute(db, "UPDATE gpkg_contents SET max_y=NULL");
      var shape = wkb(header(94, 10000, 0, ByteOrder.BIG_ENDIAN), 6, ByteOrder.LITTLE_ENDIAN).putInt(1);
      wkb(shape, 3, ByteOrder.BIG_ENDIAN).putInt(1).putInt(4);
      for (double[] xy : new double[][]{{400000, 5050000}, {400010, 5050000}, {400010, 5050010}, {400000, 5050000}}) {
        shape.putDouble(xy[0]).putDouble(xy[1]);
      }
      insert(db, "footprints", 5, "synthetic", shape.array());
    });
    try (var reader = new GeoPackageReader(gpkg)) {
      var status = reader.catalog().getFirst();
      assertThat(status.extent()).isNull();
      var expectedGeometry = Map.of("type", "MultiPolygon", "coordinates", List.of(List.of(List.of(
          List.of(400000.0, 5050000.0), List.of(400010.0, 5050000.0), List.of(400010.0, 5050010.0),
          List.of(400000.0, 5050000.0)))));
      assertThat(reader.features(status.layer(), 10, 100).getFirst())
          .containsEntry("geom", Map.of("crs", "EPSG:6708", "geoJson", expectedGeometry));
    }
  }

  @Test void rejectsNonGeoPackageAndUnreadableCatalog() throws Exception {
    assertThatThrownBy(() -> new GeoPackageReader(new byte[120])).hasMessage("GPKG_INVALID_OR_UNSUPPORTED");
    byte[] sqliteWithoutAppId = file(temp, db -> execute(db, "PRAGMA application_id=0"));
    assertThatThrownBy(() -> new GeoPackageReader(sqliteWithoutAppId)).hasMessage("GPKG_INVALID_OR_UNSUPPORTED");
    byte[] view = file(temp, db -> execute(db, "DROP TABLE gpkg_contents",
        "CREATE VIEW gpkg_contents AS SELECT 'fake' AS table_name,'features' AS data_type"));
    assertThatThrownBy(() -> new GeoPackageReader(view)).hasMessage("GPKG_INVALID_OR_UNSUPPORTED");
  }

  @Test void boundsFilesCatalogsColumnsRowsAndCells() throws Exception {
    assertLimit("fileBytes", () -> new GeoPackageReader(new byte[10 * 1024 * 1024 + 1]));
    byte[] catalog = file(temp, db -> execute(db, "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL"
        + " SELECT i+1 FROM n WHERE i<65) INSERT INTO gpkg_contents"
        + " SELECT 'layer_'||i,'features',4326,NULL,NULL,NULL,NULL FROM n"));
    assertLimit("featureTables", () -> new GeoPackageReader(catalog));

    byte[] gpkg = file(temp, db -> {
      var cols = java.util.stream.IntStream.rangeClosed(1, 255).mapToObj(i -> ",c" + i + " TEXT").toList();
      execute(db, "CREATE TABLE wide(fid INTEGER PRIMARY KEY,geom BLOB" + String.join("", cols) + ")",
          "CREATE TABLE many(fid INTEGER PRIMARY KEY,geom BLOB)",
          "CREATE TABLE text_layer(fid INTEGER PRIMARY KEY,geom BLOB,label TEXT)",
          "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10001)"
              + " INSERT INTO many SELECT i,X'00' FROM n");
      register(db, "wide", "geom", "POINT", 4326, 4326, 0, 0);
      register(db, "many", "geom", "POINT", 4326, 4326, 0, 0);
      register(db, "text_layer", "geom", "POINT", 4326, 4326, 0, 0);
      insert(db, "text_layer", 1, "too long", point(4326, 1, 2, ByteOrder.LITTLE_ENDIAN));
    });
    try (var reader = new GeoPackageReader(gpkg)) {
      assertLimit("columns", () -> reader.layer("wide"));
      assertLimit("features", () -> reader.layer("many"));
      var text = reader.layer("text_layer").orElseThrow();
      assertLimit("cellChars", () -> reader.features(text, 10, 1));
      assertThat(reader.features(text, 10, 100)).hasSize(1);
    }
  }

  @Test void rejectsMalformedEmptyAndOutsideProfileWkb() {
    for (var order : List.of(ByteOrder.LITTLE_ENDIAN, ByteOrder.BIG_ENDIAN)) {
      byte[] bytes = point(4326, 13, 45, order);
      assertThat(GeoPackageReader.geometry(bytes, 4326)).containsEntry("type", "Point");
      assertThatThrownBy(() -> GeoPackageReader.geometry(bytes, 6708)).hasMessage("GPKG_CRS_UNDECLARED");
      assertInvalid(Arrays.copyOf(bytes, 30));
      assertInvalid(Arrays.copyOf(bytes, 27));
      bytes[3] |= 32;
      assertInvalid(bytes);
    }
    assertInvalid(point(4326, Double.NaN, Double.NaN, ByteOrder.LITTLE_ENDIAN));
    assertInvalid(line(0));
    assertInvalid(line(1));
    assertInvalid(wkb(header(22, 4326, 0, ByteOrder.BIG_ENDIAN), 4, ByteOrder.LITTLE_ENDIAN).putInt(1)
        .put((byte) 1).putInt(2).array());
    assertLimit("geometryBytes", () -> GeoPackageReader.geometry(line(65_536), 4326));
    byte[] giantCount = wkb(header(17, 4326, 0, ByteOrder.BIG_ENDIAN), 2, ByteOrder.LITTLE_ENDIAN)
        .putInt(1_000_000).array();
    assertLimit("geometryElements", () -> GeoPackageReader.geometry(giantCount, 4326));
  }

  @Test void checksTimeAndMemoryDuringWkbMaterialization() {
    byte[] line = line(256);
    var tick = new AtomicLong();
    assertLimit("operationTime", () -> GeoPackageReader.geometry(line, 4326,
        new GeoPackageReader.Budget(tick::getAndIncrement, 50, 1024 * 1024)));
    assertLimit("memoryBytes", () -> GeoPackageReader.geometry(line, 4326,
        new GeoPackageReader.Budget(() -> 0, Duration.ofSeconds(15).toNanos(), line.length + 1024L)));
    assertThat(GeoPackageReader.geometry(line, 4326)).containsEntry("type", "LineString");
  }

  @Test void interruptsTheSqliteVmWithItsOwnBudget() throws Exception {
    byte[] gpkg = file(temp, db -> execute(db, "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL"
        + " SELECT i+1 FROM n WHERE i<4096) INSERT INTO gpkg_contents"
        + " SELECT 'ignored_'||i,'attributes',4326,NULL,NULL,NULL,NULL FROM n"));
    var arm = new AtomicBoolean();
    var now = new AtomicLong();
    var walker = StackWalker.getInstance();
    var budget = new GeoPackageReader.Budget(() -> {
      if (arm.get() && walker.walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("progress")))) {
        now.set(Duration.ofSeconds(5).toNanos());
      }
      return now.get();
    }, Duration.ofSeconds(15).toNanos(), 64 * 1024 * 1024);
    try (var reader = new GeoPackageReader(gpkg, temp, budget)) {
      arm.set(true);
      assertLimit("sqliteTime", () -> reader.layer("missing"));
      assertThat(now.get()).isEqualTo(Duration.ofSeconds(5).toNanos());
    }
    try (var reader = new GeoPackageReader(gpkg)) {
      assertThat(reader.catalog()).isEmpty();
    }
  }

  @Test void checksOversizedCatalogRowsBeforeSqliteCanSortThem() throws Exception {
    byte[] gpkg = file(temp, db -> execute(db,
        "INSERT INTO gpkg_contents VALUES (hex(zeroblob(32768)),'features',4326,13,45,14,46)",
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<63)"
            + " INSERT INTO gpkg_contents SELECT 'layer_'||i,'features',4326,13,45,14,46 FROM n"));
    var arm = new AtomicBoolean();
    var walker = StackWalker.getInstance();
    var budget = new GeoPackageReader.Budget(() ->
        arm.get() && walker.walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("progress")))
            ? Duration.ofSeconds(5).toNanos() : 0,
        Duration.ofSeconds(15).toNanos(), 64 * 1024 * 1024);
    try (var reader = new GeoPackageReader(gpkg, temp, budget)) {
      arm.set(true);
      assertLimit("metadataTextBytes", reader::catalog);
    }
  }

  @Test void limitsConcurrentReadsAndCleansPrivateTemporaryCopies() throws Exception {
    byte[] gpkg = mixed(temp, true);
    Path root = Files.createDirectory(temp.resolve("read copies #1"));
    var budget = new GeoPackageReader.Budget();
    try (var one = new GeoPackageReader(gpkg, root, budget);
         var two = new GeoPackageReader(gpkg, root, new GeoPackageReader.Budget())) {
      assertLimit("concurrentReads", () -> new GeoPackageReader(gpkg));
      assertLimit("concurrentReads", () -> GeoPackageReader.geometry(line(2), 4326));
      try (var directories = Files.list(root)) {
        var copies = directories.toList();
        assertThat(copies).hasSize(2);
        for (Path dir : copies) {
          Path copy = dir.resolve("source.gpkg");
          if (root.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            assertThat(Files.getPosixFilePermissions(dir)).isEqualTo(PosixFilePermissions.fromString("rwx------"));
            assertThat(Files.getPosixFilePermissions(copy)).isEqualTo(PosixFilePermissions.fromString("rw-------"));
          }
          try (var connection = GeoPackageReader.open(copy)) {
            assertThatThrownBy(() -> execute(connection, "CREATE TABLE forbidden(x)"))
                .isInstanceOf(SQLException.class).hasMessageContaining("READONLY");
          }
        }
      }
    }
    byte[] unreadable = file(temp, db -> execute(db, "DROP TABLE gpkg_contents"));
    assertThatThrownBy(() -> new GeoPackageReader(unreadable, root, new GeoPackageReader.Budget()))
        .hasMessage("GPKG_INVALID_OR_UNSUPPORTED");
    try (var remaining = Files.list(root)) {
      assertThat(remaining.toList()).isEmpty();
    }
    try (var recovered = new GeoPackageReader(gpkg, root, new GeoPackageReader.Budget())) {
      assertThat(recovered.layer("z_valid")).isPresent();
    }
  }

  private static void assertInvalid(byte[] bytes) {
    assertThatThrownBy(() -> GeoPackageReader.geometry(bytes, 4326)).hasMessage("GPKG_INVALID_OR_UNSUPPORTED");
  }

  private static void assertLimit(String limit, ThrowingCallable read) {
    assertThatThrownBy(read).isInstanceOfSatisfying(GeoPackageReader.ReadFailure.class, e -> {
      assertThat(e.code()).isEqualTo("GPKG_LIMIT_EXCEEDED");
      assertThat(e.exceededLimit()).isEqualTo(limit);
    });
  }
}
