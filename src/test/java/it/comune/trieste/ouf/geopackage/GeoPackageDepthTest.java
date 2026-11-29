package it.comune.trieste.ouf.geopackage;

import static it.comune.trieste.ouf.geopackage.GeoPackageFixtures.*;
import static org.assertj.core.api.Assertions.*;

import java.nio.ByteOrder;
import org.junit.jupiter.api.Test;

class GeoPackageDepthTest {
  @Test void countsTheWkbRootAsTheFirstLevel() {
    verifyDepthLimit("GPKG_LIMIT_EXCEEDED");
  }

  // CI also runs this probe with the pinned Onboarding F3 reader on the classpath.
  public static void main(String[] args) {
    verifyDepthLimit(args[0]);
  }

  private static void verifyDepthLimit(String limitCode) {
    assertThat(GeoPackageReader.geometry(nestedGeometry(16), 4326)).containsEntry("type", "GeometryCollection");
    assertThatThrownBy(() -> GeoPackageReader.geometry(nestedGeometry(17), 4326))
        .isInstanceOf(IllegalArgumentException.class).hasMessage(limitCode);
  }

  private static byte[] nestedGeometry(int depth) {
    var order = ByteOrder.LITTLE_ENDIAN;
    var bytes = header(29 + (depth - 1) * 9, 4326, 0, order);
    for (int level = 1; level < depth; level++) wkb(bytes, 7, order).putInt(1);
    return wkb(bytes, 1, order).putDouble(1).putDouble(2).array();
  }
}
