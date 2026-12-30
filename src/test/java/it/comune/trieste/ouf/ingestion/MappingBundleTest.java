package it.comune.trieste.ouf.ingestion;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class MappingBundleTest {
  @Test void csvTransportKey(){CsvVectors.technical();}
  @Test void csvGroupsAndKeys(){CsvVectors.groups();}
  @Test void csvGrantContract(){CsvGrantVectors.run();}
  @Test void csvVetoAcrossRestarts(@TempDir Path directory)throws Exception{CsvGrantVectors.vetoes(directory);}
  @Test void boundaries()throws Exception{
    MappingBoundary.main(new String[0]);
  }
  @Test void parity()throws Exception{
    LotParity.main(new String[0]);
  }
  @Test void contractVectors()throws Exception{
    LotVectors.main(new String[0]);
  }
  @Test void peersAndRecovery(@TempDir Path directory)throws Exception{
    LotRecovery.run(directory);
  }
  @Test void exchange(@TempDir Path directory)throws Exception{
    MappingExchange.raw();
    MappingExchange.controls(java.nio.file.Files.createDirectory(directory.resolve("inbox")));
    MappingExchange.authority(directory);
  }
  @Test void activation(@TempDir Path directory)throws Exception{
    MappingActivation.run(directory);
  }
  @Test void reservationAlsoAppliesWithWorkerDisabled(){
    String checksum=LotVectors.fixture("esempi/bundle-attesa").at("/scope/bundleRef").asText().split(":",3)[2];
    LotVectors.check(MappingReservation.reserved(checksum,checksum));
    LotVectors.check(!MappingReservation.reserved("",checksum));
    LotVectors.check(!MappingReservation.reserved(checksum,"other"));
  }
}
