package it.comune.trieste.ouf.ingestion;

import java.util.Arrays;
import java.util.List;

/** The native checksum is known to the scheduler before it allocates a MANAGED run. */
final class MappingReservation {
  private MappingReservation(){}
  static boolean reserved(String configured,String checksum){
    return checksum!=null && checksums(configured).contains(checksum);
  }

  static List<String> checksums(String configured){
    return Arrays.stream(configured.split(",")).map(String::strip).filter(s->!s.isEmpty()).toList();
  }
}
