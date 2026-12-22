package it.comune.trieste.ouf.ingestion;

import java.util.Arrays;

/** The native checksum is known to the scheduler before it allocates a MANAGED run. */
final class MappingReservation {
  private MappingReservation(){}
  static boolean reserved(String configured,String checksum){
    if(configured.isBlank() || checksum==null)return false;
    return Arrays.stream(configured.split(",")).map(String::strip).anyMatch(checksum::equals);
  }
}
