package it.comune.trieste.ouf.ingestion;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Bulk delivery of a file (ouf.lot-bulk.v1). Off by default. The ceilings are those of the contract. */
@Component
record LotBulkSettings(
    @Value("${ouf.ingestion.lot-bulk.enabled:false}") boolean enabled,
    @Value("${ouf.ingestion.lot-bulk.max-rows:100000}") int maxRows,
    @Value("${ouf.ingestion.lot-bulk.max-original-bytes:10485760}") int maxOriginalBytes,
    @Value("${ouf.ingestion.lot-bulk.group-elements:1000}") int groupElements,
    @Value("${ouf.ingestion.lot-bulk.group-bytes:2097152}") int groupBytes,
    @Value("${ouf.ingestion.lot-bulk.in-flight:4}") int inFlight,
    @Value("${ouf.ingestion.lot-bulk.workers:0}") int workers,
    @Value("${ouf.ingestion.lot-bulk.max-open:2}") int maxOpen,
    @Value("${ouf.ingestion.lot-bulk.max-outcome-bytes:2097152}") int maxOutcomeBytes,
    @Value("${ouf.ingestion.lot-bulk.max-check-bytes:16777216}") int maxCheckBytes,
    @Value("${ouf.ingestion.lot-bulk.request-seconds:40}") int requestSeconds) {
  static final int MAX_ROWS=1_000_000;
  /** Rows of a file delivered one element at a time. */
  static final int SINGLE_ROWS=10_000;
  static final int SINGLE_BYTES=2_097_152;
  static final LotBulkSettings OFF=new LotBulkSettings(false,100_000,10_485_760,1000,2_097_152,4,0,2,2_097_152,16_777_216,40);

  LotBulkSettings{
    // Longer than the lease of a job minus one slice of work, a late answer would find another worker on the lot.
    if(maxRows<1 || maxRows>MAX_ROWS || maxOriginalBytes<1 || maxOriginalBytes>LotBulkContract.Route.ORIGINAL.maxBytes
        || groupElements<1 || groupElements>LotBulkGroup.MAX_ELEMENTS
        || groupBytes<1 || groupBytes>LotBulkContract.Route.GROUP.maxBytes || inFlight<1 || inFlight>8
        || workers<0 || workers>64 || maxOpen<1 || maxOpen>16 || maxOutcomeBytes<SINGLE_BYTES || maxOutcomeBytes>268_435_456
        || maxCheckBytes<SINGLE_BYTES || maxCheckBytes>268_435_456 || requestSeconds<1 || requestSeconds>60)
      throw new IllegalArgumentException("ING_LOT_BULK_LIMIT_INVALID");
    // Legacy values remain readable. All installations use the same inter-module contract.
    requestSeconds=(int)ExchangeDeadline.CSV.toSeconds();
    if(workers==0)workers=Math.clamp(Runtime.getRuntime().availableProcessors()-1,1,8);
  }
  int rows(){return enabled?Math.max(maxRows,SINGLE_ROWS):SINGLE_ROWS;}
  int checkBytes(){return enabled?maxCheckBytes:SINGLE_BYTES;}
}
