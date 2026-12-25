package it.comune.trieste.ouf.ingestion;

import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Deletes the copies expired or without an authorization. It also runs with the copies turned off, for those left. */
@Component
@ConditionalOnProperty(name="ouf.ingestion.vertical.enabled",havingValue="true")
final class VerticalCopyCleaner {
  private static final Logger LOG=LoggerFactory.getLogger(VerticalCopyCleaner.class);
  private final VerticalCursorRepository cursors;
  VerticalCopyCleaner(VerticalCursorRepository cursors){this.cursors=cursors;}
  @Scheduled(fixedDelayString="${ouf.ingestion.vertical.copy.clean-ms:60000}")
  void clean(){
    try{
      for(var scope:cursors.withdrawnCopies())cursors.withdrawCopies(scope);
      cursors.expireCopies();
    }catch(org.springframework.dao.DataAccessException unavailable){
      LOG.warn("ING_VERTICAL_COPY_CLEAN_DEFERRED"); // The next round reads the same facts.
    }
  }
}
