package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * How Ingestion reads an approved file from Onboarding. Three times, because a slow download is not a silent one: it goes
 * on as long as bytes arrive, up to the total. The size is the highest that Onboarding can be configured to accept, so that
 * a file which has come in there is never too large here. A lower value refuses it in the CHECK, before the approval.
 */
@Component
record FileReadSettings(
    @Value("${ouf.ingestion.file-read.connect-timeout:PT3S}") Duration connect,
    @Value("${ouf.ingestion.file-read.idle-timeout:PT40S}") Duration idle,
    @Value("${ouf.ingestion.file-read.call-timeout:PT40S}") Duration call,
    @Value("${ouf.ingestion.file-read.max-bytes:"+FileReadSettings.CEILING+"}") int maxBytes) {
  static final int CEILING=104_857_600;
  static final String TOO_LARGE="ING_FILE_TOO_LARGE";
  // After the lease of a job (90 seconds) another worker would begin the same download.
  private static final Duration LONGEST=Duration.ofSeconds(80);
  static final FileReadSettings DEFAULT=new FileReadSettings(Duration.ofSeconds(3),ExchangeDeadline.CSV,
      ExchangeDeadline.CSV,CEILING);

  FileReadSettings{
    for(var limit:List.of(connect,idle,call))
      if(limit.toMillis()<1 || limit.compareTo(LONGEST)>0)throw new IllegalArgumentException("ING_FILE_READ_LIMIT_INVALID");
    if(maxBytes<1 || maxBytes>CEILING)throw new IllegalArgumentException("ING_FILE_READ_LIMIT_INVALID");
    // Validate legacy settings for compatibility, but use one CSV budget even before the first byte.
    idle=call=ExchangeDeadline.CSV;
  }

  /** A limit of the installation: approved work waits for a larger one, a new file is refused with this code. */
  static void check(long bytes,int most){
    if(bytes>most)throw new RuntimePorts.GatewayFailure(TOO_LARGE,AdapterSpi.ErrorClass.CONFIGURATION);
  }
  static boolean tooLarge(Throwable failure){
    return failure instanceof RuntimePorts.GatewayFailure f && TOO_LARGE.equals(f.safeCode());
  }
}
