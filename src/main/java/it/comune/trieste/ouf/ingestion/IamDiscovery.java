package it.comune.trieste.ouf.ingestion;

import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.web.client.RestClientResponseException;

/** Only the scheduled probe performs discovery. Neither requests nor health polls drive retries. */
final class IamDiscovery implements JwtDecoder {
  private final Clock clock;
  private final Executor worker;
  private final Supplier<JwtDecoder> discover;
  private final AtomicBoolean probing=new AtomicBoolean();
  private volatile JwtDecoder delegate;
  private volatile Instant next=Instant.MIN;
  private int step;
  private DiscoveryRetry retries;
  private String operation;

  @org.springframework.beans.factory.annotation.Autowired
  void recovery(DiscoveryRetry retries,@org.springframework.beans.factory.annotation.Value("${ouf.ingestion.iam.issuer}") String issuer){
    this.retries=retries;
    operation="iam:"+java.util.UUID.nameUUIDFromBytes(issuer.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  IamDiscovery(Clock clock,Executor worker,Supplier<JwtDecoder> discover){
    this.clock=clock;
    this.worker=worker;
    this.discover=discover;
  }

  boolean ready(){return delegate!=null;}

  @Scheduled(fixedDelay=1000)
  void probe(){
    if(ready() || clock.instant().isBefore(next) || !probing.compareAndSet(false,true))return;
    try{
      worker.execute(this::attempt);
    }catch(RuntimeException unavailable){
      try{defer(null,unavailable);}finally{probing.set(false);}
    }
  }

  private void attempt(){
    DiscoveryRetry.Claim claim=null;
    try{
      if(retries!=null){
        claim=retries.claim(operation).orElse(null);
        if(claim==null)return;
      }
      var decoder=java.util.Objects.requireNonNull(discover.get());
      if(claim==null || retries.success(claim,""))delegate=decoder;
    }catch(RuntimeException unavailable){
      defer(claim,unavailable);
    }finally{
      probing.set(false);
    }
  }

  private void defer(DiscoveryRetry.Claim claim,RuntimeException unavailable){
    var now=clock.instant();
    java.time.Duration after=null;
    Throwable error=unavailable;
    for(int depth=0;error!=null && depth<16;depth++,error=error.getCause()){
      if(error instanceof RestClientResponseException response && response.getResponseHeaders()!=null){
        after=RetryPolicy.retryAfter(response.getResponseHeaders().get("Retry-After"),now);
        break;
      }
    }
    if(claim!=null)try{
      retries.failed(claim,after);
      return;
    }catch(RuntimeException databaseUnavailable){
      // The durable claim still fences this attempt until its lease expires.
    }
    step=Math.min(step+1,RetryPolicy.LONGEST);
    next=now.plusSeconds(RetryPolicy.delay(step,0,after));
  }

  @Override public Jwt decode(String token){
    var current=delegate;
    if(current==null)throw new BadJwtException("INGESTION_IAM_UNAVAILABLE");
    return current.decode(token);
  }
}
