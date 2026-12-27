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
      probing.set(false);
      throw unavailable;
    }
  }

  private void attempt(){
    try{
      delegate=discover.get();
    }catch(RuntimeException unavailable){
      var now=clock.instant();
      java.time.Duration after=null;
      for(Throwable error=unavailable;error!=null;error=error.getCause()){
        if(error instanceof RestClientResponseException response && response.getResponseHeaders()!=null){
          after=RetryPolicy.retryAfter(response.getResponseHeaders().get("Retry-After"),now);
          break;
        }
      }
      // One local probe per process: at most a minute, or five when IAM asks for it, so a return is noticed soon.
      step=Math.min(step+1,3);
      if(after!=null && after.compareTo(java.time.Duration.ofMinutes(5))>0)after=java.time.Duration.ofMinutes(5);
      next=now.plusSeconds(RetryPolicy.delay(step,0,after));
    }finally{
      probing.set(false);
    }
  }

  @Override public Jwt decode(String token){
    var current=delegate;
    if(current==null)throw new BadJwtException("INGESTION_IAM_UNAVAILABLE");
    return current.decode(token);
  }
}
