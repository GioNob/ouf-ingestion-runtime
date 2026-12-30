package it.comune.trieste.ouf.ingestion;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.ContentCachingResponseWrapper;

/** Start before authentication and body decoding. Keep the bounded JSON projection private
 * until serialization completes. A stalled dependency cannot hold back the wait response. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE+10)
public final class OwnerReadFilter extends OncePerRequestFilter {
  private static final String INTERNAL="/api/internal/v1/ingestion/";
  private static final String HUMAN="/api/trusted-human/v1/ingestion/";
  static final Duration ACQUISITION=Duration.ofSeconds(19);

  static Duration budget(String path,String method){
    if(path.equals(GatewayReadReceiptVerifier.ACQUISITION_PATH))return ACQUISITION;
    if(path.equals(GatewayReadReceiptVerifier.PREFIX+"quarantines"))return Duration.ofSeconds(9);
    if(path.startsWith(GatewayReadReceiptVerifier.PREFIX))
      return path.endsWith("/delta")?Duration.ofMillis(2750):Duration.ofSeconds(2);
    if(path.equals(INTERNAL+"mapping-compatibility") || path.equals(INTERNAL+"lot-distinct/resolve")
        || path.equals(INTERNAL+"lot-preflights") || path.startsWith(INTERNAL+"codelist/")
        || path.startsWith(INTERNAL+"row-model/") && path.endsWith("/lookup")
        || path.equals(HUMAN+"onboarding-readiness"))return Duration.ofSeconds(29);
    if("GET".equals(method)){
      if(path.startsWith(HUMAN+"runs/"))return Duration.ofSeconds(9);
      if(path.startsWith(HUMAN+"quarantine"))return Duration.ofSeconds(54);
    }
    return null;
  }

  @Override protected void doFilterInternal(HttpServletRequest request,HttpServletResponse response,FilterChain chain)
      throws ServletException,IOException{
    String path=request.getRequestURI().substring(request.getContextPath().length());
    var budget=budget(path,request.getMethod());
    if(budget==null){
      chain.doFilter(request,response);
      return;
    }
    var deadline=ExchangeDeadline.after(budget);
    var reply=new Reply(response,deadline,path.equals(GatewayReadReceiptVerifier.ACQUISITION_PATH));
    var timer=Thread.ofVirtual().name("ingestion-read-deadline").start(reply::watch);
    try(var scope=ExchangeDeadline.enter(deadline)){
      chain.doFilter(request,reply.buffer);
      reply.finish();
    }finally{
      reply.stop();
      timer.interrupt();
    }
  }

  // The timer never touches the request or the private buffer. Serialize access to the
  // container response, including header changes, and disarm it before returning to Jetty.
  private static final class Reply extends HttpServletResponseWrapper {
    final HttpServletResponse response;
    final ExchangeDeadline deadline;
    final ContentCachingResponseWrapper buffer;
    final boolean acquisition;
    boolean done;
    Reply(HttpServletResponse response,ExchangeDeadline deadline,boolean acquisition){
      super(response);
      this.response=response;
      this.deadline=deadline;
      this.acquisition=acquisition;
      // Jetty's upgrade filter unwraps ServletResponseWrapper to locate its native response.
      buffer=new ContentCachingResponseWrapper(this);
    }
    @Override public synchronized void setStatus(int status){if(!done)super.setStatus(status);}
    @Override public synchronized void setHeader(String name,String value){if(!done)super.setHeader(name,value);}
    @Override public synchronized void addHeader(String name,String value){if(!done)super.addHeader(name,value);}
    @Override public synchronized void setIntHeader(String name,int value){if(!done)super.setIntHeader(name,value);}
    @Override public synchronized void addIntHeader(String name,int value){if(!done)super.addIntHeader(name,value);}
    @Override public synchronized void setDateHeader(String name,long value){if(!done)super.setDateHeader(name,value);}
    @Override public synchronized void addDateHeader(String name,long value){if(!done)super.addDateHeader(name,value);}
    @Override public synchronized void addCookie(Cookie cookie){if(!done)super.addCookie(cookie);}
    @Override public synchronized void setContentType(String type){if(!done)super.setContentType(type);}
    @Override public synchronized void setContentLength(int length){if(!done)super.setContentLength(length);}
    @Override public synchronized void setContentLengthLong(long length){if(!done)super.setContentLengthLong(length);}
    @Override public synchronized void setCharacterEncoding(String charset){if(!done)super.setCharacterEncoding(charset);}
    @Override public synchronized void setCharacterEncoding(java.nio.charset.Charset charset){if(!done)super.setCharacterEncoding(charset);}
    @Override public synchronized void setLocale(java.util.Locale locale){if(!done)super.setLocale(locale);}
    @Override public synchronized void setBufferSize(int size){if(!done)super.setBufferSize(size);}
    @Override public synchronized void resetBuffer(){if(!done)super.resetBuffer();}
    @Override public synchronized void reset(){if(!done)super.reset();}
    @Override public synchronized void flushBuffer()throws IOException{if(!done)super.flushBuffer();}
    @Override public synchronized void sendError(int status)throws IOException{if(!done)super.sendError(status);}
    @Override public synchronized void sendError(int status,String message)throws IOException{if(!done)super.sendError(status,message);}
    @Override public synchronized void sendRedirect(String url)throws IOException{if(!done)super.sendRedirect(url);}
    @Override public synchronized void sendRedirect(String url,int status)throws IOException{if(!done)super.sendRedirect(url,status);}
    @Override public synchronized void sendRedirect(String url,boolean clear)throws IOException{if(!done)super.sendRedirect(url,clear);}
    @Override public synchronized void sendRedirect(String url,int status,boolean clear)throws IOException{
      if(!done)super.sendRedirect(url,status,clear);
    }
    @Override public synchronized void setTrailerFields(java.util.function.Supplier<java.util.Map<String,String>> fields){
      if(!done)super.setTrailerFields(fields);
    }
    synchronized void stop(){done=true;}
    void watch(){
      try{
        TimeUnit.NANOSECONDS.sleep(deadline.left());
        waiting();
      }catch(InterruptedException stopped){Thread.currentThread().interrupt();}
      catch(IOException disconnected){/* The caller can repeat the read. */}
    }
    synchronized void finish()throws IOException{
      if(done)return;
      if(deadline.left()<=0)waiting();
      else{
        buffer.copyBodyToResponse();
        done=true;
      }
    }
    synchronized void waiting()throws IOException{
      if(done || response.isCommitted())return;
      done=true;
      response.reset();
      response.setStatus(503);
      response.setHeader("Retry-After","5");
      response.setHeader("Cache-Control","no-store");
      byte[] body=(acquisition?"{\"code\":\"ING_ACQUISITION_UNAVAILABLE\",\"state\":\"WAITING\"}":"")
          .getBytes(StandardCharsets.UTF_8);
      response.setContentLength(body.length);
      if(body.length>0){
        response.setContentType("application/json");
        response.getOutputStream().write(body);
      }
      response.flushBuffer();
    }
  }
}
