package it.comune.trieste.ouf.ingestion;

import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.function.Consumer;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;

final class GatewayHttp {
  private GatewayHttp(){}

  static HttpHeaders headers(HttpHeaders headers){
    return headers==null?GatewayPacing.NO_HEADERS:headers;
  }

  // Missing metadata and payload carry no evidence. Keep the status and let each
  // contract validate an empty reply exactly as it would a zero-length HTTP body.
  record Reply(int statusCode,HttpHeaders headers,byte[] body){
    Reply(HttpResponse<byte[]> response){
      this(response.statusCode(),GatewayHttp.headers(response.headers()),
          java.util.Objects.requireNonNullElse(response.body(),EMPTY));
    }
    private static final byte[] EMPTY=new byte[0];
  }

  static HttpClient client(Duration timeout,SslBundle bundle){
    var builder=HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER);
    if(timeout!=null)builder.connectTimeout(timeout);
    if(bundle!=null)builder.sslContext(bundle.createSslContext());
    return builder.build();
  }

  // Replace only the reference used by new calls. Pending exchanges keep their client.
  static void watch(SslBundles bundles,Consumer<SslBundle> install){
    watch(bundles,"ingresso",install);
  }

  static void watch(SslBundles bundles,String name,Consumer<SslBundle> install){
    if(!bundles.getBundleNames().contains(name))return;
    Runnable refresh=()->{
      synchronized(install){install.accept(bundles.getBundle(name));}
    };
    bundles.addBundleUpdateHandler(name,updated->refresh.run());
    refresh.run();
  }
}
