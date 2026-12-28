package it.comune.trieste.ouf.ingestion;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.function.Consumer;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;

final class GatewayHttp {
  private GatewayHttp(){}

  static HttpClient client(Duration timeout,SslBundle bundle){
    var builder=HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER);
    if(timeout!=null)builder.connectTimeout(timeout);
    if(bundle!=null)builder.sslContext(bundle.createSslContext());
    return builder.build();
  }

  // Replace only the reference used by new calls. Pending exchanges keep their client.
  static void watch(SslBundles bundles,Consumer<SslBundle> install){
    if(!bundles.getBundleNames().contains("ingresso"))return;
    Runnable refresh=()->{
      synchronized(install){install.accept(bundles.getBundle("ingresso"));}
    };
    bundles.addBundleUpdateHandler("ingresso",updated->refresh.run());
    refresh.run();
  }
}
