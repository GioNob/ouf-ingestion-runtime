package it.comune.trieste.ouf.ingestion;

import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.springframework.boot.jetty.servlet.JettyServletWebServerFactory;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.stereotype.Component;

/** Jetty copies the bundle stores when Boot constructs the connector. */
@Component
final class JettyTlsReload implements WebServerFactoryCustomizer<JettyServletWebServerFactory> {
  private final SslBundles bundles;
  JettyTlsReload(SslBundles bundles){this.bundles=bundles;}

  @Override public void customize(JettyServletWebServerFactory factory){
    factory.addServerCustomizers(server->{
      var ssl=factory.getSsl();
      if(ssl==null || ssl.getBundle()==null)return;
      for(var connector:server.getConnectors()){
        var connection=connector.getConnectionFactory(SslConnectionFactory.class);
        if(connection!=null)GatewayHttp.watch(bundles,ssl.getBundle(),
            bundle->install(connection.getSslContextFactory(),bundle));
      }
    });
  }

  private static void install(SslContextFactory.Server tls,SslBundle bundle){
    var stores=bundle.getStores();
    var key=bundle.getKey();
    java.util.function.Consumer<SslContextFactory> update=factory->{
      factory.setKeyStore(stores.getKeyStore());
      factory.setTrustStore(stores.getTrustStore());
      if(stores.getKeyStorePassword()!=null)factory.setKeyStorePassword(stores.getKeyStorePassword());
      if(key.getPassword()!=null)factory.setKeyManagerPassword(key.getPassword());
      factory.setCertAlias(key.getAlias());
    };
    if(!tls.isStarted()){update.accept(tls);return;}
    try{
      tls.reload(update);
    }catch(Exception failure){
      throw new IllegalStateException("ING_TLS_RELOAD_FAILED",failure);
    }
  }
}
