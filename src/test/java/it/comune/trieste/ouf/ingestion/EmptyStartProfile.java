package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.interfaces.RSAPublicKey;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.TypeExcludeFilter;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.type.classreading.MetadataReader;
import org.springframework.core.type.classreading.MetadataReaderFactory;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.web.context.support.StandardServletEnvironment;

final class EmptyStartProfile implements AutoCloseable {
  final Map<String, Object> bindings = new HashMap<>();
  final String bearer = UUID.randomUUID().toString();
  final Path key, token, settings;
  final int port;
  final java.security.KeyPair signing = IngestionIamHttpBoundaryTest.key();

  EmptyStartProfile(Path directory, String gateway, String database, String role, String password) throws IOException {
    try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      port = socket.getLocalPort();
    }
    key = Files.write(directory.resolve("owner.key"), GatewayReadReceiptVerifierTest.KEY);
    token = Files.writeString(directory.resolve("activation.token"), bearer);
    settings = directory.resolve("private.properties");
    var properties = new Properties();
    properties.setProperty("spring.datasource.password", password);
    properties.setProperty("ouf.ingestion.activation.token-file", token.toString());
    properties.setProperty("ouf.ingestion.activation.gateway-url", gateway);
    properties.setProperty("ouf.ingestion.activation.tenant-id", "tenant-a");
    properties.setProperty("ouf.ingestion.gateway.reference-batch-bytes", "65536");
    properties.setProperty("ouf.ingestion.gateway.reference-batch-items", "17");
    properties.setProperty("ouf.ingestion.gateway.reference-fallback-seconds", "42");
    properties.setProperty("ouf.ingestion.gateway.lake-per-minute", "40");
    properties.setProperty("ouf.ingestion.gateway.handoff-per-minute", "120");
    properties.setProperty("ouf.ingestion.gateway.references-per-minute", "80");
    properties.setProperty("ouf.ingestion.gateway.other-retry-per-minute", "30");
    properties.setProperty("ouf.ingestion.gateway.server-wait-max-seconds", "180");
    try (var out = Files.newOutputStream(settings)) {
      properties.store(out, null);
    }
    for (Path file : new Path[]{settings, key, token}) assertTrue(file.toFile().setReadOnly());
    bindings.put("SPRING_PROFILES_ACTIVE", "install");
    bindings.put("SPRING_CONFIG_ADDITIONAL_LOCATION", settings.toUri().toString());
    bindings.put("SERVER_ADDRESS", InetAddress.getLoopbackAddress().getHostAddress());
    bindings.put("SERVER_PORT", Integer.toString(port));
    bindings.put("OUF_ING_DB_URL", database);
    bindings.put("OUF_ING_DB_USER", role);
    bindings.put("OUF_ING_IAM_ISSUER", "https://iam.example.invalid/realm");
    bindings.put("OUF_ING_IAM_AUDIENCE", "ingestion-test");
    bindings.put("OUF_ING_GATEWAY_READ_ISSUER", GatewayReadReceiptVerifierTest.ISSUER);
    bindings.put("OUF_ING_GATEWAY_READ_AUDIENCE", "gateway");
    bindings.put("OUF_ING_GATEWAY_READ_WORKLOAD", "workload");
    bindings.put("OUF_ING_GATEWAY_READ_KEY_FILE", key.toString());
  }

  StandardServletEnvironment environment() {
    var env = new StandardServletEnvironment();
    String name = StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME;
    // Do not inherit the regression suite's datasource or other host bindings.
    env.getPropertySources().replace(name, new SystemEnvironmentPropertySource(name, bindings));
    return env;
  }

  ConfigurableApplicationContext start() {
    var app = new SpringApplication(IngestionRuntimeApplication.class);
    app.setEnvironment(environment());
    app.setRegisterShutdownHook(false);
    app.addInitializers(context -> {
      var beans = context.getBeanFactory();
      // OIDC discovery is outside this offline test. Keep signature and production claim validation.
      var decoder = NimbusJwtDecoder.withPublicKey((RSAPublicKey) signing.getPublic()).build();
      decoder.setJwtValidator(IngestionIamSecurityConfiguration.validators(
          context.getEnvironment().getRequiredProperty("ouf.ingestion.iam.issuer"),
          context.getEnvironment().getRequiredProperty("ouf.ingestion.iam.audience")));
      context.addBeanFactoryPostProcessor(factory -> factory.registerSingleton("ingestionJwtDecoder", decoder));
      // A programmatic boot has the other tests' nested MVC fixtures on the classpath.
      beans.registerSingleton("excludeTestFixtures", new TypeExcludeFilter() {
        @Override public boolean equals(Object other) { return other != null && getClass() == other.getClass(); }
        @Override public int hashCode() { return getClass().hashCode(); }
        @Override public boolean match(MetadataReader reader, MetadataReaderFactory factory) {
          return reader.getClassMetadata().getClassName().contains("Test$");
        }
      });
    });
    return app.run();
  }

  @Override public void close() {
    for (Path file : new Path[]{settings, key, token}) {
      if (Files.exists(file)) assertTrue(file.toFile().setWritable(true, true));
    }
  }
}
