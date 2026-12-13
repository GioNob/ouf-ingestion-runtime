package it.comune.trieste.ouf.ingestion;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.springframework.beans.factory.BeanInitializationException;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.boot.context.properties.source.ConfigurationPropertyName;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.context.properties.source.ConfigurationPropertyState;
import org.springframework.boot.origin.OriginLookup;
import org.springframework.boot.origin.TextResourceOrigin;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.ConfigurableEnvironment;

/** Validate the effective projection before creating clients, pools or scheduled workers. */
@Configuration(proxyBeanMethods = false)
@Profile("install")
class IngestionInstallConfiguration {
  private static final String PREFIX = "ouf.ingestion.";
  private static final String TOKEN = PREFIX + "activation.token-file";
  private static final String PASSWORD = "spring.datasource.password";

  @Bean
  static BeanFactoryPostProcessor installationBindings(ConfigurableEnvironment environment) {
    return beans -> validate(environment);
  }

  static void validate(ConfigurableEnvironment env) {
    String field = "spring.flyway.enabled";
    try {
      check("false".equals(env.getProperty(field)));
      field = "spring.sql.init.mode";
      check("never".equals(env.getProperty(field)));
      field = PREFIX + "startup.schema-mode";
      check("VALIDATE_ONLY".equals(env.getProperty(field)));
      for (String flag : List.of("activation.enabled", "execution.enabled", "vertical.enabled",
          "vertical.schema-change-enabled", "provenance.row.enabled")) {
        field = PREFIX + flag;
        check("false".equals(env.getProperty(field)));
      }
      for (String boundary : List.of("iam", "gateway-read")) {
        String prefix = PREFIX + boundary + ".";
        String binding = boundary.equals("iam") ? "OUF_ING_IAM_" : "OUF_ING_GATEWAY_READ_";
        field = prefix + "enabled";
        check("true".equals(env.getProperty(field)));
        field = prefix + "issuer";
        URI issuer = URI.create(projected(env, field, binding + "ISSUER"));
        check("https".equals(issuer.getScheme()) && issuer.getHost() != null
            && issuer.getUserInfo() == null && issuer.getQuery() == null && issuer.getFragment() == null);
        field = prefix + "audience";
        projected(env, field, binding + "AUDIENCE");
      }
      field = PREFIX + "gateway-read.workload";
      projected(env, field, "OUF_ING_GATEWAY_READ_WORKLOAD");
      field = "server.port";
      check(positive(env, field) <= 65535);
      field = "spring.datasource.url";
      String url = projected(env, field, "OUF_ING_DB_URL");
      check(url.startsWith("jdbc:postgresql://"));
      URI database = URI.create(url.substring("jdbc:".length()));
      check(database.getHost() != null && database.getUserInfo() == null && database.getFragment() == null
          && database.getPort() > 0 && database.getPort() <= 65535 && database.getPath().length() > 1
          // Match the entire wire query. No extra, duplicate or encoded driver options.
          && (database.getRawQuery() == null || "sslmode=verify-full".equals(database.getRawQuery())));
      field = "spring.datasource.username";
      projected(env, field, "OUF_ING_DB_USER");
      for (String override : List.of("OUF_ING_DB_PASSWORD", "spring.datasource.hikari.password",
          "spring.datasource.hikari.username", "spring.datasource.hikari.jdbc-url",
          "spring.datasource.hikari.data-source-properties.password",
          "spring.datasource.hikari.data-source-properties.user", "spring.datasource.jndi-name")) {
        field = override;
        check(!env.containsProperty(override));
      }
      // The URL is the only approved channel for driver options. Do not resolve or log map entries.
      field = "spring.datasource.hikari.data-source-properties";
      var driverOptions = ConfigurationPropertyName.of(field);
      for (var source : ConfigurationPropertySources.get(env)) {
        check(source.getConfigurationProperty(driverOptions) == null
            && source.containsDescendantOf(driverOptions) != ConfigurationPropertyState.PRESENT);
      }

      field = "spring.config.additional-location";
      URI location = URI.create(projected(env, field, "SPRING_CONFIG_ADDITIONAL_LOCATION"));
      check("file".equals(location.getScheme()) && location.getAuthority() == null);
      Path settings = readOnly(Path.of(location));
      field = PASSWORD;
      fromFile(env, PASSWORD, settings);
      field = TOKEN;
      fromFile(env, TOKEN, settings);
      field = "ouf.authorization.bundle-file";
      readOnly(Path.of(fromFile(env, field, settings)));
      field = "ouf.authorization.bundle-id";
      fromFile(env, field, settings);
      field = "ouf.authorization.bundle-version";
      check(Long.parseLong(fromFile(env, field, settings)) > 0);
      field = "ouf.authorization.bundle-sha256";
      check(fromFile(env, field, settings).matches("[a-f0-9]{64}"));
      field = PREFIX + "gateway-read.key-file";
      Path key = readOnly(Path.of(projected(env, field, "OUF_ING_GATEWAY_READ_KEY_FILE")));
      check(!Files.isSameFile(settings, key));
      field = TOKEN;
      Path token = Path.of(required(env, TOKEN));
      check(token.isAbsolute());
      // Token availability is checked by the outbound client. Owner reads use only the receipt key.
      if (Files.exists(token)) {
        readOnly(token);
        check(!Files.isSameFile(token, key) && !Files.isSameFile(token, settings));
      }

      for (String limit : List.of("reference-batch-bytes", "reference-batch-items",
          "reference-fallback-seconds", "lake-per-minute", "handoff-per-minute", "references-per-minute",
          "other-retry-per-minute", "server-wait-max-seconds")) {
        field = PREFIX + "gateway." + limit;
        int value = positive(env, field);
        if ("reference-batch-items".equals(limit)) check(value <= 1000);
      }
      if (env.containsProperty(PREFIX + "gateway.base-url")) {
        field = PREFIX + "gateway.base-url";
        URI gateway = URI.create(required(env, field));
        check(("http".equals(gateway.getScheme()) || "https".equals(gateway.getScheme()))
            && gateway.getHost() != null && gateway.getUserInfo() == null
            && gateway.getRawQuery() == null && gateway.getFragment() == null
            && gateway.getPort() != 0 && gateway.getPort() <= 65535);
        for (String limit : List.of("connect-timeout-ms", "request-timeout-ms", "max-response-bytes")) {
          field = PREFIX + "gateway." + limit;
          positive(env, field);
        }
      }
    } catch (IOException | RuntimeException invalid) {
      // Parsing, path and placeholder errors can include the original private value.
      throw new BeanInitializationException("ING_INSTALL_BINDINGS_INVALID field=" + field);
    }
  }

  private static String fromFile(ConfigurableEnvironment env, String name, Path file) throws IOException {
    var key = ConfigurationPropertyName.of(name);
    for (var source : ConfigurationPropertySources.get(env)) {
      var property = source.getConfigurationProperty(key);
      if (property == null) continue;
      // Respect relaxed binding precedence, but require the literal key's own ConfigData origin
      // on that same source. Never search lower sources for a matching value or origin.
      if (!(property.getValue() instanceof String value)) throw new IllegalArgumentException();
      check(OriginLookup.getOrigin(source.getUnderlyingSource(), name) instanceof TextResourceOrigin origin
          && Files.isSameFile(file, origin.getResource().getFile().toPath())
          && !value.isBlank() && !value.contains("${") && value.equals(env.getProperty(name)));
      return value;
    }
    throw new IllegalArgumentException();
  }

  private static Path readOnly(Path path) {
    check(path.isAbsolute() && Files.isRegularFile(path) && Files.isReadable(path) && !Files.isWritable(path));
    return path;
  }

  private static int positive(ConfigurableEnvironment env, String name) {
    int value = Integer.parseInt(required(env, name));
    check(value > 0);
    return value;
  }

  private static String required(ConfigurableEnvironment env, String name) {
    String value = env.getRequiredProperty(name);
    check(!value.isBlank() && !value.contains("${"));
    return value;
  }

  private static String projected(ConfigurableEnvironment env, String field, String binding) {
    String value = required(env, field);
    check(value.equals(required(env, binding)));
    return value;
  }

  private static void check(boolean valid) {
    if (!valid) throw new IllegalArgumentException();
  }
}
