package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.GatewayReadReceiptVerifierTest.JSON;
import static it.comune.trieste.ouf.ingestion.GatewayReadReceiptVerifierTest.PATH;
import static it.comune.trieste.ouf.ingestion.GatewayReadReceiptVerifierTest.hash;
import static it.comune.trieste.ouf.ingestion.GatewayReadReceiptVerifierTest.receipt;
import static it.comune.trieste.ouf.ingestion.GatewayReadReceiptVerifierTest.sign;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.sun.net.httpserver.HttpServer;
import it.comune.trieste.ouf.authorization.LocalAuthorization;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.BeanInitializationException;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.SimpleCommandLinePropertySource;
import org.springframework.jdbc.core.JdbcTemplate;

@ExtendWith(OutputCaptureExtension.class)
class IngestionEmptyStartTest {
  @TempDir Path directory;
  private static final String HISTORY = """
      select installed_rank, version, script, checksum, success
      from ouf_ingestion.flyway_schema_history order by installed_rank
      """;
  private final String password = UUID.randomUUID().toString();
  private final List<String> requests = new CopyOnWriteArrayList<>();
  private final AtomicInteger response = new AtomicInteger(503);
  private final UUID handoff = UUID.randomUUID();

  @Test void configDataMustLoadThePrivatePasswordAndRejectAnIdenticalOverride(CapturedOutput output)
      throws Exception {
    String field = "spring.datasource.password";
    try (var profile = offlineProfile();
         var context = new GenericApplicationContext()) {
      initialize(context, profile);
      var env = context.getEnvironment();
      // Check ConfigData separately from validation, without rendering either value on failure.
      assertThat(env.getActiveProfiles()).contains("install");
      assertThat(env.containsProperty(field)).as("private property loaded").isTrue();
      assertThat(password.equals(env.getProperty(field))).as("effective private value").isTrue();
      IngestionInstallConfiguration.validate(env);

      env.getPropertySources().addFirst(new MapPropertySource("shadow", Map.of(field, password)));
      assertRejected(context, field, password);
      env.getPropertySources().remove("shadow");
      IngestionInstallConfiguration.validate(env);

      // Changing the declared location after bootstrap must not reattribute the loaded values.
      Path copy = Files.copy(profile.settings, directory.resolve("copy.properties"));
      try {
        assertThat(copy.toFile().setReadOnly()).isTrue();
        profile.bindings.put("SPRING_CONFIG_ADDITIONAL_LOCATION", copy.toUri().toString());
        profile.applyBindings(env);
        assertRejected(context, field, password);
      } finally {
        assertThat(copy.toFile().setWritable(true, true)).isTrue();
      }
      assertFalse(output.getAll().contains(password));
    }
  }

  @Test void hikariDriverOptionsCannotBypassTheJdbcAllowlist(CapturedOutput output) throws Exception {
    String marker = "SYNTHETIC_DRIVER_MARKER";
    String field = "spring.datasource.hikari.data-source-properties";
    try (var profile = offlineProfile();
         var context = new GenericApplicationContext()) {
      profile.bindings.put("SPRING_DATASOURCE_HIKARI_DATASOURCEPROPERTIES_SSLPASSWORD", marker);
      initialize(context, profile);
      var env = context.getEnvironment();
      assertRejected(context, field, marker);
      profile.bindings.remove("SPRING_DATASOURCE_HIKARI_DATASOURCEPROPERTIES_SSLPASSWORD");
      profile.applyBindings(env);
      IngestionInstallConfiguration.validate(env);
      for (String option : List.of(field + ".sslpassword", field + ".unknown",
          "spring.datasource.hikari.dataSourceProperties[sslpassword]", field)) {
        var args = new SimpleCommandLinePropertySource("--" + option + "=" + marker);
        env.getPropertySources().addFirst(args);
        assertRejected(context, field, marker);
        env.getPropertySources().remove(args.getName());
      }
      assertFalse(output.getAll().contains(marker));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"file", "id", "version", "sha256"})
  void eachPolicyBindingIsMandatoryAndOnlyAcceptedFromThePrivateFile(String suffix) throws Exception {
    String field = "ouf.authorization.bundle-" + suffix;
    try (var profile = offlineProfile()) {
      var settings = new Properties();
      try (var in = Files.newInputStream(profile.settings)) {
        settings.load(in);
      }
      String value = settings.getProperty(field);
      String variable = "OUF_AUTHORIZATION_BUNDLE" + suffix.toUpperCase(Locale.ROOT);
      // Even an identical value supplied by a higher-priority source has the wrong origin.
      profile.bindings.put(variable, value);
      try (var context = new GenericApplicationContext()) {
        initialize(context, profile);
        assertRejected(context, field, password);
        profile.bindings.remove(variable);
        profile.applyBindings(context.getEnvironment());
        IngestionInstallConfiguration.validate(context.getEnvironment());
        context.getEnvironment().getPropertySources().addFirst(new SimpleCommandLinePropertySource(
            "--" + field + "=" + value));
        assertRejected(context, field, password);
      }
      settings.remove(field);
      assertThat(profile.settings.toFile().setWritable(true, true)).isTrue();
      try (var out = Files.newOutputStream(profile.settings)) {
        settings.store(out, null);
      }
      assertThat(profile.settings.toFile().setReadOnly()).isTrue();
      try (var context = new GenericApplicationContext()) {
        initialize(context, profile);
        assertRejected(context, field, password);
      }
    }
  }

  @Test void authorizationPolicyMustExistAndBeReadOnly() throws Exception {
    try (var profile = offlineProfile();
         var context = new GenericApplicationContext()) {
      initialize(context, profile);
      IngestionInstallConfiguration.validate(context.getEnvironment());
      assertThat(profile.policy.toFile().setWritable(true, true)).isTrue();
      assertRejected(context, "ouf.authorization.bundle-file", password);
      Files.delete(profile.policy);
      assertRejected(context, "ouf.authorization.bundle-file", password);
    }
  }

  private EmptyStartProfile offlineProfile() throws Exception {
    return new EmptyStartProfile(directory, "https://gateway.example.invalid",
        "jdbc:postgresql://db.example.invalid:5432/fixture", "fixture", password);
  }

  private static void initialize(GenericApplicationContext context, EmptyStartProfile profile) {
    context.setEnvironment(profile.environment());
    ConfigurationPropertySources.attach(context.getEnvironment());
    new ConfigDataApplicationContextInitializer().initialize(context);
  }

  private static void assertRejected(GenericApplicationContext context, String field, String marker) {
    assertThatThrownBy(() -> IngestionInstallConfiguration.validate(context.getEnvironment()))
        .isInstanceOf(BeanInitializationException.class)
        .hasMessage("ING_INSTALL_BINDINGS_INVALID field=" + field)
        .hasNoCause().satisfies(error -> assertPrivateTrace(error, marker));
  }

  @Test void onlyExplicitJdbcOptionsAreAllowedAndInvalidEndpointsStayPrivate(CapturedOutput output) throws Exception {
    String database = "jdbc:postgresql://db.example.invalid:5432/fixture";
    String marker = "SYNTHETIC_PRIVATE_MARKER";
    try (var profile = new EmptyStartProfile(directory, "https://gateway.example.invalid",
        database, "fixture", password);
         var context = new GenericApplicationContext()) {
      initialize(context, profile);
      var env = context.getEnvironment();
      for (String query : List.of("sslpassword=" + marker, "user=" + marker, "password=" + marker,
          "sslmode=verify-full&sslpassword=" + marker, "ssl%70assword=" + marker, "unknown=" + marker,
          "sslmode=verify-full&sslmode=verify-full", "sslmode=verify-full%26password%3D" + marker,
          "sslmode=disable", "sslmode=" + marker)) {
        profile.bindings.put("OUF_ING_DB_URL", database + "?" + query);
        profile.applyBindings(env);
        assertThatThrownBy(() -> IngestionInstallConfiguration.validate(env))
            .isInstanceOf(BeanInitializationException.class)
            .hasMessage("ING_INSTALL_BINDINGS_INVALID field=spring.datasource.url")
            .hasNoCause().satisfies(error -> assertPrivateTrace(error, marker));
      }
      profile.bindings.put("OUF_ING_DB_URL", database + "?sslmode=verify-full");
      profile.applyBindings(env);
      IngestionInstallConfiguration.validate(env);
      var gateway = new HashMap<String, Object>();
      env.getPropertySources().addFirst(new MapPropertySource("gateway", gateway));
      for (String limit : List.of("connect-timeout-ms", "request-timeout-ms", "max-response-bytes")) {
        gateway.put("ouf.ingestion.gateway." + limit, "1000");
      }
      for (String endpoint : List.of("https://gateway.example.invalid/" + marker + " bad",
          "https://" + marker + "@gateway.example.invalid", "https://gateway.example.invalid?" + marker,
          "https://gateway.example.invalid#" + marker, "file:///" + marker,
          "https://gateway.example.invalid:65536/" + marker)) {
        gateway.put("ouf.ingestion.gateway.base-url", endpoint);
        assertThatThrownBy(() -> IngestionInstallConfiguration.validate(env))
            .isInstanceOf(BeanInitializationException.class)
            .hasMessage("ING_INSTALL_BINDINGS_INVALID field=ouf.ingestion.gateway.base-url")
            .hasNoCause().satisfies(error -> assertPrivateTrace(error, marker));
      }
      assertFalse(output.getAll().contains(marker));
    }
  }

  private static void assertPrivateTrace(Throwable error, String marker) {
    var trace = new java.io.StringWriter();
    error.printStackTrace(new java.io.PrintWriter(trace));
    assertFalse(trace.toString().contains(marker));
  }

  @Test void onlyLocalRunsMaySkipMissingPostgresConfiguration() {
    var config = Map.of("OUF_ING_DB_URL", "jdbc:postgresql://db.example.invalid:5432/fixture",
        "OUF_ING_DB_USER", "fixture", "OUF_ING_TEST_ADMIN_FILE", directory.resolve("admin").toString());
    EmptyStartDatabase.requireConfiguration(config);
    for (String key : config.keySet()) {
      var missing = new HashMap<>(config);
      missing.remove(key);
      assertThatThrownBy(() -> EmptyStartDatabase.requireConfiguration(missing))
          .isInstanceOf(org.opentest4j.TestAbortedException.class).hasMessageContaining(key);
      for (String flag : List.of("CI", "GITHUB_ACTIONS")) {
        missing.put(flag, "true");
        assertThatThrownBy(() -> EmptyStartDatabase.requireConfiguration(missing))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining(key);
        missing.remove(flag);
      }
    }
  }

  @Test void installationRequiresTheEffectivePrivateFileAndExplicitBindings(CapturedOutput output) throws Exception {
    try (var profile = new EmptyStartProfile(directory, "https://gateway.example.invalid",
        "jdbc:postgresql://db.example.invalid:5432/fixture", "fixture", password);
         var context = new GenericApplicationContext()) {
      initialize(context, profile);
      var env = context.getEnvironment();
      IngestionInstallConfiguration.validate(env);
      for (String field : List.of("OUF_ING_DB_URL", "OUF_ING_DB_USER", "SERVER_PORT", "OUF_ING_IAM_ISSUER",
          "OUF_ING_IAM_AUDIENCE", "OUF_ING_GATEWAY_READ_ISSUER", "OUF_ING_GATEWAY_READ_AUDIENCE",
          "OUF_ING_GATEWAY_READ_WORKLOAD", "OUF_ING_GATEWAY_READ_KEY_FILE", "SPRING_CONFIG_ADDITIONAL_LOCATION")) {
        Object original = profile.bindings.remove(field);
        profile.applyBindings(env);
        assertThatThrownBy(() -> IngestionInstallConfiguration.validate(env)).as(field)
            .isInstanceOf(BeanInitializationException.class).hasMessageStartingWith("ING_INSTALL_BINDINGS_INVALID field=");
        profile.bindings.put(field, original);
      }
      profile.applyBindings(env);
      IngestionInstallConfiguration.validate(env);
      var overrides = new HashMap<String, Object>();
      env.getPropertySources().addFirst(new MapPropertySource("overrides", overrides));
      Map.ofEntries(
          Map.entry("spring.config.additional-location", "optional:" + profile.settings.toUri()),
          Map.entry("spring.datasource.password", password),
          Map.entry("spring.datasource.url", "jdbc:postgresql://other.example.invalid:5432/fixture"),
          Map.entry("spring.flyway.enabled", "true"), Map.entry("server.port", "0"),
          Map.entry("ouf.ingestion.activation.token-file", profile.key.toString()),
          Map.entry("ouf.ingestion.gateway.reference-batch-items", "0"),
          Map.entry("ouf.ingestion.gateway.server-wait-max-seconds", ""),
          Map.entry("ouf.ingestion.iam.enabled", "false"),
          Map.entry("ouf.ingestion.iam.issuer", "https://other.example.invalid"),
          Map.entry("ouf.ingestion.gateway-read.workload", "other-workload"),
          Map.entry("ouf.ingestion.gateway-read.enabled", "false"),
          Map.entry("ouf.ingestion.activation.enabled", "true"),
          Map.entry("ouf.ingestion.execution.enabled", "true"),
          Map.entry("OUF_ING_VERTICAL_ENABLED", "true"),
          Map.entry("OUF_INGESTION_VERTICAL_SCHEMA_CHANGE_ENABLED", "true"),
          Map.entry("OUF_ING_PROVENANCE_ROW_ENABLED", "true")
      ).forEach((field, value) -> {
        overrides.put(field, value);
        assertThatThrownBy(() -> IngestionInstallConfiguration.validate(env)).as(field)
            .hasMessageStartingWith("ING_INSTALL_BINDINGS_INVALID field=").hasNoCause();
        overrides.clear();
      });
      overrides.put("ouf.ingestion.gateway.base-url", "https://gateway.example.invalid");
      for (String limit : List.of("connect-timeout-ms", "request-timeout-ms", "max-response-bytes")) {
        assertThatThrownBy(() -> IngestionInstallConfiguration.validate(env))
            .hasMessage("ING_INSTALL_BINDINGS_INVALID field=ouf.ingestion.gateway." + limit);
        overrides.put("ouf.ingestion.gateway." + limit, "1000");
      }
      IngestionInstallConfiguration.validate(env);
      overrides.clear();
      IngestionInstallConfiguration.validate(env);
      assertThat(profile.settings.toFile().setWritable(true, true)).isTrue();
      assertThatThrownBy(() -> IngestionInstallConfiguration.validate(env))
          .hasMessage("ING_INSTALL_BINDINGS_INVALID field=spring.config.additional-location");
      assertThat(profile.settings.toFile().setReadOnly()).isTrue();
      assertThat(profile.key.toFile().setWritable(true, true)).isTrue();
      Files.delete(profile.key);
      assertThatThrownBy(() -> IngestionInstallConfiguration.validate(env))
          .hasMessage("ING_INSTALL_BINDINGS_INVALID field=ouf.ingestion.gateway-read.key-file");
      assertFalse(output.getAll().contains(password));
    }
  }

  @Test void emptyPostgresThenRestartWithPendingDelivery(CapturedOutput output) throws Exception {
    try (var db = new EmptyStartDatabase()) {
      db.prepare(password);
      var history = db.owner.queryForList(HISTORY);
      var gateway = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      try (var profile = new EmptyStartProfile(directory, origin(gateway.getAddress().getPort()).toString(),
          db.url, db.application, password)) {
        gateway.createContext("/", exchange -> {
          try (exchange) {
            requests.add(exchange.getRequestURI().getPath());
            var body = JSON.readTree(exchange.getRequestBody());
            int status = response.get();
            if (!("Bearer " + profile.bearer).equals(exchange.getRequestHeaders().getFirst("Authorization"))
                || (status != 403 && !handoff.toString().equals(body.path("handoffId").asText()))) status = 400;
            if (status == 503) exchange.getResponseHeaders().add("Retry-After", "90");
            byte[] result = JSON.writeValueAsBytes(Map.of("durable", status == 201, "receiptRef", "udp://handoffs/" + handoff));
            exchange.sendResponseHeaders(status, result.length);
            exchange.getResponseBody().write(result);
          }
        });
        gateway.start();
        URI listener = origin(profile.port);
        Map<String, Object> pending;
        UUID run = UUID.randomUUID();
        var command = new DurablePipelineRepository.StageCommand(run, "default", 1, "object", 1,
            "managed-tabular-v1", "1", "fixture:1", "fixture-" + run, Map.of("handoffId", handoff.toString()),
            Map.of(), Map.of("ordinal", 1), Map.of("ordinal", 1));
        try (var first = profile.start()) {
          var sql = first.getBean(JdbcTemplate.class);
          verifyBoot(first, sql, db.application, listener);
          assertThat(sql.queryForList(HISTORY)).isEqualTo(history);
          for (String table : List.of("ing_run", "ing_schedule", "handoff_outbox", "runtime_configuration_snapshot",
              "api_cursor", "api_page", "api_delivery", "api_schema_notice")) {
            assertThat(sql.queryForObject("select count(*) from ouf_ingestion." + table, Integer.class)).isZero();
          }
          verifyOwnerRead(first, profile, listener, run, false);
          assertThat(requests).isEmpty();

          // A separate synthetic, already admitted non-vertical job. No discovery or activation.
          insertRunningJob(sql, run);
          var repository = first.getBean(DurablePipelineRepository.class);
          repository.stage(command, UUID.randomUUID(), UUID.randomUUID(), handoff);
          var dispatcher = dispatcher(first);
          assertThat(dispatcher.dispatchOne("before")).isTrue();
          assertThat(dispatcher.dispatchOne("early")).isFalse();
          pending = pending(sql);
          assertThat(pending).containsEntry("state", "FAILED_RETRYABLE").containsEntry("attempts", 1)
              .containsEntry("last_error_code", "ING_EXECUTION_GATEWAY_503").containsEntry("remaining", 127)
              .containsEntry("finite", true).containsEntry("free", true);
          assertThat(requests).containsExactly("/api/internal/v1/handoffs");
        }

        try (var second = profile.start()) {
          var sql = second.getBean(JdbcTemplate.class);
          verifyBoot(second, sql, db.application, listener);
          verifyOwnerRead(second, profile, listener, run, true);
          assertThat(sql.queryForList(HISTORY)).isEqualTo(history);
          assertThat(pending(sql)).isEqualTo(pending);
          var repository = second.getBean(DurablePipelineRepository.class);
          assertThat(repository.stage(command)).isEqualTo(handoff);
          assertThat(sql.queryForObject("select count(*) from ouf_ingestion.checkpoint_history", Integer.class)).isOne();
          var dispatcher = dispatcher(second);
          assertThat(dispatcher.dispatchOne("still-early")).isFalse();
          assertThat(requests).hasSize(1);
          // Advance only the test clock boundary, keeping attempts, deadline and effect identity.
          db.owner.update("update ouf_ingestion.handoff_outbox set next_attempt_at=clock_timestamp() where handoff_id=?", handoff);
          response.set(201);
          assertThat(dispatcher.dispatchOne("after")).isTrue();
          assertThat(dispatcher.dispatchOne("duplicate")).isFalse();
          assertThat(sql.queryForMap("select state, attempts, handoff_id from ouf_ingestion.handoff_outbox"))
              .containsEntry("state", "ACKED").containsEntry("attempts", 2).containsEntry("handoff_id", handoff);
          assertThat(sql.queryForObject("select watermark_json->>'ordinal' from ouf_ingestion.ing_watermark", String.class))
              .isEqualTo("1");
          assertThat(requests).hasSize(2);

          verifyDenial(second, sql, run);
          verifyExhaustion(second, sql, 128, 1);
          verifyExhaustion(second, sql, 1, 25);
          assertThat(requests).containsOnly("/api/internal/v1/handoffs").hasSize(3);
          assertThat(profile.token.toFile().setWritable(true, true)).isTrue();
          Files.delete(profile.token);
          assertThatThrownBy(() -> client(second).deliver(handoff, command.payload(), command.idempotencyKey()))
              .hasMessage("ING_WORKLOAD_TOKEN_UNREADABLE");
          assertThat(requests).hasSize(3);

          db.owner.update("update ouf_ingestion.flyway_schema_history set checksum=checksum+1 where version='1'");
          assertThat(get(listener, "readiness", 503)).contains("ING_SCHEMA_COMPATIBILITY_FAILED");
          assertThat(get(listener, "liveness", 200)).contains("UP");
        }
        assertFalse(output.getAll().contains(profile.bearer));
        assertFalse(output.getAll().contains(password));
      } finally {
        gateway.stop(0);
      }
    }
  }

  private void verifyBoot(ConfigurableApplicationContext app, JdbcTemplate sql, String role, URI listener) throws Exception {
    assertThat(app.getBeansOfType(Flyway.class)).isEmpty();
    assertThat(sql.queryForObject("select current_user", String.class)).isEqualTo(role);
    assertThat(sql.queryForObject("""
        select has_schema_privilege('ouf_ingestion','CREATE') or
          has_table_privilege('ouf_ingestion.flyway_schema_history','INSERT,UPDATE,DELETE')
        """, Boolean.class)).isFalse();
    assertThat(get(listener, "liveness", 200)).contains("UP").doesNotContain("ingestionReadiness");
    assertThat(get(listener, "readiness", 200)).contains("ingestionReadiness", "EXACT", "UP");
    for (Class<?> type : List.of(ActivationLoop.class, ExecutionLoop.class, PublicationGatewayClient.class,
        ExecutionGatewayClient.class, VerticalDeliveryDispatcher.class, VerticalNoticeDispatcher.class,
        VerticalRecoveryApi.class, VerticalPollWorker.class)) {
      assertThat(app.getBeanNamesForType(type)).isEmpty();
    }
    assertThatThrownBy(() -> VerticalPollWorker.requireEnabled(app.getBeanProvider(VerticalPollWorker.class)))
        .hasMessage("ING_API_OUTCOMES_REQUIRED");
    var pacing = app.getBean(GatewayPacing.class);
    assertThat(pacing.batchItems).isEqualTo(17);
    assertThat(pacing.fallbackTtl).isEqualTo(Duration.ofSeconds(42));
  }

  private static Map<String, Object> pending(JdbcTemplate sql) {
    assertThat(sql.queryForObject("select checkpoint_json->>'ordinal' from ouf_ingestion.ing_partition", String.class))
        .isEqualTo("1");
    assertThat(sql.queryForObject("select count(*) from ouf_ingestion.ing_watermark", Integer.class)).isZero();
    return sql.queryForMap("""
        select state, attempts, last_error_code, idempotency_key, delivery_started_at, next_attempt_at,
          remaining, deadline, lease_owner is null and lease_until is null as free,
          next_attempt_at between delivery_started_at + interval '90 seconds' and delivery_started_at + interval '120 seconds'
          and deadline = delivery_started_at + interval '24 hours' as finite
        from ouf_ingestion.handoff_outbox join ouf_ingestion.handoff_delivery_budget using(handoff_id)
        """);
  }

  private void verifyDenial(ConfigurableApplicationContext app, JdbcTemplate sql, UUID run) {
    UUID denied = UUID.randomUUID();
    var command = new DurablePipelineRepository.StageCommand(run, "default", 2, "second", 1,
        "managed-tabular-v1", "1", "fixture:1", "denied-" + run, Map.of("handoffId", denied.toString()),
        Map.of(), Map.of("ordinal", 2), Map.of("ordinal", 2));
    app.getBean(DurablePipelineRepository.class).stage(command, UUID.randomUUID(), UUID.randomUUID(), denied);
    response.set(403);
    var dispatcher = dispatcher(app);
    assertThat(dispatcher.dispatchOne("denied")).isTrue();
    assertThat(dispatcher.dispatchOne("forbidden")).isFalse();
    assertThat(sql.queryForMap("""
        select state, attempts, last_error_code from ouf_ingestion.handoff_outbox where handoff_id=?
        """, denied)).containsEntry("state", "FAILED_TERMINAL").containsEntry("attempts", 1)
        .containsEntry("last_error_code", "ING_EXECUTION_GATEWAY_403");
    assertThat(sql.queryForObject("select state from ouf_ingestion.ing_run", String.class)).isEqualTo("PAUSED");
    assertThat(sql.queryForObject("select count(*) from ouf_ingestion.runtime_issue where status='OPEN'", Integer.class)).isOne();
    assertThat(sql.queryForObject("select watermark_json->>'ordinal' from ouf_ingestion.ing_watermark", String.class))
        .isEqualTo("1");
  }

  private static void insertRunningJob(JdbcTemplate sql, UUID run) {
    sql.update("""
        insert into ouf_ingestion.ing_run(run_id,source_id,bundle_id,bundle_version,bundle_checksum,
          mode,state,correlation_id,tenant_id) values(?,?,'fixture','1','sha256:fixture',
          'MANAGED_ONCE','RUNNING','corr','tenant-a')
        """, run, "fixture-" + run);
    sql.update("insert into ouf_ingestion.ing_partition(run_id,partition_key,state) values(?,'default','RUNNING')", run);
  }

  private static void verifyExhaustion(ConfigurableApplicationContext app, JdbcTemplate sql, int attempts, int hours) {
    UUID run = UUID.randomUUID();
    insertRunningJob(sql, run);
    var repository = app.getBean(DurablePipelineRepository.class);
    UUID id = repository.stage(new DurablePipelineRepository.StageCommand(run, "default", 1, "object", 1,
        "managed-tabular-v1", "1", "fixture:1", "expired-" + run, Map.of("row", 1), Map.of(),
        Map.of("ordinal", 1), Map.of("ordinal", 1)));
    sql.update("""
        update ouf_ingestion.handoff_outbox set state='FAILED_RETRYABLE', attempts=?,
          delivery_started_at=clock_timestamp() - ? * interval '1 hour' where handoff_id=?
        """, attempts, hours, id);
    assertThat(repository.claim("expired", Duration.ofSeconds(30))).isEmpty();
    assertThat(repository.claim("again", Duration.ofSeconds(30))).isEmpty();
    assertThat(sql.queryForMap("""
        select state, attempts, delivery_stop_reason from ouf_ingestion.handoff_outbox where handoff_id=?
        """, id)).containsEntry("state", "FAILED_TERMINAL").containsEntry("attempts", attempts)
        .containsEntry("delivery_stop_reason", "ING_HANDOFF_BUDGET_EXHAUSTED");
    assertThat(sql.queryForObject("select count(*) from ouf_ingestion.runtime_issue where status='OPEN' and run_id=?",
        Integer.class, run)).isOne();
  }

  private static ExecutionGatewayClient client(ConfigurableApplicationContext context) {
    var env = context.getEnvironment();
    return new ExecutionGatewayClient(JSON, context.getBean(RunExecutionRepository.class),
        env.getRequiredProperty("ouf.ingestion.activation.gateway-url"),
        env.getRequiredProperty("ouf.ingestion.activation.token-file"), context.getBean(GatewayPacing.class));
  }

  private static OutboxDispatcher dispatcher(ConfigurableApplicationContext context) {
    return new OutboxDispatcher(context.getBean(DurablePipelineRepository.class), client(context),
        context.getBean(IngestionMetrics.class));
  }

  private static void verifyOwnerRead(ConfigurableApplicationContext app, EmptyStartProfile profile, URI listener,
      UUID run, boolean persisted) throws Exception {
    String scope = GatewayReadReceiptVerifier.SCOPE;
    var now = Instant.now();
    var snapshot = app.getBean(LocalAuthorization.class).currentSnapshot();
    assertThat(snapshot.sha256()).isEqualTo(app.getEnvironment().getRequiredProperty("ouf.authorization.bundle-sha256"));
    assertThat(snapshot.bundle().capabilities()).singleElement()
        .satisfies(capability -> assertThat(capability.capabilityId()).isEqualTo(scope));
    byte[] body = JSON.writeValueAsBytes(Map.of("sourceId", "fixture-" + run, "limit", 10));
    for (String mismatch : List.of("", "audience", "workload", "issuer")) {
      var claims = receipt();
      claims.put("bodyHash", hash(body));
      long epoch = Instant.now().getEpochSecond();
      claims.put("iat", epoch);
      claims.put("exp", epoch + 30);
      if (!mismatch.isEmpty()) claims.put(mismatch, "unexpected");
      var request = HttpRequest.newBuilder(listener.resolve(PATH))
          .header("Content-Type", "application/json").header(GatewayReadReceiptVerifier.HEADER, sign(claims))
          .header("X-Correlation-ID", "corr").header("X-Tool-Attempt-ID", claims.get("attemptId").toString())
          .header("Idempotency-Key", "idem").POST(HttpRequest.BodyPublishers.ofByteArray(body));
      var result = send(request, mismatch.isEmpty() ? 200 : 401);
      if (mismatch.isEmpty()) {
        var envelope = JSON.readTree(result);
        assertThat(envelope.path("authorization").asText()).isEqualTo("AUTHORIZED");
        var items = envelope.path("items");
        assertThat(items.isArray()).isTrue();
        assertThat(items.size()).isEqualTo(persisted ? 1 : 0);
        if (persisted) {
          assertThat(items.get(0).path("source_ref").asText()).isEqualTo("fixture-" + run);
          assertThat(items.get(0).path("job_ref").asText()).isEqualTo(run.toString());
        }
      }
    }
    var env = app.getEnvironment();
    var decoder = app.getBean(org.springframework.security.oauth2.jwt.JwtDecoder.class);
    for (String audience : List.of("ingestion-test", "gateway")) {
      String jwt = IngestionIamHttpBoundaryTest.token(profile.signing, env.getRequiredProperty("ouf.ingestion.iam.issuer"),
          audience, "tenant-a", "HUMAN", scope, now.plusSeconds(120), Map.of());
      if (audience.equals("gateway")) {
        assertThatThrownBy(() -> decoder.decode(jwt)).isInstanceOf(org.springframework.security.oauth2.jwt.JwtException.class);
      } else {
        assertThat(decoder.decode(jwt).getSubject()).isEqualTo("iam-subject");
      }
    }
  }

  private static URI origin(int port) throws URISyntaxException {
    return new URI("http", null, InetAddress.getLoopbackAddress().getHostAddress(), port, "/", null, null);
  }

  private static String get(URI listener, String probe, int expected) throws Exception {
    return send(HttpRequest.newBuilder(listener.resolve("/actuator/health/" + probe)).GET(), expected);
  }

  private static String send(HttpRequest.Builder request, int expected) throws Exception {
    try (var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()) {
      var result = http.send(request.timeout(Duration.ofSeconds(10)).build(), HttpResponse.BodyHandlers.ofString());
      assertThat(result.statusCode()).isEqualTo(expected);
      return result.body();
    }
  }
}
