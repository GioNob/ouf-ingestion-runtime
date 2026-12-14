package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Assumptions;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.jdbc.core.JdbcTemplate;

/** Only for the isolated PostgreSQL 17 test cluster. Never migrate the suite's shared database. */
final class EmptyStartDatabase implements AutoCloseable {
  private final String suffix = UUID.randomUUID().toString().replace("-", "");
  private final String database = "empty_" + suffix;
  private final String migration = "migrate_" + suffix;
  final String application = "app_" + suffix;
  private final PGSimpleDataSource cluster = new PGSimpleDataSource();
  private final JdbcTemplate admin = new JdbcTemplate(cluster);
  private boolean migrationCreated, applicationCreated, databaseCreated;
  JdbcTemplate owner;
  String url;

  static void requireConfiguration(Map<String, String> env) {
    String ciFlag = env.getOrDefault("CI", "");
    boolean ci = Boolean.parseBoolean(env.get("GITHUB_ACTIONS"))
        || (!ciFlag.isBlank() && !"false".equalsIgnoreCase(ciFlag) && !"0".equals(ciFlag));
    for (String key : new String[]{"OUF_ING_DB_URL", "OUF_ING_DB_USER", "OUF_ING_TEST_ADMIN_FILE"}) {
      if (env.getOrDefault(key, "").isBlank()) {
        String message = key + " required for isolated PostgreSQL 17";
        if (ci) throw new IllegalStateException(message);
        Assumptions.abort(message);
      }
    }
  }

  void prepare(String password) throws Exception {
    var env = System.getenv();
    requireConfiguration(env);
    String endpoint = env.get("OUF_ING_DB_URL");
    assertThat(endpoint.startsWith("jdbc:postgresql://")).isTrue();
    URI address = URI.create(endpoint.substring("jdbc:".length()));
    assertThat(address.getHost() != null && address.getUserInfo() == null && address.getFragment() == null
        && address.getPort() > 0 && address.getPort() <= 65535 && address.getQuery() == null).isTrue();
    String adminRole = env.getOrDefault("OUF_ING_TEST_ADMIN_USER", env.get("OUF_ING_DB_USER"));
    assertThat(adminRole.isBlank()).isFalse();
    cluster.setUrl(endpoint);
    cluster.setUser(adminRole);
    String adminPassword = Files.readString(Path.of(env.get("OUF_ING_TEST_ADMIN_FILE"))).strip();
    assertThat(adminPassword.isBlank()).as("nonempty admin credential").isFalse();
    cluster.setPassword(adminPassword);
    assertThat(admin.queryForObject("show server_version_num", Integer.class)).isBetween(170000, 179999);

    admin.execute("CREATE ROLE " + migration + " NOLOGIN");
    migrationCreated = true;
    admin.execute("CREATE ROLE " + application + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE");
    applicationCreated = true;
    try (var connection = cluster.getConnection()) {
      connection.unwrap(PGConnection.class).alterUserPassword(application, password.toCharArray(), "scram-sha-256");
    }
    admin.execute("CREATE DATABASE " + database + " OWNER " + migration + " TEMPLATE template0 ENCODING 'UTF8'");
    databaseCreated = true;
    admin.execute("REVOKE CONNECT ON DATABASE " + database + " FROM PUBLIC");
    admin.execute("GRANT CONNECT ON DATABASE " + database + " TO " + application);
    url = "jdbc:" + address.resolve("/" + database);
    var isolated = new PGSimpleDataSource();
    isolated.setUrl(url);
    isolated.setUser(adminRole);
    isolated.setPassword(cluster.getPassword());
    owner = new JdbcTemplate(isolated);
    assertThat(owner.queryForObject("select current_database()", String.class)).isEqualTo(database);
    assertThat(owner.queryForObject("select to_regnamespace('ouf_ingestion') is null", Boolean.class)).isTrue();

    var flyway = Flyway.configure().dataSource(isolated).initSql("SET ROLE " + migration)
        .schemas("ouf_ingestion").defaultSchema("ouf_ingestion").load();
    assertThat(flyway.migrate().migrationsExecuted).isEqualTo(IngestionReadinessHealthIndicator.EXPECTED.size());
    flyway.validate();
    assertThat(owner.queryForObject("""
        select tableowner from pg_tables where schemaname='ouf_ingestion' and tablename='ing_run'
        """, String.class)).isEqualTo(migration);
    owner.execute("GRANT USAGE ON SCHEMA ouf_ingestion TO " + application);
    owner.execute("GRANT SELECT ON ALL TABLES IN SCHEMA ouf_ingestion TO " + application);
    owner.execute("GRANT USAGE ON ALL SEQUENCES IN SCHEMA ouf_ingestion TO " + application);
    owner.execute("GRANT INSERT ON ouf_ingestion.operational_event, ouf_ingestion.incident_transition TO " + application);
    owner.execute("""
        GRANT INSERT, UPDATE ON ouf_ingestion.ing_run, ouf_ingestion.ing_partition,
          ouf_ingestion.handoff_outbox, ouf_ingestion.processing_attempt, ouf_ingestion.ing_lineage,
          ouf_ingestion.checkpoint_history, ouf_ingestion.ing_watermark, ouf_ingestion.run_recovery_session,
          ouf_ingestion.ing_quarantine, ouf_ingestion.runtime_issue, ouf_ingestion.audit_event TO
        """ + application);
  }

  @Override public void close() {
    if (databaseCreated) admin.execute("DROP DATABASE " + database);
    if (applicationCreated) admin.execute("DROP ROLE " + application);
    if (migrationCreated) admin.execute("DROP ROLE " + migration);
  }
}
