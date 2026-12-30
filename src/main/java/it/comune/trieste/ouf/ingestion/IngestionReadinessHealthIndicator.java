package it.comune.trieste.ouf.ingestion;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import javax.sql.DataSource;
import org.flywaydb.core.api.MigrationVersion;
import org.springframework.boot.health.contributor.*;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.stereotype.Component;

/** Compatibility observation only: no migrate, repair, schema creation or application writes. */
@Component("ingestionReadiness")
public final class IngestionReadinessHealthIndicator implements HealthIndicator {
  record Migration(String version,String script,int checksum){}
  record HistoryRow(int rank, String version, String script, String type, Integer checksum, boolean success) {
    boolean isSchemaMarker() {
      return version == null && "SCHEMA".equals(type) && "\"ouf_ingestion\"".equals(script) && checksum == null && success;
    }
  }
  private static final int MAX_FUTURE_MIGRATIONS = 64;
  // Separators cannot be digits, so completed components never need backtracking.
  private static final Pattern NUMERIC_VERSION = Pattern.compile("[0-9]+(?:[._][0-9]+)*+");
  static boolean numericVersion(String version) {
    return NUMERIC_VERSION.matcher(version).matches();
  }
  // Only the SQL shipped by this release defines the prefix, never the database or extra Flyway locations.
  static final List<Migration> EXPECTED = releaseMigrations();

  private static List<Migration> releaseMigrations() {
    var migrations = new TreeMap<MigrationVersion, Migration>();
    var resolver = new PathMatchingResourcePatternResolver(IngestionReadinessHealthIndicator.class.getClassLoader());
    try {
      for (Resource resource : resolver.getResources("classpath:db/migration/V*.sql")) {
        String script = resource.getFilename();
        int separator = script.indexOf("__");
        if (separator <= 1 || !numericVersion(script.substring(1, separator))) return List.of();
        var version = MigrationVersion.fromVersion(script.substring(1, separator));
        var migration = new Migration(version.getVersion(), script, checksum(resource));
        if (migrations.putIfAbsent(version, migration) != null) return List.of();
      }
      return List.copyOf(migrations.values());
    } catch (IOException unreadable) {
      // Never accept a partial release as a shorter prefix with a compatible future tail.
      return List.of();
    }
  }

  // Flyway versioned SQL uses CRC32 over UTF-8 lines without the initial BOM or line endings.
  private static int checksum(Resource resource) throws IOException {
    CRC32 crc = new CRC32();
    try (var reader = new BufferedReader(new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8))) {
      String line = reader.readLine();
      if (line != null && line.startsWith("\uFEFF")) line = line.substring(1);
      while (line != null) {
        crc.update(line.getBytes(StandardCharsets.UTF_8));
        line = reader.readLine();
      }
    }
    return (int) crc.getValue();
  }

  private final DataSource source;
  public IngestionReadinessHealthIndicator(DataSource source){this.source=source;}

  private IamDiscovery iam;
  @org.springframework.beans.factory.annotation.Autowired(required=false)
  void bindDecoder(org.springframework.security.oauth2.jwt.JwtDecoder decoder){
    if(decoder instanceof IamDiscovery discovery)iam=discovery;
  }

  @Override public Health health(){
    if(iam!=null && !iam.ready())
      return Health.down().withDetail("reason","INGESTION_IAM_UNAVAILABLE").build();
    try(Connection connection=source.getConnection()){
      connection.setReadOnly(true);
      connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
      connection.setAutoCommit(false);
      try(Statement sql=connection.createStatement()){
        sql.setQueryTimeout(5);
        sql.execute("SET LOCAL statement_timeout='5s'");
        sql.execute("SET LOCAL lock_timeout='1s'");
        sql.execute("SET LOCAL idle_in_transaction_session_timeout='5s'");
        int postgres;
        try(ResultSet facts=sql.executeQuery("SELECT current_setting('server_version_num')::integer,current_setting('server_encoding'),current_setting('transaction_read_only')")){
          if(!facts.next())return incompatible();
          postgres=facts.getInt(1);
          if(postgres<170000||postgres>=180000||!"UTF8".equals(facts.getString(2))||!"on".equals(facts.getString(3)))return incompatible();
        }
        // Allow for the optional SCHEMA marker and read one extra row to detect overflow.
        int limit = EXPECTED.size() + MAX_FUTURE_MIGRATIONS + 2;
        List<HistoryRow> history = new ArrayList<>();
        try(ResultSet rows=sql.executeQuery("SELECT installed_rank,version,script,type,checksum,success FROM ouf_ingestion.flyway_schema_history ORDER BY installed_rank LIMIT "+limit)){
          while(rows.next()) {
            history.add(new HistoryRow(rows.getInt(1), rows.getString(2), rows.getString(3),
                rows.getString(4), rows.getObject(5, Integer.class), rows.getBoolean(6)));
          }
        }
        return historyHealth(postgres, history);
      }finally{connection.rollback();}
    }catch(SQLException|RuntimeException unavailable){
      return Health.down().withDetail("reason","ING_DB_READINESS_FAILED").build();
    }
  }

  static Health historyHealth(int postgres, List<HistoryRow> history) {
    if (EXPECTED.isEmpty()) return incompatible();
    int start = !history.isEmpty() && history.getFirst().isSchemaMarker() ? 1 : 0;
    int sqlCount = history.size() - start;
    int futureCount = sqlCount - EXPECTED.size();
    if (futureCount < 0 || futureCount > MAX_FUTURE_MIGRATIONS) return incompatible();

    String schemaVersion = EXPECTED.getLast().version();
    MigrationVersion release = MigrationVersion.fromVersion(schemaVersion);
    int rank = 0;
    for (int i = 0; i < sqlCount; i++) {
      HistoryRow row = history.get(start + i);
      if (row.rank() <= rank || !row.success() || !"SQL".equals(row.type())) return incompatible();
      rank = row.rank();
      if (i < EXPECTED.size()) {
        Migration expected = EXPECTED.get(i);
        if (!expected.version().equals(row.version()) || !expected.script().equals(row.script())
            || !Objects.equals(expected.checksum(), row.checksum())) return incompatible();
      } else if (row.version() == null || !numericVersion(row.version())
          || MigrationVersion.fromVersion(row.version()).compareTo(release) <= 0) {
        return incompatible();
      }
    }
    return Health.up().withDetail("postgresVersion", postgres).withDetail("flywayRank", rank)
        .withDetail("schemaVersion", schemaVersion).withDetail("sqlMigrations", sqlCount)
        .withDetail("schemaCompatibility", futureCount == 0 ? "EXACT" : "FUTURE_MIGRATIONS_PRESENT")
        .withDetail("futureMigrations", futureCount).withDetail("transactionReadOnly", true).build();
  }
  private static Health incompatible(){return Health.down().withDetail("reason","ING_SCHEMA_COMPATIBILITY_FAILED").build();}
}
