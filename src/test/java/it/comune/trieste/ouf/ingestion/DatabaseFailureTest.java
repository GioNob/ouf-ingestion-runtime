package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.Mockito.*;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.util.concurrent.CancellationException;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import java.net.*;
import java.nio.file.Path;
import java.sql.*;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.postgresql.util.*;
import org.springframework.dao.*;
import org.springframework.transaction.*;

class DatabaseFailureTest {
  @TempDir Path dir;

  private void check(RuntimeException failure,int status){
    var identity=new MappingServiceIdentity(null,"owner","auth","cert","tenant");
    var controls=new MappingControlApi(identity,null,null,dir.toString(),2000000,"reader-i","reader-u");
    var api=new MappingApi(null,identity);
    var request=new org.springframework.mock.web.MockHttpServletRequest();
    for(var profile:MappingServiceIdentity.Profile.values()){
      request.setAttribute(MappingServiceIdentity.Profile.class.getName(),profile);
      for(var response:java.util.List.of(api.refused(failure,request),controls.refused(failure,request))){
        assertEquals(status,response.getStatusCode().value());
        assertEquals(status==503 && profile==MappingServiceIdentity.Profile.CSV?"5":null,response.getHeaders().getFirst("Retry-After"));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings={"57P01","57P02","57P03","40001","40P01","55P03","53000","53100","53200","53300","53400","HYT00","HYT01"})
  void nextExceptionUnderSpring(String state){
    var batch=new BatchUpdateException();
    batch.setNextException(new SQLException("fixture",state));
    check(new CannotCreateTransactionException("tx",batch),503);
  }

  @ParameterizedTest
  @ValueSource(strings={"08000","08001","08003","08004","08006","08007","08S01"})
  void connectionStateAloneIsInsufficient(String state){
    check(new DataAccessResourceFailureException("db",new SQLTransientConnectionException("fixture",state)),500);
    check(new DataAccessResourceFailureException("db",new SQLException("fixture",state)),500);
  }

  @ParameterizedTest
  @ValueSource(strings={"22001","23505","28P01","3D000","3F000","42P01","42501","0A000","XX001","F0000","08P01"})
  void permanentFactsWin(String state){
    var denied=new SQLException("fixture",state);
    check(new TransactionTimedOutException("deadline",denied),500);
    var batch=new SQLException("fixture","53300",denied);
    batch.setNextException(new SQLTimeoutException());
    check(new RuntimeException(batch),500);
    var outage=new SQLException("fixture","08006",new SocketTimeoutException());
    outage.setNextException(new SQLException("fixture",state));
    check(new TransactionTimedOutException("deadline",outage),500);
  }

  // Hikari copies SQLSTATE and links the same driver exception on both edges.
  private static RuntimeException pool(SQLException driver){
    var timeout=new SQLTransientConnectionException("pool",driver.getSQLState(),driver);
    timeout.setNextException(driver);
    return new CannotCreateTransactionException("tx",timeout);
  }

  private static RuntimeException cancel(String reason){
    return new QueryTimeoutException("timeout",new PSQLException(new ServerErrorMessage(
        "SERROR\0C57014\0M"+reason+"\0Dstatement timeout\0\0")));
  }

  static Stream<Arguments> diagnostics(){
    var eof=new java.io.EOFException();
    var read=new PSQLException("read",PSQLState.CONNECTION_FAILURE,eof);
    var denied=new PSQLException("read",PSQLState.CONNECTION_FAILURE,eof);
    denied.setNextException(new SQLException("denied","42501"));
    var translator=new org.springframework.jdbc.support.SQLExceptionSubclassTranslator();
    return Stream.of(
        arguments(translator.translate("fixture","select 1",read),503),
        arguments(pool(read),503),
        arguments(translator.translate("fixture","select 1",denied),500),
        arguments(new DataAccessResourceFailureException("read",eof),500),
        arguments(pool(new SQLException("read","08006",eof)),500),
        arguments(pool(new PSQLException("read",PSQLState.DATA_ERROR,eof)),500),
        arguments(new TransactionTimedOutException("deadline",new SQLException()),503),
        arguments(pool(new PSQLException(GT.tr("Connection has been closed."),PSQLState.CONNECTION_DOES_NOT_EXIST)),503),
        arguments(pool(new PSQLException("Connection attempt timed out.",PSQLState.CONNECTION_FAILURE)),500),
        arguments(pool(new PSQLException(new ServerErrorMessage("SFATAL\0C08001\0MConnection attempt timed out.\0\0"))),500),
        arguments(pool(new PSQLException(new ServerErrorMessage("SFATAL\0C28P01\0Mdenied\0\0"))),500),
        arguments(pool(new PSQLException(new ServerErrorMessage("SERROR\0C57014\0Mcanceling statement due to statement timeout\0\0"))),503),
        arguments(translator.translate("fixture","select 1",new PSQLException("statement timeout",PSQLState.QUERY_CANCELED)),503),
        arguments(new TransactionTimedOutException("deadline"),503),
        arguments(new RuntimeException(new TransactionTimedOutException("deadline")),503),
        arguments(new CannotCreateTransactionException("tx",new SQLTransientConnectionException()),503),
        arguments(pool(new PSQLException("read",PSQLState.CONNECTION_FAILURE,new SocketTimeoutException())),503),
        arguments(pool(new PSQLException("connect",PSQLState.CONNECTION_UNABLE_TO_CONNECT,new ConnectException())),503),
        arguments(pool(new PSQLException(GT.tr("Connection attempt timed out."),PSQLState.CONNECTION_UNABLE_TO_CONNECT)),503),
        arguments(pool(new PSQLException(GT.tr("PGStream is closed"),PSQLState.CONNECTION_DOES_NOT_EXIST)),503),
        arguments(pool(new PSQLException(GT.tr("This connection has been closed."),PSQLState.CONNECTION_DOES_NOT_EXIST)),503),
        arguments(pool(new SQLException(GT.tr("Connection attempt timed out."),"08001")),500),
        arguments(pool(new PSQLException("tls",PSQLState.CONNECTION_FAILURE,new SSLHandshakeException("tls"))),500),
        arguments(pool(new PSQLException("hostname verification",PSQLState.CONNECTION_FAILURE)),500),
        arguments(pool(new PSQLException("Invalid sslmode value",PSQLState.CONNECTION_UNABLE_TO_CONNECT)),500),
        arguments(pool(new PSQLException("missing password",PSQLState.CONNECTION_REJECTED)),500),
        arguments(new DataAccessResourceFailureException("unknown"),500),
        arguments(cancel("canceling statement due to statement timeout"),503),
        arguments(cancel("canceling statement due to user request"),500),
        arguments(cancel("unproven"),500));
  }

  @ParameterizedTest @MethodSource("diagnostics")
  void bothEndpointsUseTheSameEvidence(RuntimeException failure,int status){
    check(failure,status);
  }

  // Only the source of physical connections is fake. Hikari copies the SQLSTATE
  // and links the same driver exception through both cause and nextException.
  private static RuntimeException hikari(PSQLException driver) throws SQLException {
    var source = mock(DataSource.class);
    when(source.getLoginTimeout()).thenReturn(2);
    when(source.getConnection()).thenThrow(driver);
    var config = new HikariConfig();
    config.setDataSource(source);
    config.setMaximumPoolSize(1);
    config.setMinimumIdle(0);
    config.setInitializationFailTimeout(-1);
    config.setConnectionTimeout(1000);
    try (var ds = new HikariDataSource(config)) {
      var tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
      var failure = catchThrowableOfType(CannotCreateTransactionException.class,
          () -> tx.executeWithoutResult(status -> fail("unexpected connection")));
      assertThat(failure).hasCauseInstanceOf(SQLTransientConnectionException.class);
      var timeout = (SQLException) failure.getCause();
      assertThat(timeout.getSQLState()).isEqualTo(driver.getSQLState());
      assertThat(timeout.getCause()).isSameAs(driver);
      assertThat((Throwable) timeout.getNextException()).isSameAs(driver);
      return failure;
    }
  }

  static Stream<Arguments> permanentConnections() {
    // pgJDBC 42.7.12: MakeSSL, SslMode and ConnectionFactoryImpl.
    return Stream.of(
        arguments("TLS", new PSQLException(GT.tr("The hostname {0} could not be verified by hostnameverifier {1}.",
            "db.invalid", "PgjdbcHostnameVerifier"), PSQLState.CONNECTION_FAILURE)),
        arguments("sslmode", new PSQLException(GT.tr("Invalid sslmode value: {0}", "invalid"),
            PSQLState.CONNECTION_UNABLE_TO_CONNECT)),
        arguments("empty SCRAM", new PSQLException(GT.tr(
            "The server requested SCRAM-based authentication, but the password is an empty string."),
            PSQLState.CONNECTION_REJECTED)),
        arguments("missing SCRAM", new PSQLException(GT.tr(
            "The server requested SCRAM-based authentication, but no password was provided."),
            PSQLState.CONNECTION_REJECTED)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("permanentConnections")
  void permanentDriverDiagnosisSurvivesPoolAndTransactionTimeout(String label, PSQLException driver) throws Exception {
    var failure = hikari(driver);
    assertThat(DatabaseFailure.transientDatabase(failure)).isFalse();
    check(failure,500);
    assertThat(DatabaseFailure.transientDatabase(new TransactionTimedOutException("deadline", failure))).isFalse();
  }

  @Test void driverConnectionDiagnosticsMatchOriginalAndLocalizedMessages() {
    java.util.Map.of(
        "This connection has been closed.", PSQLState.CONNECTION_DOES_NOT_EXIST,
        "Connection has been closed.", PSQLState.CONNECTION_DOES_NOT_EXIST,
        "PGStream is closed", PSQLState.CONNECTION_DOES_NOT_EXIST,
        "Connection attempt timed out.", PSQLState.CONNECTION_UNABLE_TO_CONNECT
    ).forEach((message, state) -> {
      for (String diagnostic : java.util.List.of(message, GT.tr(message))) {
        assertThat(DatabaseFailure.transientDatabase(new PSQLException(diagnostic, state))).as(message).isTrue();
        assertThat(DatabaseFailure.transientDatabase(new PSQLException(diagnostic + " extra", state))).isFalse();
      }
    });
  }

  @Test void onlyProvenOutagesResume() {
    for (var fact : java.util.List.of(new SocketTimeoutException(), new ConnectException(),
        new SocketException("Connection reset"), new SQLTimeoutException()))
      assertThat(DatabaseFailure.transientDatabase(new RuntimeException(fact))).as(fact.getClass().getName()).isTrue();
    for (var fact : java.util.List.of(new CancellationException(), new InterruptedException(),
        new javax.net.ssl.SSLHandshakeException("invalid TLS"), new java.security.cert.CertificateException(),
        new java.security.DigestException(), new IllegalArgumentException(), new SQLInvalidAuthorizationSpecException()))
      assertThat(DatabaseFailure.transientDatabase(new SQLException("fixture", "08001", fact)))
          .as(fact.getClass().getName()).isFalse();
    assertThat(DatabaseFailure.transientDatabase(new SQLException("fixture", "ZZ999"))).isFalse();
    assertThat(DatabaseFailure.transientDatabase(new SQLTransientException())).isFalse();
    assertThat(DatabaseFailure.transientDatabase(new SocketException("unknown"))).isFalse();
  }

  @Test void malformedGraphsDoNotAuthorizeRetries() {
    var cycle = new SQLException("fixture", "08006");
    cycle.setNextException(new SQLException(cycle));
    assertThat(DatabaseFailure.transientDatabase(cycle)).isFalse();
    var deep = new SQLException("fixture", "08006");
    for (int i = 0; i < 64; i++) deep.setNextException(new SQLException());
    assertThat(DatabaseFailure.transientDatabase(deep)).isFalse();
  }
}
