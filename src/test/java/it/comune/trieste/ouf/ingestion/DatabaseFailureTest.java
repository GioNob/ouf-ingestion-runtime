package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;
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
    for(var response:java.util.List.of(api.refused(failure),controls.refused(failure))){
      assertEquals(status,response.getStatusCode().value());
      assertEquals(status==503?"5":null,response.getHeaders().getFirst("Retry-After"));
    }
  }

  @ParameterizedTest
  @ValueSource(strings={"57P01","57P02","57P03","40001","40P01","55P03","53000","53100","53200","53300","53400"})
  void nextExceptionUnderSpring(String state){
    var batch=new BatchUpdateException();
    batch.setNextException(new SQLException("fixture",state));
    check(new CannotCreateTransactionException("tx",batch),503);
  }

  @ParameterizedTest
  @ValueSource(strings={"08000","08001","08003","08004","08006","08007","08S01"})
  void connectionStateAloneIsInsufficient(String state){
    check(new DataAccessResourceFailureException("db",new SQLTransientConnectionException("fixture",state)),500);
  }

  @ParameterizedTest
  @ValueSource(strings={"22001","23505","28P01","3D000","3F000","42P01","42501","0A000","XX001","F0000","08P01"})
  void permanentFactsWin(String state){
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
    return Stream.of(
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
}
