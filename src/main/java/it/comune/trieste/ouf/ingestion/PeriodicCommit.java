package it.comune.trieste.ouf.ingestion;

import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Stage SQL first. Only the local authority check and the physical commit need the inbox fence. */
@Component
final class PeriodicCommit {
  private final PlatformTransactionManager transactions;
  private final ObjectProvider<MappingInstallation> installations;
  private final PeriodicReservationRepository reservations;

  PeriodicCommit(PlatformTransactionManager transactions,ObjectProvider<MappingInstallation> installations,
      PeriodicReservationRepository reservations) {
    this.transactions=transactions;
    this.installations=installations;
    this.reservations=reservations;
  }

  private TransactionStatus begin() {
    // Joining an outer transaction would release the inbox before the physical commit.
    if(TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("ING_PERIODIC_OUTER_TRANSACTION");
    return transactions.getTransaction(null);
  }

  void reconcile(PeriodicPreflight proof,Runnable write) {
    var installation=installations.getIfAvailable();
    LotJson.require(installation!=null);
    var tx=begin();
    try {
      write.run();
      installation.commitPeriodic(proof,()->transactions.commit(tx));
    } finally {
      if(!tx.isCompleted())transactions.rollback(tx);
    }
  }

  <T> Optional<T> claim(Supplier<Optional<RunStateRepository.ScheduleClaim>> acquire,
      Function<RunStateRepository.ScheduleClaim,Optional<T>> stage) {
    var installation=installations.getIfAvailable();
    if(installation==null || !installation.periodicEnabled())return Optional.empty();
    var tx=begin();
    try {
      var savepoint=tx.createSavepoint();
      var selected=acquire.get();
      if(selected.isEmpty()){
        transactions.commit(tx);
        return Optional.empty();
      }
      var claim=selected.orElseThrow();
      var proof=reservations.read(claim.tenantId(),claim.sourceId(),claim.publicationChecksum(),true);
      var result=stage.apply(claim);
      try {
        installation.commitPeriodic(proof,()->transactions.commit(tx));
      } catch(IllegalArgumentException | SecurityException denied) {
        if(tx.isCompleted())throw denied;
        // Undo the lease and pressure probe. Exclude this reservation from future
        // selections so a vetoed head cannot starve independent due schedules.
        tx.rollbackToSavepoint(savepoint);
        reservations.blockClaim(proof);
        transactions.commit(tx);
        return Optional.empty();
      }
      return result;
    } finally {
      if(!tx.isCompleted())transactions.rollback(tx);
    }
  }
}
