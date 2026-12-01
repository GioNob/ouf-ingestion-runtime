package it.comune.trieste.ouf.ingestion;

import it.comune.trieste.ouf.ingestion.RecoveryAction.RunState;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Compatibility aliases for operational reads. Persisted state drives claims and commands. */
final class RunStateProjection {
  private static final Logger LOG = LoggerFactory.getLogger(RunStateProjection.class);
  private static final Map<String,RunState> STATES = states();
  static final List<String> STATUS_STATES = statusStates();
  static final String UNKNOWN_LABEL = "BLOCKED";

  private RunStateProjection() {}

  static RunState read(String stored, Object runId) {
    if (stored == null) return null;
    RunState state = STATES.get(stored);
    if (state == null) warnUnknown(runId);
    return state;
  }

  static String label(String stored, Object runId) {
    RunState state = read(stored,runId);
    return state == null ? UNKNOWN_LABEL : state.name();
  }

  static void warnUnknown(Object runId) {
    LOG.warn("ING_RUN_STATE_UNKNOWN runId={}",runId);
  }

  private static Map<String,RunState> states() {
    var states = new HashMap<String,RunState>();
    for (RunState state : RunState.values()) states.put(state.name(),state);
    states.put("VERTICAL_ACTIVE",RunState.RUNNING);
    states.put("VERTICAL_DRAINING",RunState.DRAINING);
    return Map.copyOf(states);
  }

  private static List<String> statusStates() {
    var states = new ArrayList<>(STATES.keySet());
    states.add("RETRY_WAIT");
    return List.copyOf(states);
  }
}
