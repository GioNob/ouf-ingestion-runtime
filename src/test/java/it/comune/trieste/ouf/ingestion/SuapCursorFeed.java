package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** In-process Gateway source port using the vertical mock's SUAP collections and full schemas. */
final class SuapCursorFeed implements RuntimePorts.GatewaySourcePort {
  static final String SCIA = "scia_vicinato";
  static final String FUEL = "aut_carburanti";
  static final String EXTRA_FIELD = "z_nota_istruttoria";
  static final int PAGE_SIZE = 2;
  private static final String EPOCH = "journal-A";
  private static final String DAY = "1970-01-01";

  private record Position(String collection, String cursor) {}
  private record Page(String next, boolean more, List<ObjectNode> items) {}
  private record Exchange(Position position, JsonNode body) {}

  private final ObjectMapper json;
  private final String binding;
  private final ObjectNode profiles;
  private final Map<Position, Page> pages = new HashMap<>();
  private final List<Exchange> exchanges = new ArrayList<>();
  private boolean loseReply;

  SuapCursorFeed(ObjectMapper json, String binding) throws IOException {
    this.json = json;
    this.binding = binding;
    try (var stream = SuapCursorFeed.class.getResourceAsStream("/vertical/suap-cursor-schemas.json")) {
      profiles = (ObjectNode) json.readTree(Objects.requireNonNull(stream));
    }
  }

  ObjectNode schema(String collection) {
    var profile = profiles.get(collection);
    var lifecycle = profile.get("lifecycle");
    var fields = profile.get("fields");
    var key = json.createArrayNode().add("id");
    var versionInput = json.createArrayNode().add(fields).add(key).addNull().add(lifecycle);
    var body = json.createObjectNode();
    body.put("collection", collection).put("epoch", EPOCH)
        .put("schemaVersion", VerticalCanonicalJson.hash(versionInput))
        .put("fieldsSha256", VerticalCanonicalJson.hash(fields))
        .put("stateField", lifecycle.get("stateField").textValue()).putNull("geometry");
    body.set("fields", fields.deepCopy());
    body.set("key", key);
    var states = body.putArray("states");
    for (String role : List.of("initial", "closed", "reopened")) states.add(lifecycle.get(role).textValue());
    return body;
  }

  void addOptionalSciaField() {
    ((ObjectNode) profiles.get(SCIA)).withArray("fields").addObject()
        .put("name", EXTRA_FIELD).put("type", "string").put("nullable", true).put("description", "Nota fittizia");
  }

  ObjectNode upsert(String collection, String id, int revision, String state, int quantity) {
    var item = event(id, revision, "UPSERT");
    var properties = item.putObject("properties");
    for (var field : profiles.get(collection).get("fields")) {
      String name = field.get("name").textValue();
      switch (name) {
        case "id" -> properties.put(name, id);
        case "stato_pratica", "esito_iter" -> properties.put(name, state);
        case "data_chiusura_scia", "data_definizione" -> {
          if (List.of("EVASA", "DEFIN").contains(state)) properties.put(name, DAY);
          else properties.putNull(name);
        }
        case "settore_merceologico" -> properties.put(name, "A");
        case "codice_miscela" -> properties.put(name, "BG");
        default -> {
          switch (field.get("type").textValue()) {
            case "integer" -> properties.put(name, quantity);
            case "date" -> properties.put(name, DAY);
            case "datetime" -> properties.set(name, item.get("changedAt"));
            case "string" -> properties.put(name, "FITT-" + name);
            default -> throw new AssertionError("Unexpected SUAP field type");
          }
        }
      }
    }
    return item;
  }

  ObjectNode tombstone(String id, int revision) {
    return event(id, revision, "DELETE");
  }

  private ObjectNode event(String id, int revision, String op) {
    return json.createObjectNode().put("id", id).put("revision", revision).put("op", op)
        .put("changedAt", Instant.EPOCH.plusSeconds(revision).toString());
  }

  void page(String collection, String cursor, String next, boolean more, ObjectNode... items) {
    assertThat(pages.putIfAbsent(new Position(collection, cursor), new Page(next, more, List.of(items)))).isNull();
  }

  void loseNextItemsReply() {
    loseReply = true;
  }

  List<String> requests(String collection) {
    return exchanges.stream().map(Exchange::position).filter(p -> p.collection().equals(collection))
        .map(Position::cursor).toList();
  }

  List<JsonNode> responses(String collection, String cursor) {
    var position = new Position(collection, cursor);
    return exchanges.stream().filter(e -> e.position().equals(position)).map(Exchange::body).toList();
  }

  @Override public byte[] fetch(String binding, Map<String, Object> parameters, String correlation) {
    throw new AssertionError("Metadata required");
  }

  @Override public RuntimePorts.SourcePage fetchPage(String binding, Map<String, Object> parameters, String correlation,
      Duration timeout) {
    assertThat(binding).isEqualTo(this.binding);
    String collection = (String) parameters.get("collection");
    return switch ((String) parameters.get("resource")) {
      case "COLLECTIONS" -> {
        var catalog = json.createObjectNode().put("epoch", EPOCH);
        var entries = catalog.putArray("collections");
        for (String name : List.of(FUEL, SCIA)) {
          var entry = schema(name);
          entry.remove(List.of("fields", "geometry", "key"));
          entry.putNull("retainedFrom");
          entries.add(entry);
        }
        yield response(catalog);
      }
      case "SCHEMA" -> response(schema(collection));
      case "ITEMS" -> items(collection, parameters);
      default -> throw new AssertionError("Unexpected source resource");
    };
  }

  private RuntimePorts.SourcePage items(String collection, Map<String, Object> parameters) {
    var position = new Position(collection, (String) parameters.get("cursor"));
    var page = pages.get(position);
    assertThat(page).as("scripted CURSOR response for %s", position).isNotNull();
    assertThat(parameters).containsEntry("mode", "CURSOR").containsEntry("limit", PAGE_SIZE);
    var body = schema(collection);
    var fieldNames = new ArrayList<String>();
    body.get("fields").forEach(field -> fieldNames.add(field.get("name").textValue()));
    body.remove(List.of("fields", "key", "geometry", "stateField", "states"));
    body.put("mode", "CURSOR").put("next", page.next()).put("hasMore", page.more())
        .putNull("snapshotComplete").putNull("snapshotId").putNull("resume").putNull("positionExpiresAt");
    var rendered = body.putArray("items");
    for (var input : page.items()) {
      var item = input.deepCopy();
      if (item.get("properties") instanceof ObjectNode properties) {
        for (String name : fieldNames) if (!properties.has(name)) properties.putNull(name);
      }
      rendered.add(item);
    }
    exchanges.add(new Exchange(position, body));
    if (loseReply) {
      loseReply = false;
      throw new RuntimePorts.SourceFailure(503, RuntimePorts.SourceCode.SOURCE_UNAVAILABLE, null,
          body.get("schemaVersion").textValue(), EPOCH, new byte[0], AdapterSpi.ErrorClass.TRANSIENT_SOURCE, Duration.ofSeconds(7));
    }
    return response(body);
  }

  private RuntimePorts.SourcePage response(JsonNode body) {
    try {
      return new RuntimePorts.SourcePage(json.writeValueAsBytes(body), body.path("schemaVersion").textValue(), EPOCH);
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }
}
