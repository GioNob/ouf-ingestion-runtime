package it.comune.trieste.ouf.ingestion;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Evidenza editoriale associata alla riga della pubblicazione congelata. */
record RowProvenance(Map<Kind, String> fields) {
  static final String FIELD = "propertyProvenance";
  static final String MAPPINGS = "provenanceMappings";
  private static final Pattern LITERAL_PERCENT = Pattern.compile("%(?![0-9A-Fa-f]{2})");
  private static final int MAX_DECODING_PASSES = 8;
  private static final Pattern DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
  private static final String PARAMETER_INDEX = "(?:\\[[^\\[\\]&#=]*\\])*";
  private static final Pattern CREDENTIAL_LABEL = Pattern.compile(
      "(?i)(?:^|[^\\p{Alnum}])(?:user(?:[_.-]?name)?|pass(?:wd|word)?|pwd|"
          + "(?:(?:access|refresh|id|auth|oauth|bearer|session|security|csrf|private|api)[_.-]?)?token|"
          + "(?:api[_.-]?)?key|client[_.-]?secret|secret|credential(?:s)?|authorization(?:[_.-]?code)?|auth|oauth|"
          + "signature|sig|session(?:[_.-]?id)?|x[-_]amz[-_][a-z0-9_-]+|x[-_]goog[-_][a-z0-9_-]+|"
          + "(?:oauth|device|user)[_.-]?code|code[_.-]?verifier|client[_.-]?assertion)"
          + PARAMETER_INDEX + "(?:\\s*[:=]|/[^/]|$)|(?:^|[?&#;/\\s])code" + PARAMETER_INDEX + "\\s*[:=]");
  private static final Pattern CREDENTIAL_VALUE = Pattern.compile(
      "(?i)(?:\\b(?:basic|bearer)\\s+\\S|\\beyJ[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+|"
          + "\\b(?:gh[pousr]_|github_pat_|sk_(?:live|test)_|sk-|xox[baprs]-)[A-Za-z0-9_-]+|"
          + "//[^/?#\\s]+@)");

  enum Kind {
    SOURCE_URL("sourceUrl", "ING_PROVENANCE_URL_INVALID"),
    CONSULTED_ON("consultedOn", "ING_PROVENANCE_DATE_INVALID");

    final String member;
    final String invalidCode;

    Kind(String member, String invalidCode) {
      this.member = member;
      this.invalidCode = invalidCode;
    }

    boolean valid(String value) {
      return this == SOURCE_URL ? validUrl(value) : validDate(value);
    }
  }

  static RowProvenance compile(Map<String, Object> configuration) {
    if (!configuration.containsKey(MAPPINGS)) return new RowProvenance(Map.of());
    if (!(configuration.get(MAPPINGS) instanceof List<?> mappings) || mappings.size() > Kind.values().length)
      throw invalidMapping();
    var fields = new EnumMap<Kind, String>(Kind.class);
    for (Object item : mappings) {
      if (!(item instanceof Map<?, ?> rule)
          || !"ROW".equals(rule.get("target")) || !(rule.get("type") instanceof String type)
          || !(rule.get("sourceField") instanceof String field) || field.isBlank()
          || field.codePointCount(0, field.length()) > 256
          || !(configuration.get("expectedFieldNames") instanceof List<?> projection) || !projection.contains(field)
          || (configuration.get("identityFields") instanceof List<?> keys && keys.contains(field)))
        throw invalidMapping();
      Kind kind;
      try {
        kind = Kind.valueOf(type);
      } catch (IllegalArgumentException e) {
        throw invalidMapping();
      }
      if (fields.putIfAbsent(kind, field) != null) throw invalidMapping();
    }
    return new RowProvenance(Map.copyOf(fields));
  }

  static Map<String, Object> render(ExecutionBundle bundle, Map<String, Object> cells) {
    if (!(bundle.configuration().get("publishedBundle") instanceof Map<?, ?> publication)
        || !publication.containsKey(MAPPINGS)) return Map.of();
    if (!(publication.get(MAPPINGS) instanceof Map<?, ?> rules)
        || !rules.keySet().equals(Set.of("version", "mappings")) || !Integer.valueOf(1).equals(rules.get("version"))
        || !(rules.get("mappings") instanceof List<?> mappings) || mappings.size() > Kind.values().length)
      throw invalidVertical();
    var fields = new EnumMap<Kind, String>(Kind.class);
    for (Object mapping : mappings) {
      if (!(mapping instanceof Map<?, ?> rule) || !rule.keySet().equals(Set.of("sourceField", "type", "target"))
          || !"ROW".equals(rule.get("target")) || !(rule.get("type") instanceof String type)
          || !(rule.get("sourceField") instanceof String field) || field.isBlank() || field.length() > 256
          || field.chars().anyMatch(Character::isISOControl)) throw invalidVertical();
      Kind kind;
      try {
        kind = Kind.valueOf(type);
      } catch (IllegalArgumentException e) {
        throw invalidVertical();
      }
      if (fields.putIfAbsent(kind, field) != null) throw invalidVertical();
    }
    try {
      return new RowProvenance(fields).extract(cells);
    } catch (IllegalArgumentException e) {
      throw invalidVertical();
    }
  }

  private static IllegalArgumentException invalidVertical() {
    return new IllegalArgumentException("ING_PROPERTY_PROVENANCE_INVALID");
  }

  Map<String, Object> extract(Map<String, Object> cells) {
    var row = new LinkedHashMap<String, Object>();
    for (Kind kind : Kind.values()) {
      String field = fields.get(kind);
      if (field == null) continue;
      Object cell = cells.get(field);
      if (cell == null || (cell instanceof String text && CellWhitespace.trim(text).isEmpty())) continue;
      if (!(cell instanceof String value) || !kind.valid(value))
        throw new IllegalArgumentException(kind.invalidCode);
      row.put(kind.member, Map.of("value", value, "sourceField", field));
    }
    return row.isEmpty() ? Map.of() : Map.of("version", 1, "row", row);
  }

  private static IllegalArgumentException invalidMapping() {
    return new IllegalArgumentException("ING_PROVENANCE_MAPPING_INVALID");
  }

  static boolean validDate(String value) {
    if (!DATE.matcher(value).matches()) return false;
    try {
      return LocalDate.parse(value).getYear() > 0;
    } catch (DateTimeParseException e) {
      return false;
    }
  }

  static boolean validUrl(String value) {
    if (value.isEmpty() || value.codePointCount(0,value.length()) > 2048) return false;
    try {
      URI uri = URI.create(value);
      if (!uri.isAbsolute() || !Set.of("http", "https").contains(uri.getScheme().toLowerCase(Locale.ROOT))
          || uri.getHost() == null || uri.getRawUserInfo() != null || uri.getPort() > 65535) return false;
      return credentialFree(uri.getHost()) && credentialFree(uri.getRawPath())
          && credentialFree(uri.getRawQuery()) && credentialFree(uri.getRawFragment());
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  private static boolean credentialFree(String component) {
    if (component == null) return true;
    // Rifiuta anche le codifiche eccessivamente annidate, prima di conservare l'URL.
    String decoded = component;
    for (int pass=0;pass<MAX_DECODING_PASSES;pass++) {
      if (decoded.codePoints().anyMatch(c -> Character.isISOControl(c) || c == '\uFFFD')
          || CREDENTIAL_LABEL.matcher(decoded).find() || CREDENTIAL_VALUE.matcher(decoded).find()) return false;
      // Un percento letterale decodificato può convivere con sequenze ancora codificate.
      String next = URLDecoder.decode(LITERAL_PERCENT.matcher(decoded).replaceAll("%25"), StandardCharsets.UTF_8);
      if (next.equals(decoded)) return true;
      decoded = next;
    }
    return false;
  }
}
