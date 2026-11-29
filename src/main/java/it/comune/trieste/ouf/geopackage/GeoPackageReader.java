package it.comune.trieste.ouf.geopackage;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Semaphore;
import java.util.function.LongSupplier;
import org.sqlite.ProgressHandler;
import org.sqlite.SQLiteConnection;
import org.sqlite.SQLiteLimits;

/** Reads immutable, two-dimensional GeoPackage simple features in their declared CRS. */
public final class GeoPackageReader implements AutoCloseable {
  private static final int MIB = 1024 * 1024;
  private static final int MAX_FILE = 10 * MIB;
  private static final int MAX_LAYERS = 64;
  private static final int MAX_COLUMNS = 256;
  private static final int MAX_METADATA_TEXT_BYTES = 1024;
  private static final int MAX_ROWS = 10_000;
  private static final int MAX_ELEMENTS = 100_000;
  private static final int MAX_DEPTH = 16;
  private static final int CONCURRENCY = 2;
  private static final Semaphore READERS = new Semaphore(CONCURRENCY);
  private static final byte[] SQLITE_HEADER = "SQLite format 3\0".getBytes(StandardCharsets.US_ASCII);
  private static final List<String> GEOMETRY_TYPES = List.of("Geometry", "Point", "LineString", "Polygon",
      "MultiPoint", "MultiLineString", "MultiPolygon", "GeometryCollection");
  private static final String CONTENTS = "gpkg_contents";
  private static final String GEOMETRY_COLUMNS = "gpkg_geometry_columns";
  private static final String SRS = "gpkg_spatial_ref_sys";
  private static final String METADATA = "GPKG_METADATA_MISSING";
  private static final String MULTIPLE = "GPKG_MULTIPLE_GEOMETRY_COLUMNS";
  private static final String DIMENSIONS = "GPKG_GEOMETRY_3D";
  private static final String PRIMARY_KEY = "GPKG_PRIMARY_KEY_INVALID";
  private static final String CRS = "GPKG_CRS_UNDECLARED";
  private static final String INVALID = "GPKG_INVALID_OR_UNSUPPORTED";

  public record Column(String name, String type, boolean nullable, boolean primaryKey) {}
  public record Layer(String name, String geometryColumn, String geometryType, int srsId, String crs,
                      List<Column> columns, String primaryKey) {}
  public record Extent(double minX, double minY, double maxX, double maxY) {}
  public record LayerStatus(String unitRef, String name, Layer layer, Long featureCount, Extent extent,
                            String rejectionCode, String exceededLimit) {}

  public static final class ReadFailure extends IllegalArgumentException {
    private final String code;
    private final String exceededLimit;
    private final boolean layerFailure;

    private ReadFailure(String code, String exceededLimit, boolean layerFailure) {
      super(code);
      this.code = code;
      this.exceededLimit = exceededLimit;
      this.layerFailure = layerFailure;
    }

    public String code() { return code; }
    public String exceededLimit() { return exceededLimit; }
    public boolean isClassificationFailure() {
      return Set.of(METADATA, MULTIPLE, DIMENSIONS, PRIMARY_KEY, CRS).contains(code);
    }
  }

  private record Table(List<Column> columns, boolean hasHiddenColumns) {
    boolean has(String... names) {
      return Arrays.stream(names).allMatch(name -> columns.stream().anyMatch(column -> column.name().equals(name)));
    }
  }
  private record Contents(String name, Integer srsId, Extent extent) {}
  private record Declaration(String column, String type, Integer srsId, Integer z, Integer m) {}
  private record Validated(Layer layer, long featureCount) {}

  private final Budget budget;
  private final Map<String, Validated> validated = new LinkedHashMap<>();
  private Path directory;
  private Path file;
  private Connection db;
  private boolean closed;
  private Table contentsTable;

  public GeoPackageReader(byte[] bytes) {
    this(bytes, Path.of(System.getProperty("java.io.tmpdir")), new Budget());
  }

  GeoPackageReader(byte[] bytes, Path tempRoot, Budget budget) {
    this.budget = budget;
    if (bytes.length > MAX_FILE) throw limit("fileBytes", false);
    if (bytes.length < 100 || !Arrays.equals(bytes, 0, 16, SQLITE_HEADER, 0, 16)
        || ByteBuffer.wrap(bytes).getInt(68) != 0x47504b47) throw invalid();
    acquire();
    try {
      budget.reserve(bytes.length);
      createPrivateCopy(tempRoot, bytes);
      db = budget.sql(() -> open(file));
      ProgressHandler.setHandler(db, 1000, new ProgressHandler() {
        @Override protected int progress() { return budget.sqlExpired() ? 1 : 0; }
      });
      execute("PRAGMA trusted_schema=OFF");
      execute("PRAGMA query_only=ON");
      execute("PRAGMA cache_size=-2048");
      execute("PRAGMA mmap_size=0");
      requirePragma("trusted_schema", 0);
      requirePragma("query_only", 1);
      requirePragma("application_id", 0x47504b47);
      contentsTable = table(CONTENTS).filter(t -> !t.hasHiddenColumns() && t.has("table_name", "data_type"))
          .orElseThrow(GeoPackageReader::invalid);
      scan("SELECT count(*) FROM (SELECT 1 FROM main.gpkg_contents NOT INDEXED"
          + " WHERE data_type COLLATE BINARY='features' LIMIT " + (MAX_LAYERS + 1) + ")", null, r -> {
        if (r.getInt(1) > MAX_LAYERS) throw limit("featureTables", false);
      }, false);
    } catch (SQLException e) {
      closeOnFailure(sqlFailure(e, false));
    } catch (IOException e) {
      closeOnFailure(reject("GPKG_TEMP_UNAVAILABLE", false));
    } catch (RuntimeException | Error e) {
      closeOnFailure(e);
    }
  }

  static Connection open(Path file) throws SQLException {
    var properties = new Properties();
    properties.setProperty("enable_load_extension", "false");
    properties.setProperty("busy_timeout", "0");
    Connection connection = DriverManager.getConnection("jdbc:sqlite:" + file.toUri().toASCIIString()
        + "?mode=ro&immutable=1", properties);
    try {
      var sqlite = (SQLiteConnection) connection;
      sqlite.setLimit(SQLiteLimits.SQLITE_LIMIT_LENGTH, MAX_FILE);
      sqlite.setLimit(SQLiteLimits.SQLITE_LIMIT_SQL_LENGTH, 512 * 1024);
      sqlite.setLimit(SQLiteLimits.SQLITE_LIMIT_ATTACHED, 0);
      sqlite.setLimit(SQLiteLimits.SQLITE_LIMIT_VDBE_OP, 25_000);
      return connection;
    } catch (SQLException | RuntimeException e) {
      try {
        connection.close();
      } catch (SQLException cleanup) {
        e.addSuppressed(cleanup);
      }
      throw e;
    }
  }

  /** Enumerates the catalog before validation, so a rejected layer retains its position. */
  public synchronized List<LayerStatus> catalog() {
    checkOpen();
    var result = new ArrayList<LayerStatus>();
    for (var entry : contents(null)) {
      String unitRef = "layer:" + result.size();
      try {
        var ready = validate(entry);
        result.add(new LayerStatus(unitRef, entry.name(), ready.layer(), ready.featureCount(), entry.extent(),
            null, null));
      } catch (ReadFailure e) {
        if (!e.layerFailure) throw e;
        result.add(new LayerStatus(unitRef, entry.name(), null, null, null, e.code(), e.exceededLimit()));
      }
    }
    return List.copyOf(result);
  }

  public synchronized List<Layer> layers() {
    return catalog().stream().map(LayerStatus::layer).filter(java.util.Objects::nonNull).toList();
  }

  /** Resolves a selected layer without inspecting any sibling's metadata or data. */
  public synchronized Optional<Layer> layer(String name) {
    checkOpen();
    if (!identifier(name)) return Optional.empty();
    var cached = validated.get(name);
    if (cached != null) return Optional.of(cached.layer());
    return contents(name).stream().findFirst().map(entry -> validate(entry).layer());
  }

  private List<Contents> contents(String selected) {
    String srid = contentsTable.has("srs_id") ? numeric("srs_id", "'integer'") : "NULL";
    String extent = contentsTable.has("min_x", "min_y", "max_x", "max_y")
        ? String.join(",", List.of("min_x", "min_y", "max_x", "max_y").stream()
            .map(column -> numeric(column, "'integer','real'")).toList()) : "NULL,NULL,NULL,NULL";
    String selectedFilter = selected == null ? "" : " AND table_name COLLATE BINARY=?";
    int limit = selected == null ? MAX_LAYERS + 1 : 2;
    var entries = new TreeMap<byte[], Contents>(Arrays::compareUnsigned);
    var names = new HashSet<String>();
    String nameBytes = "CAST(table_name AS BLOB)";
    String nameLength = "length(" + nameBytes + ")";
    scan("SELECT CASE WHEN typeof(table_name)='text' THEN table_name END,"
        + srid + "," + extent + "," + nameLength
        + ",CASE WHEN " + nameLength + "<=" + MAX_METADATA_TEXT_BYTES + " THEN " + nameBytes + " END"
        + " FROM main.gpkg_contents NOT INDEXED WHERE data_type COLLATE BINARY='features'"
        + selectedFilter + " LIMIT " + limit, selected, r -> {
      if (entries.size() == MAX_LAYERS) throw limit("featureTables", false);
      String name = text(r, 1, 7);
      if (name == null || !names.add(name)) throw invalid();
      // Use SQLite's encoded bytes to preserve COLLATE BINARY layer ordinals.
      entries.put(r.getBytes(8), new Contents(name, integer(r, 2), extent(r)));
    }, false);
    return List.copyOf(entries.values());
  }

  private Validated validate(Contents entry) {
    var cached = validated.get(entry.name());
    if (cached != null) return cached;
    var physical = table(entry.name()).orElseThrow(() -> reject(METADATA));
    var metadata = table(GEOMETRY_COLUMNS)
        .filter(t -> !t.hasHiddenColumns() && t.has("table_name", "column_name", "geometry_type_name", "z", "m"))
        .orElseThrow(() -> reject(METADATA));
    var declarations = declarations(entry.name(), metadata.has("srs_id"));
    if (declarations.isEmpty() || declarations.stream().anyMatch(d -> d.column() == null || d.type() == null
        || d.type().isBlank() || d.z() == null || d.m() == null || !physical.has(d.column()))) {
      throw reject(METADATA);
    }
    if (declarations.size() > 1) throw reject(MULTIPLE);
    var declaration = declarations.getFirst();
    if (declaration.z() != 0 || declaration.m() != 0) throw reject(DIMENSIONS);
    if (physical.hasHiddenColumns()) throw reject(INVALID);

    // Inspection is allocation-light and precedes the PK and CRS checks even for a bad schema.
    String type = declaration.type().toUpperCase(Locale.ROOT);
    var geometry = inspectGeometries(entry.name(), declaration, type);
    var keys = physical.columns().stream().filter(Column::primaryKey).toList();
    if (keys.size() != 1 || !"INTEGER".equalsIgnoreCase(keys.getFirst().type())) throw reject(PRIMARY_KEY);
    if (entry.srsId() == null || !entry.srsId().equals(declaration.srsId()) || geometry.sridMismatch) {
      throw reject(CRS);
    }
    int epsg = epsg(entry.srsId());
    if (geometry.failure != null) throw geometry.failure;
    if (GEOMETRY_TYPES.stream().noneMatch(t -> t.toUpperCase(Locale.ROOT).equals(type))) throw reject(INVALID);

    var ready = new Validated(new Layer(entry.name(), declaration.column(), type, entry.srsId(),
        "EPSG:" + epsg, physical.columns(), keys.getFirst().name()), geometry.count);
    validated.put(entry.name(), ready);
    return ready;
  }

  private List<Declaration> declarations(String layerName, boolean hasSrid) {
    var result = new ArrayList<Declaration>(2);
    scan("SELECT CASE WHEN typeof(column_name)='text' THEN column_name END,"
        + "CASE WHEN typeof(geometry_type_name)='text' THEN geometry_type_name END,"
        + (hasSrid ? numeric("srs_id", "'integer'") : "NULL")
        + "," + numeric("z", "'integer'") + "," + numeric("m", "'integer'")
        + ",length(CAST(column_name AS BLOB)),length(CAST(geometry_type_name AS BLOB))"
        + " FROM main.gpkg_geometry_columns NOT INDEXED WHERE table_name COLLATE BINARY=?", layerName, r -> {
      var declaration = new Declaration(text(r, 1, 6), text(r, 2, 7), integer(r, 3), integer(r, 4), integer(r, 5));
      if (result.size() == MAX_COLUMNS) throw limit("geometryDeclarations", true);
      result.add(declaration);
    }, true);
    return result;
  }

  private int epsg(int srid) {
    if (table(SRS).filter(t -> !t.hasHiddenColumns() && t.has("srs_id", "organization", "organization_coordsys_id"))
        .isEmpty()) throw reject(CRS);
    int[] value = {0};
    int[] rows = {0};
    scan("SELECT CASE WHEN organization COLLATE NOCASE='EPSG' AND typeof(organization_coordsys_id)='integer'"
        + " AND organization_coordsys_id BETWEEN 1 AND 999999 THEN organization_coordsys_id END"
        + " FROM main.gpkg_spatial_ref_sys NOT INDEXED WHERE typeof(srs_id)='integer' AND srs_id="
        + srid + " LIMIT 2", null, r -> {
      rows[0]++;
      value[0] = r.getInt(1);
    }, true);
    if (rows[0] != 1 || value[0] == 0) throw reject(CRS);
    return value[0];
  }

  private static final class Inspection {
    long count;
    boolean sridMismatch;
    ReadFailure failure;
  }

  private Inspection inspectGeometries(String table, Declaration declaration, String type) {
    var result = new Inspection();
    String geometry = quote(declaration.column());
    scan("SELECT typeof(" + geometry + "),length(" + geometry + ")," + geometry
        + " FROM main." + quote(table) + " NOT INDEXED LIMIT " + (MAX_ROWS + 1), null, r -> {
      if (++result.count > MAX_ROWS) throw limit("features", true);
      budget.reserve(256);
      Decoder decoder = null;
      try {
        decoder = new Decoder(blob(r, 1, 2, 3), budget, false);
        decoder.decode();
        requireType(type, decoder.rootType);
      } catch (ReadFailure e) {
        if (!e.layerFailure || e.code().equals(DIMENSIONS)) throw e;
        if (result.failure == null) result.failure = e;
      } finally {
        if (decoder != null && decoder.hasSrsId && declaration.srsId() != null) {
          result.sridMismatch |= decoder.srsId != declaration.srsId();
        }
      }
    }, true);
    return result;
  }

  public synchronized List<Map<String, Object>> features(Layer layer, int maxRows, int maxCellChars) {
    checkOpen();
    if (maxRows < 1 || maxRows > MAX_ROWS || maxCellChars < 1 || maxCellChars > MIB
        || layer == null || layer(layer.name()).filter(layer::equals).isEmpty()) throw invalid();
    if (validated.get(layer.name()).featureCount() > maxRows) throw limit("features", true);

    var projection = new ArrayList<String>();
    for (var column : layer.columns()) {
      budget.reserve(1024L + 24L * column.name().length());
      String name = quote(column.name());
      projection.add("typeof(" + name + "),length(CAST(" + name + " AS BLOB))," + name);
    }
    // Ordering after the row checks keeps wide projections out of SQLite's native sorter.
    var rows = new TreeMap<Long, Map<String, Object>>();
    scan("SELECT " + String.join(",", projection) + " FROM main." + quote(layer.name())
        + " NOT INDEXED LIMIT " + (maxRows + 1), null, r -> {
      if (rows.size() == maxRows) throw limit("features", true);
      budget.reserve(256L + 80L * layer.columns().size());
      var values = new LinkedHashMap<String, Object>();
      int index = 1;
      for (var column : layer.columns()) {
        Object value;
        if (column.name().equals(layer.geometryColumn())) {
          var decoder = new Decoder(blob(r, index, index + 1, index + 2), budget, true);
          var geo = decoder.decode();
          if (decoder.srsId != layer.srsId()) throw reject(CRS);
          requireType(layer.geometryType(), decoder.rootType);
          value = Map.of("crs", layer.crs(), "geoJson", geo);
        } else {
          value = attribute(r, index, maxCellChars);
        }
        if (column.primaryKey() && !(value instanceof Integer || value instanceof Long)) throw reject(PRIMARY_KEY);
        values.put(column.name(), value);
        index += 3;
      }
      long key = ((Number) values.get(layer.primaryKey())).longValue();
      if (rows.putIfAbsent(key, Collections.unmodifiableMap(values)) != null) throw reject(PRIMARY_KEY);
    }, true);
    return List.copyOf(rows.values());
  }

  private Object attribute(ResultSet r, int index, int maxCellChars) throws SQLException {
    return switch (r.getString(index)) {
      case "null" -> null;
      case "integer" -> r.getObject(index + 2);
      case "real" -> {
        double value = r.getDouble(index + 2);
        if (!Double.isFinite(value)) throw reject(INVALID);
        yield value;
      }
      case "text" -> {
        long length = r.getLong(index + 1);
        if (length > 4L * maxCellChars) throw limit("cellChars", true);
        budget.reserve(96L + length * 8);
        String value = r.getString(index + 2);
        if (value.length() > maxCellChars) throw limit("cellChars", true);
        yield value;
      }
      default -> throw reject(INVALID);
    };
  }

  private byte[] blob(ResultSet r, int type, int length, int value) throws SQLException {
    if (!"blob".equals(r.getString(type))) throw reject(INVALID);
    long bytes = r.getLong(length);
    if (bytes > MIB) throw limit("geometryBytes", true);
    if (bytes < 13) throw reject(INVALID);
    budget.reserve(128 + 2 * bytes);
    return r.getBytes(value);
  }

  private static Integer integer(ResultSet r, int column) throws SQLException {
    long value = r.getLong(column);
    return r.wasNull() || value < Integer.MIN_VALUE || value > Integer.MAX_VALUE ? null : (int) value;
  }

  private static String numeric(String column, String storageTypes) {
    return "CASE WHEN typeof(" + column + ") IN (" + storageTypes + ") THEN " + column + " END";
  }

  private static Extent extent(ResultSet r) throws SQLException {
    double[] box = new double[4];
    for (int i = 0; i < box.length; i++) {
      box[i] = r.getDouble(i + 3);
      if (r.wasNull() || !Double.isFinite(box[i])) return null;
    }
    return new Extent(box[0], box[1], box[2], box[3]);
  }

  private String text(ResultSet r, int index, int lengthIndex) throws SQLException {
    long length = r.getLong(lengthIndex);
    if (length > MAX_METADATA_TEXT_BYTES) throw limit("metadataTextBytes", true);
    budget.reserve(96 + 8 * length);
    return r.getString(index);
  }

  private Optional<Table> table(String name) {
    if (!identifier(name) || name.toLowerCase(Locale.ROOT).startsWith("sqlite_")) return Optional.empty();
    boolean[] found = {false};
    scan("SELECT 1 FROM pragma_table_list(?) WHERE schema='main' AND name=?1 AND type='table'", name,
        r -> found[0] = true, true);
    if (!found[0]) return Optional.empty();
    var columns = new TreeMap<Integer, Column>();
    boolean[] hidden = {false};
    scan("SELECT name,type,\"notnull\",pk,hidden,length(CAST(name AS BLOB)),length(CAST(type AS BLOB)),cid"
        + " FROM pragma_table_xinfo(?,'main') LIMIT " + (MAX_COLUMNS + 1), name, r -> {
      if (columns.size() == MAX_COLUMNS) throw limit("columns", true);
      budget.reserve(96);
      String column = text(r, 1, 6);
      if (!identifier(column)) throw reject(INVALID);
      int pk = r.getInt(4);
      hidden[0] |= r.getInt(5) != 0;
      columns.put(r.getInt(8), new Column(column, text(r, 2, 7), r.getInt(3) == 0 && pk == 0, pk > 0));
    }, true);
    return Optional.of(new Table(List.copyOf(columns.values()), hidden[0]));
  }

  private static boolean identifier(String name) {
    return name != null && !name.isBlank() && name.length() <= 256 && name.indexOf('\0') < 0;
  }

  private static String quote(String name) {
    if (!identifier(name)) throw reject(INVALID);
    return "\"" + name.replace("\"", "\"\"") + "\"";
  }

  @FunctionalInterface private interface Row { void read(ResultSet r) throws SQLException; }
  @FunctionalInterface private interface Sql<T> { T run() throws SQLException; }

  private void scan(String sql, String parameter, Row row, boolean layerFailure) {
    try (PreparedStatement statement = budget.sql(() -> db.prepareStatement(sql))) {
      if (parameter != null) statement.setString(1, parameter);
      try (var result = budget.sql(statement::executeQuery)) {
        while (budget.sql(result::next)) {
          budget.checkSql();
          row.read(result);
        }
        budget.checkSql();
      }
    } catch (SQLException e) {
      throw sqlFailure(e, layerFailure);
    }
  }

  private void execute(String sql) throws SQLException {
    try (var statement = db.createStatement()) {
      budget.sql(() -> statement.execute(sql));
      budget.checkSql();
    }
  }

  private void requirePragma(String pragma, int expected) {
    boolean[] seen = {false};
    scan("PRAGMA " + pragma, null, r -> seen[0] = r.getInt(1) == expected, false);
    if (!seen[0]) throw invalid();
  }

  private ReadFailure sqlFailure(SQLException e, boolean layerFailure) {
    if (Thread.currentThread().isInterrupted()) return reject("GPKG_CANCELLED", false);
    if (budget.expired()) return limit("operationTime", false);
    if (budget.sqlExpired()) return limit("sqliteTime", false);
    // SQLITE_INTERRUPT, SQLITE_NOMEM and SQLITE_TOOBIG stop the entire operation.
    return switch (e.getErrorCode() & 0xff) {
      case 9 -> limit("sqliteTime", false);
      case 7 -> limit("memoryBytes", false);
      case 18 -> limit("sqliteValueBytes", false);
      default -> reject(INVALID, layerFailure);
    };
  }

  public static Map<String, Object> geometry(byte[] bytes, int srsId) {
    return geometry(bytes, srsId, new Budget());
  }

  static Map<String, Object> geometry(byte[] bytes, int srsId, Budget budget) {
    if (bytes.length > MIB) throw limit("geometryBytes", true);
    acquire();
    try {
      budget.reserve(bytes.length);
      var decoder = new Decoder(bytes, budget, true);
      var decoded = decoder.decode();
      if (decoder.srsId != srsId) throw reject(CRS);
      return decoded;
    } finally {
      READERS.release();
    }
  }

  private static void requireType(String declared, int type) {
    if (!declared.equals("GEOMETRY") && !declared.equalsIgnoreCase(GEOMETRY_TYPES.get(type))) throw reject(INVALID);
  }

  private static final class Decoder {
    final ByteBuffer input;
    final Budget budget;
    final boolean materialize;
    int remaining = MAX_ELEMENTS;
    int rootType;
    int srsId;
    boolean hasSrsId;

    Decoder(byte[] bytes, Budget budget, boolean materialize) {
      if (bytes.length > MIB) throw limit("geometryBytes", true);
      if (bytes.length < 13) throw reject(INVALID);
      budget.check();
      this.input = ByteBuffer.wrap(bytes);
      this.budget = budget;
      this.materialize = materialize;
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> decode() {
      try {
        if (input.get() != 'G' || input.get() != 'P' || input.get() != 0) throw reject(INVALID);
        int flags = Byte.toUnsignedInt(input.get());
        int envelope = flags >> 1 & 7;
        if ((flags & 0xe0) != 0 || envelope > 4) throw reject(INVALID);
        if (envelope >= 2) throw reject(DIMENSIONS);
        if ((flags & 0x10) != 0) throw reject(INVALID);
        input.order((flags & 1) == 1 ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN);
        srsId = input.getInt();
        hasSrsId = true;
        if (envelope == 1) {
          for (int i = 0; i < 4; i++) finite(input.getDouble());
        }
        var geometry = (Map<String, Object>) wkb(1, 0, true);
        if (input.hasRemaining()) throw reject(INVALID);
        budget.check();
        return geometry;
      } catch (BufferUnderflowException e) {
        throw reject(INVALID);
      }
    }

    private Object wkb(int depth, int expected, boolean wrap) {
      budget.check();
      if (depth > MAX_DEPTH) throw limit("geometryDepth", true);
      consume(1);
      int order = Byte.toUnsignedInt(input.get());
      if (order > 1) throw reject(INVALID);
      input.order(order == 1 ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN);
      int type = input.getInt();
      if ((type & 0xc0000000) != 0 || type / 1000 >= 1 && type / 1000 <= 3 && type % 1000 >= 1
          && type % 1000 <= 7) throw reject(DIMENSIONS);
      if (type < 1 || type > 7 || expected != 0 && expected != type) throw reject(INVALID);
      if (depth == 1) rootType = type;
      Object payload = switch (type) {
        case 1 -> {
          consume(1);
          double x = finite(input.getDouble());
          double y = finite(input.getDouble());
          if (materialize) budget.reserve(96);
          yield materialize ? List.of(x, y) : null;
        }
        case 2 -> positions(false);
        case 3 -> children(count(1, 4), 0, depth, true);
        default -> children(count(1, 5), type == 7 ? 0 : type - 3, depth, false);
      };
      if (!materialize || !wrap) return payload;
      budget.reserve(128);
      return Map.of("type", GEOMETRY_TYPES.get(type), type == 7 ? "geometries" : "coordinates", payload);
    }

    private List<Object> children(int count, int expected, int depth, boolean rings) {
      List<Object> items = list(count);
      for (int i = 0; i < count; i++) {
        Object child = rings ? positions(true) : wkb(depth + 1, expected, expected == 0);
        if (materialize) items.add(child);
      }
      return items;
    }

    private List<Object> positions(boolean ring) {
      budget.check();
      if (ring) consume(1);
      int count = count(ring ? 4 : 2, 16);
      consume(count);
      if (materialize) budget.reserve(count * 96L);
      List<Object> items = list(count);
      double firstX = 0;
      double firstY = 0;
      for (int i = 0; i < count; i++) {
        budget.check();
        double x = finite(input.getDouble());
        double y = finite(input.getDouble());
        if (ring && i == 0) {
          firstX = x;
          firstY = y;
        }
        if (ring && i == count - 1 && (x != firstX || y != firstY)) throw reject(INVALID);
        if (materialize) items.add(List.of(x, y));
      }
      return items;
    }

    private List<Object> list(int count) {
      if (!materialize) return null;
      budget.reserve(64L + count * 8L);
      return new ArrayList<>(count);
    }

    private int count(int minimum, int minimumBytes) {
      long count = Integer.toUnsignedLong(input.getInt());
      if (count > remaining) throw limit("geometryElements", true);
      if (count < minimum || count > input.remaining() / minimumBytes) throw reject(INVALID);
      return (int) count;
    }

    private void consume(int count) {
      remaining -= count;
      if (remaining < 0) throw limit("geometryElements", true);
    }

    private static double finite(double value) {
      if (!Double.isFinite(value)) throw reject(INVALID);
      return value;
    }
  }

  static final class Budget {
    private static final long SQL_TIME = Duration.ofSeconds(5).toNanos();
    private static final long JVM_HEADROOM = 8L * MIB;

    private final LongSupplier clock;
    private final long started;
    private final long totalTime;
    private long availableBytes;
    private long sqlRemaining = SQL_TIME;
    private long sqlStarted;
    private boolean inSql;

    Budget() {
      this(System::nanoTime, Duration.ofSeconds(15).toNanos(), 64L * MIB);
    }

    Budget(LongSupplier clock, long timeNanos, long bytes) {
      this.clock = clock;
      this.started = clock.getAsLong();
      this.totalTime = timeNanos;
      this.availableBytes = bytes;
    }

    void check() {
      if (Thread.currentThread().isInterrupted()) throw reject("GPKG_CANCELLED", false);
      if (expired()) throw limit("operationTime", false);
    }

    void reserve(long bytes) {
      check();
      Runtime runtime = Runtime.getRuntime();
      long availableHeap = runtime.maxMemory() - (runtime.totalMemory() - runtime.freeMemory());
      if (bytes > availableBytes || bytes + JVM_HEADROOM > availableHeap) throw limit("memoryBytes", false);
      availableBytes -= bytes;
    }

    boolean expired() { return clock.getAsLong() - started >= totalTime; }

    boolean sqlExpired() {
      return sqlRemaining <= 0 || inSql && clock.getAsLong() - sqlStarted >= sqlRemaining
          || expired() || Thread.currentThread().isInterrupted();
    }

    void checkSql() {
      check();
      if (sqlRemaining <= 0) throw limit("sqliteTime", false);
    }

    <T> T sql(Sql<T> operation) throws SQLException {
      checkSql();
      sqlStarted = clock.getAsLong();
      inSql = true;
      T result;
      try {
        result = operation.run();
      } finally {
        sqlRemaining -= clock.getAsLong() - sqlStarted;
        inSql = false;
      }
      // The caller owns any JDBC handle returned even when the deadline expired in this call.
      return result;
    }
  }

  private void createPrivateCopy(Path root, byte[] bytes) throws IOException {
    var views = root.getFileSystem().supportedFileAttributeViews();
    if (views.contains("posix")) {
      var directoryMode = PosixFilePermissions.fromString("rwx------");
      var fileMode = PosixFilePermissions.fromString("rw-------");
      directory = Files.createTempDirectory(root, "ouf-gpkg-", PosixFilePermissions.asFileAttribute(directoryMode));
      if (!Files.getPosixFilePermissions(directory).equals(directoryMode)) throw new IOException();
      file = Files.createFile(directory.resolve("source.gpkg"), PosixFilePermissions.asFileAttribute(fileMode));
      if (!Files.getPosixFilePermissions(file).equals(fileMode)
          || !Files.getOwner(directory).equals(Files.getOwner(file))) throw new IOException();
    } else if (views.contains("acl")) {
      var owner = newFileOwner(root);
      var acl = List.of(AclEntry.newBuilder().setType(AclEntryType.ALLOW).setPrincipal(owner)
          .setPermissions(EnumSet.allOf(AclEntryPermission.class)).build());
      var attribute = new FileAttribute<List<AclEntry>>() {
        @Override public String name() { return "acl:acl"; }
        @Override public List<AclEntry> value() { return acl; }
      };
      directory = Files.createTempDirectory(root, "ouf-gpkg-", attribute);
      verifyAcl(directory, acl);
      file = Files.createFile(directory.resolve("source.gpkg"), attribute);
      verifyAcl(file, acl);
    } else {
      throw new IOException();
    }
    Files.write(file, bytes, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
    budget.check();
  }

  private static UserPrincipal newFileOwner(Path root) throws IOException {
    // The JVM user.name can differ from the effective Windows token.
    Path empty = Files.createTempFile(root, "ouf-gpkg-owner-", ".tmp");
    try {
      return Files.getOwner(empty, LinkOption.NOFOLLOW_LINKS);
    } finally {
      Files.delete(empty);
    }
  }

  private static void verifyAcl(Path path, List<AclEntry> expected) throws IOException {
    var acl = Files.getFileAttributeView(path, AclFileAttributeView.class);
    if (acl == null || !acl.getOwner().equals(expected.getFirst().principal()) || !acl.getAcl().equals(expected)) {
      throw new IOException();
    }
  }

  private void checkOpen() {
    if (closed) throw new IllegalStateException("GPKG_READER_CLOSED");
    budget.check();
  }

  private static void acquire() {
    if (!READERS.tryAcquire()) throw limit("concurrentReads", false);
  }

  @Override public synchronized void close() {
    if (closed) return;
    closed = true;
    try {
      try {
        if (db != null) db.close();
      } finally {
        try {
          if (file != null) Files.deleteIfExists(file);
        } finally {
          if (directory != null) Files.deleteIfExists(directory);
        }
      }
    } catch (IOException | SQLException e) {
      throw new IllegalStateException("GPKG_TEMP_CLEANUP_FAILED");
    } finally {
      validated.clear();
      READERS.release();
    }
  }

  private void closeOnFailure(Throwable failure) {
    try {
      close();
    } catch (RuntimeException cleanup) {
      failure.addSuppressed(cleanup);
    }
    if (failure instanceof Error error) throw error;
    throw (RuntimeException) failure;
  }

  private static ReadFailure reject(String code) { return reject(code, true); }
  private static ReadFailure reject(String code, boolean layer) { return new ReadFailure(code, null, layer); }
  private static ReadFailure invalid() { return reject(INVALID, false); }
  private static ReadFailure limit(String name, boolean layer) {
    return new ReadFailure("GPKG_LIMIT_EXCEEDED", name, layer);
  }
}
