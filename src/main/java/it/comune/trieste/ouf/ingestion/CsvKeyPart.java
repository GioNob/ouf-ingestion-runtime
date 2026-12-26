package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.math.*;
import java.text.Normalizer;
import java.time.*;
import java.time.format.*;
import java.util.*;
import java.util.regex.Pattern;

/**
 * The value that a cell gives to a key. Two cells are the same part of a key when the reader of their column
 * gives the same value, as in UDP (LotGraph.parts, LotValues.lotScalar) and in Semantic (RowModelValues.keyPart).
 */
final class CsvKeyPart {
  private CsvKeyPart() {}

  private static final Pattern WHOLE=Pattern.compile("[+-]?[0-9]+");
  private static final Pattern GROUPED=Pattern.compile("[+-]?[0-9]{1,3}(?:\\.[0-9]{3})*+");
  private static final Map<String,Pattern> DECIMALS=Map.of(
      "DECIMAL_DOT_V1",Pattern.compile("[+-]?[0-9]+(?:\\.[0-9]+)?"),
      "DECIMAL_COMMA_V1",Pattern.compile("[+-]?[0-9]+(?:,[0-9]+)?"),
      "DECIMAL_GROUP_DOT_COMMA_V1",Pattern.compile(GROUPED+"(?:,[0-9]+)?"),
      "DECIMAL_GROUP_COMMA_DOT_V1",Pattern.compile("[+-]?[0-9]{1,3}(?:,[0-9]{3})*+(?:\\.[0-9]+)?"));
  private static final String MINUTES="[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}";
  private static final Pattern LOCAL=Pattern.compile(MINUTES+"(?::[0-9]{2})?");
  private static final Pattern OFFSET=Pattern.compile(MINUTES.replace("[T ]","T")
      +"(?::[0-9]{2}(?:\\.[0-9]{1,9})?)?(?:Z|[+-][0-9]{2}:[0-9]{2})");
  private static final DateTimeFormatter DMY=strict("dd/MM/uuuu"), DMY_DASH=strict("dd-MM-uuuu");
  private static final ZoneId ROME=ZoneId.of("Europe/Rome");

  private static DateTimeFormatter strict(String pattern) {
    return DateTimeFormatter.ofPattern(pattern,Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);
  }

  static boolean blank(JsonNode cell) {
    return cell==null || !cell.isTextual() || CellWhitespace.trim(cell.textValue()).isEmpty();
  }

  /** A failed conversion is not an identity. A value map uses the source code. */
  static Object of(JsonNode cell,String reader,boolean versioned) {
    String text=CellWhitespace.trim(cell.textValue());
    if(!versioned && ("IDENTITY".equals(reader) || "VALUE_MAP_V1".equals(reader) || "VALUE_MAP_V2".equals(reader)))
      return text;
    try { return read(text,reader); }
    catch (DateTimeException | NumberFormatException unreadable) { return null; }
  }

  static String type(String reader){
    return switch(reader){
      case "IDENTITY","TEXT_NFC_TRIM_V1","VALUE_MAP_V1","VALUE_MAP_V2" -> "TEXT";
      case "INTEGER_V1","INTEGER_GROUP_DOT_V1","DECIMAL_DOT_V1","DECIMAL_COMMA_V1",
          "DECIMAL_GROUP_DOT_COMMA_V1","DECIMAL_GROUP_COMMA_DOT_V1" -> "NUMBER";
      case "BOOLEAN_IT_V1" -> "BOOLEAN";
      case "DATE_ISO_V1","DATE_DMY_V1","DATE_DMY_DASH_V1" -> "DATE";
      case "DATETIME_ISO_OFFSET_V1","DATETIME_LOCAL_ROME_V1" -> "INSTANT";
      default -> throw new IllegalArgumentException("TARGET_VALUES_INVALID");
    };
  }

  /**
   * What UDP keeps of a cell that is not part of a key, or null when it keeps nothing. Unlike a key, plain text stays
   * as it is written, spaces included. The text is comparable only with other cells of the same column.
   */
  static String published(JsonNode cell,String reader,JsonNode transformations) {
    if (blank(cell)) return null;
    String text=cell.textValue();
    if (transformations.isArray()) text=LotCells.transform(CellWhitespace.trim(text),transformations);
    if ("IDENTITY".equals(reader)) return text;
    var value=of(TextNode.valueOf(text),reader,false);
    return value==null?null:value.toString();
  }

  record Part(String type,Object value) implements Comparable<Part> {
    @SuppressWarnings("unchecked")
    public int compareTo(Part other) {
      int tag=type.compareTo(other.type);
      return tag!=0?tag:((Comparable<Object>)value).compareTo(other.value);
    }
  }

  /** HashMap can order a collision bucket even when every key has the same hash. */
  record Tuple(List<Part> parts) implements Comparable<Tuple> {
    public int compareTo(Tuple other) {
      int width=Integer.compare(parts.size(),other.parts.size());
      if (width!=0) return width;
      for (int i=0;i<parts.size();i++) {
        int cmp=parts.get(i).compareTo(other.parts.get(i));
        if (cmp!=0) return cmp;
      }
      return 0;
    }

    Tuple without(int position) {
      var rest=new ArrayList<>(parts);
      rest.remove(position);
      return new Tuple(rest);
    }
  }

  private static Object read(String text,String reader) {
    return switch (reader) {
      case "IDENTITY","VALUE_MAP_V1","VALUE_MAP_V2","TEXT_NFC_TRIM_V1" -> Normalizer.normalize(text,Normalizer.Form.NFC);
      case "INTEGER_V1" -> WHOLE.matcher(text).matches()?new BigInteger(text).toString():null;
      case "INTEGER_GROUP_DOT_V1" -> GROUPED.matcher(text).matches()?new BigInteger(text.replace(".","")).toString():null;
      case "DECIMAL_DOT_V1","DECIMAL_COMMA_V1","DECIMAL_GROUP_DOT_COMMA_V1","DECIMAL_GROUP_COMMA_DOT_V1" -> decimal(text,reader);
      case "BOOLEAN_IT_V1" -> switch (text.toLowerCase(Locale.ROOT)) {
        case "sì","si","s","vero","v","true","1" -> true;
        case "no","n","falso","f","false","0" -> false;
        default -> null;
      };
      case "DATE_ISO_V1","DATE_DMY_V1","DATE_DMY_DASH_V1" -> {
        if (text.length()!=10) yield null;
        var date=LocalDate.parse(text,switch (reader) {
          case "DATE_DMY_V1" -> DMY;
          case "DATE_DMY_DASH_V1" -> DMY_DASH;
          default -> DateTimeFormatter.ISO_LOCAL_DATE;
        });
        yield date.getYear()<1 && !"DATE_DMY_DASH_V1".equals(reader)?null:date.toString();
      }
      case "DATETIME_ISO_OFFSET_V1" -> OFFSET.matcher(text).matches()?OffsetDateTime.parse(text).toInstant().toString():null;
      case "DATETIME_LOCAL_ROME_V1" -> {
        if (!LOCAL.matcher(text).matches()) yield null;
        var local=LocalDateTime.parse(text.replace(' ','T'));
        var offsets=ROME.getRules().getValidOffsets(local);
        yield offsets.size()==1?local.toInstant(offsets.getFirst()).toString():null;
      }
      default -> null;
    };
  }

  private static String decimal(String text,String reader) {
    boolean grouped=reader.startsWith("DECIMAL_GROUP_");
    if (!grouped && text.length()>256 || !DECIMALS.get(reader).matcher(text).matches()) return null;
    if (grouped) text=text.replace("DECIMAL_GROUP_DOT_COMMA_V1".equals(reader)?".":",","");
    var number=new BigDecimal(text.replace(',','.')).stripTrailingZeros();
    return number.scale()>18 || number.precision()+Math.max(0,-number.scale())>38?null:number.toPlainString();
  }
}
