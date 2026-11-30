package it.comune.trieste.ouf.ingestion;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.regex.Pattern;

/** The only source of provenance rules is the immutable publication. */
final class RowProvenance {
  private static final Pattern CREDENTIAL=Pattern.compile(
    "(?i)(?:^|[^a-z0-9])(?:[a-z0-9_-]*(?:token|secret|password|passwd|credential|signature)"
      +"|authorization|bearer|api[_-]?key|sig)(?:[=/:\\s]|$)"
      +"|eyJ[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+");
  private RowProvenance() {}

  static Map<String,Object> render(ExecutionBundle bundle,Map<String,Object> row){
    if(!(bundle.configuration().get("publishedBundle") instanceof Map<?,?> publication)
        || !publication.containsKey("provenanceMappings"))return Map.of();
    if(!(publication.get("provenanceMappings") instanceof Map<?,?> rules)
        || !rules.keySet().equals(Set.of("version","mappings")) || !Integer.valueOf(1).equals(rules.get("version"))
        || !(rules.get("mappings") instanceof List<?> mappings) || mappings.size()>2)throw invalid();
    var evidence=new LinkedHashMap<String,Object>();
    var types=new HashSet<String>();
    for(var mapping:mappings){
      if(!(mapping instanceof Map<?,?> rule) || !rule.keySet().equals(Set.of("sourceField","type","target"))
          || !"ROW".equals(rule.get("target")) || !(rule.get("type") instanceof String type) || !types.add(type)
          || !(rule.get("sourceField") instanceof String field) || field.isBlank() || field.length()>256
          || field.chars().anyMatch(Character::isISOControl))throw invalid();
      String key=switch(type){
        case "SOURCE_URL" -> "sourceUrl";
        case "CONSULTED_ON" -> "consultedOn";
        default -> throw invalid();
      };
      Object value=row.get(field);
      if(value==null || value instanceof String text && text.isBlank())continue;
      if(!(value instanceof String text))throw invalid();
      if("sourceUrl".equals(key))validateUrl(text);else validateDate(text);
      evidence.put(key,Map.of("value",text,"sourceField",field));
    }
    return evidence.isEmpty()?Map.of():Map.of("version",1,"row",evidence);
  }

  private static void validateUrl(String value){
    if(value.length()>2048)throw invalid();
    try{
      URI url=URI.create(value);
      if(!Set.of("http","https").contains(Objects.toString(url.getScheme(),"").toLowerCase(Locale.ROOT))
          || url.getHost()==null || url.getRawUserInfo()!=null)throw invalid();
      String decoded=value;
      for(int depth=0;depth<4;depth++){
        if(decoded.chars().anyMatch(Character::isISOControl) || CREDENTIAL.matcher(decoded).find())throw invalid();
        if(!decoded.contains("%"))return;
        decoded=URLDecoder.decode(decoded,StandardCharsets.UTF_8);
      }
      throw invalid();
    }catch(IllegalArgumentException malformed){throw invalid();}
  }

  private static void validateDate(String value){
    if(!value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}"))throw invalid();
    try{LocalDate.parse(value);}catch(DateTimeParseException malformed){throw invalid();}
  }

  private static IllegalArgumentException invalid(){return new IllegalArgumentException("ING_PROPERTY_PROVENANCE_INVALID");}
}
