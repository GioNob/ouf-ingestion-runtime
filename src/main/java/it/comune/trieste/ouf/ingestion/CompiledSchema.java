package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.fasterxml.jackson.databind.node.TextNode;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * A schema document whose rules are read once and then shared by all threads. The document must not change afterwards.
 *
 * <p>Each schema becomes the list of the checks that it really asks for, in the order that decides which violation is
 * reported. A valid value costs no path: a violation starts at the value that caused it and collects the steps while
 * it returns to the root. A reference is followed when a value first reaches it, so recursive schemas are finite.
 */
final class CompiledSchema {
  /** Which keywords a family of contracts uses. The others are ignored, as they were when it was frozen. */
  enum Dialect {
    BASE, EXTENDED, CODELIST;
    boolean extended(){return this!=BASE;}
  }
  /** Another document, by the name written in a reference. */
  @FunctionalInterface interface Documents{CompiledSchema open(String reference) throws IOException;}
  /** The path is relative to the value of the rule that returns it. */
  record Violation(boolean unavailable,String path) {
    private static final Violation HERE=new Violation(false,""),UNAVAILABLE=new Violation(true,"");
    private Violation under(String step){return new Violation(unavailable,step+path);}
  }

  private final JsonNode root;
  private final Dialect dialect;
  private final Documents documents;
  private final Map<String,Rule> references=new ConcurrentHashMap<>();
  private final Map<String,Rule> definitions=new ConcurrentHashMap<>();
  private volatile Rule whole;

  CompiledSchema(JsonNode root,Dialect dialect,Documents documents){
    this.root=root;
    this.dialect=dialect;
    this.documents=documents;
  }

  /** Null for a valid value. */
  Violation validate(JsonNode value){return whole().test(value,true);}
  Violation validate(String definition,JsonNode value){
    var rule=definitions.get(definition);
    if(rule==null){
      rule=compile(root.required("$defs").required(definition));
      definitions.put(definition,rule);
    }
    return rule.test(value,true);
  }

  private Rule whole(){
    var rule=whole;
    if(rule==null)whole=rule=compile(root);
    return rule;
  }
  private Rule resolve(String reference){
    if(!reference.startsWith("#/")){
      try{return documents.open(reference).whole();}
      catch(IOException missing){return null;}
    }
    var rule=references.get(reference);
    if(rule==null){
      var target=root.at(JsonPointer.compile(reference.substring(1)));
      if(target.isMissingNode())return null;
      rule=compile(target);
      references.put(reference,rule);
    }
    return rule;
  }

  /** Immutable, except for the target of a reference. */
  private abstract static class Rule {
    /** Null for a valid value. Without a report the path of the violation is not written. */
    abstract Violation test(JsonNode value,boolean report);
    final boolean accepts(JsonNode value){return test(value,false)==null;}
  }

  private Rule compile(JsonNode schema){
    if(dialect.extended() && schema.isBoolean())return new Constant(schema.booleanValue());
    var checks=new ArrayList<Rule>();
    if(dialect.extended() && schema.has("not"))checks.add(new Not(compile(schema.get("not"))));
    // What is written beside a reference is ignored, and outside the extended dialects also beside oneOf.
    if(schema.has("$ref"))checks.add(new Reference(this,schema.get("$ref").asText()));
    else{
      if(schema.has("oneOf"))checks.add(new OneOf(all(schema.get("oneOf"))));
      if(!schema.has("oneOf") || dialect.extended())keywords(schema,checks);
    }
    return checks.size()==1?checks.getFirst():new All(checks.toArray(Rule[]::new));
  }
  // The JSON Pointer grammar of the contracts, whose bytes are frozen by shared digests. Java repeats a group by recursion
  // and a path of a few thousand characters exhausts the stack. Each character has one reading only, so the possessive
  // form accepts exactly the same texts without going back.
  private static final String POINTER="^(?:/(?:[^~/]|~[01])*)*$",POSSESSIVE="^(?:/(?:[^~/]|~[01])*+)*+$";
  private static Pattern pattern(String text){return Pattern.compile(POINTER.equals(text)?POSSESSIVE:text);}

  private Rule[] all(JsonNode schemas){
    var rules=new ArrayList<Rule>();
    for(var schema:schemas)rules.add(compile(schema));
    return rules.toArray(Rule[]::new);
  }
  private void keywords(JsonNode schema,List<Rule> checks){
    if(schema.has("type"))checks.add(new Type(schema.get("type")));
    if(schema.has("const"))checks.add(new Values(List.of(schema.get("const"))));
    if(schema.has("enum"))checks.add(new Values(schema.get("enum")));
    if(schema.has("minLength") || schema.has("maxLength"))checks.add(new Length(schema));
    if(schema.has("pattern"))checks.add(new Matching(pattern(schema.get("pattern").asText())));
    var format=Format.of(schema.path("format").asText());
    if(format!=null)checks.add(new Formatted(format));
    if(schema.has("minimum"))checks.add(new Limit(schema.get("minimum"),-1));
    if(dialect.extended() && schema.has("maximum"))checks.add(new Limit(schema.get("maximum"),1));
    if(Members.asked(schema,dialect))checks.add(new Members(this,schema));
    if(Items.asked(schema,dialect))checks.add(new Items(this,schema));
    if(schema.has("allOf"))checks.addAll(List.of(all(schema.get("allOf"))));
    boolean otherwise=dialect==Dialect.CODELIST && schema.has("else");
    if(otherwise || schema.has("if") && schema.has("then"))
      checks.add(new Condition(compile(schema.required("if")),schema.has("then")?compile(schema.get("then")):null,
          otherwise?compile(schema.get("else")):null));
    if(schema.has("anyOf"))checks.add(new AnyOf(all(schema.get("anyOf"))));
  }
  private static String[] texts(JsonNode items){
    var texts=new ArrayList<String>();
    for(var item:items)texts.add(item.asText());
    return texts.toArray(String[]::new);
  }

  private static final class Constant extends Rule {
    private final boolean valid;
    Constant(boolean valid){this.valid=valid;}
    @Override Violation test(JsonNode value,boolean report){return valid?null:Violation.HERE;}
  }
  private static final class All extends Rule {
    private final Rule[] rules;
    All(Rule[] rules){this.rules=rules;}
    @Override Violation test(JsonNode value,boolean report){
      for(var rule:rules){
        var wrong=rule.test(value,report);
        if(wrong!=null)return wrong;
      }
      return null;
    }
  }
  private static final class Not extends Rule {
    private final Rule rule;
    Not(Rule rule){this.rule=rule;}
    @Override Violation test(JsonNode value,boolean report){return rule.accepts(value)?Violation.HERE:null;}
  }
  private static final class OneOf extends Rule {
    private final Rule[] options;
    OneOf(Rule[] options){this.options=options;}
    @Override Violation test(JsonNode value,boolean report){
      int valid=0;
      for(var option:options)if(option.accepts(value) && ++valid>1)break;
      return valid==1?null:Violation.HERE;
    }
  }
  private static final class AnyOf extends Rule {
    private final Rule[] options;
    AnyOf(Rule[] options){this.options=options;}
    @Override Violation test(JsonNode value,boolean report){
      for(var option:options)if(option.accepts(value))return null;
      return Violation.HERE;
    }
  }
  private static final class Condition extends Rule {
    private final Rule condition,then,otherwise;
    Condition(Rule condition,Rule then,Rule otherwise){
      this.condition=condition;
      this.then=then;
      this.otherwise=otherwise;
    }
    @Override Violation test(JsonNode value,boolean report){
      var chosen=condition.accepts(value)?then:otherwise;
      return chosen==null?null:chosen.test(value,report);
    }
  }
  private static final class Reference extends Rule {
    private final CompiledSchema document;
    private final String reference;
    // Two threads can resolve it together: they find the same rule, or two equal ones.
    private volatile Rule target;
    Reference(CompiledSchema document,String reference){
      this.document=document;
      this.reference=reference;
    }
    @Override Violation test(JsonNode value,boolean report){
      var rule=target;
      if(rule==null){
        rule=document.resolve(reference);
        if(rule==null)return Violation.UNAVAILABLE;
        target=rule;
      }
      return rule.test(value,report);
    }
  }

  private static final class Type extends Rule {
    private final int kinds;
    private final boolean integer;
    Type(JsonNode type){
      int kinds=0;
      boolean integer=false;
      for(String name:type.isArray()?texts(type):new String[]{type.asText()}){
        integer|="integer".equals(name);
        var kind=switch(name){
          case "object" -> JsonNodeType.OBJECT;
          case "array" -> JsonNodeType.ARRAY;
          case "string" -> JsonNodeType.STRING;
          case "number" -> JsonNodeType.NUMBER;
          case "boolean" -> JsonNodeType.BOOLEAN;
          case "null" -> JsonNodeType.NULL;
          default -> null;
        };
        if(kind!=null)kinds|=1<<kind.ordinal();
      }
      this.kinds=kinds;
      this.integer=integer;
    }
    @Override Violation test(JsonNode value,boolean report){
      return (kinds&1<<value.getNodeType().ordinal())!=0 || integer && value.isIntegralNumber()?null:Violation.HERE;
    }
  }
  /** One of the listed values. The class of a number matters: it is the equality of the tree. */
  private static final class Values extends Rule {
    private final Set<String> texts=new HashSet<>();
    private final JsonNode[] others;
    Values(Iterable<JsonNode> values){
      var others=new ArrayList<JsonNode>();
      for(var value:values)if(value.isTextual())texts.add(value.textValue());else others.add(value);
      this.others=others.toArray(JsonNode[]::new);
    }
    @Override Violation test(JsonNode value,boolean report){
      if(value.isTextual())return texts.contains(value.textValue())?null:Violation.HERE;
      for(var other:others)if(other.equals(value))return null;
      return Violation.HERE;
    }
  }
  /** In characters, not in UTF-16 units. */
  private static final class Length extends Rule {
    private final int least,most;
    Length(JsonNode schema){
      least=schema.has("minLength")?schema.get("minLength").intValue():0;
      most=schema.has("maxLength")?schema.get("maxLength").intValue():Integer.MAX_VALUE;
    }
    @Override Violation test(JsonNode value,boolean report){
      if(!value.isTextual())return null;
      String text=value.textValue();
      int length=text.codePointCount(0,text.length());
      return length<least || length>most?Violation.HERE:null;
    }
  }
  private static final class Matching extends Rule {
    private final Pattern pattern;
    Matching(Pattern pattern){this.pattern=pattern;}
    @Override Violation test(JsonNode value,boolean report){
      return !value.isTextual() || pattern.matcher(value.textValue()).find()?null:Violation.HERE;
    }
  }
  private enum Format {
    DATE_TIME, DATE, SOURCE_URL;
    static Format of(String name){
      return switch(name){
        case "date-time" -> DATE_TIME;
        case "date" -> DATE;
        case "ouf-source-url" -> SOURCE_URL;
        default -> null;
      };
    }
    boolean valid(String text){
      return switch(this){
        case DATE_TIME -> dateTime(text);
        case DATE -> RowProvenance.validDate(text);
        case SOURCE_URL -> RowProvenance.validUrl(text);
      };
    }
    private static boolean dateTime(String text){
      if(ordinary(text))return true;
      try{
        OffsetDateTime.parse(text);
        return true;
      }catch(DateTimeParseException invalid){return false;}
    }
    /** The UTC instants that need no calendar, as nearly all are. For any other text the parser decides. */
    private static boolean ordinary(String text){
      int length=text.length();
      if(length<20 || length==21 || length>30 || text.charAt(length-1)!='Z')return false;
      for(int i=0;i<length-1;i++){
        char expected=i<19?"0000-00-00T00:00:00".charAt(i):i==19?'.':'0',c=text.charAt(i);
        if(expected=='0'?c<'0' || c>'9':c!=expected)return false;
      }
      int month=pair(text,5),day=pair(text,8);
      return month>=1 && month<=12 && day>=1 && day<=28 && pair(text,11)<24 && pair(text,14)<60 && pair(text,17)<60;
    }
    private static int pair(String text,int at){return 10*(text.charAt(at)-'0')+text.charAt(at+1)-'0';}
  }
  private static final class Formatted extends Rule {
    private final Format format;
    Formatted(Format format){this.format=format;}
    @Override Violation test(JsonNode value,boolean report){
      return !value.isTextual() || format.valid(value.textValue())?null:Violation.HERE;
    }
  }
  /** A number must not be beyond the limit on the given side. */
  private static final class Limit extends Rule {
    private final BigDecimal limit;
    private final long whole;
    private final boolean direct;
    private final int side;
    Limit(JsonNode limit,int side){
      this.limit=limit.decimalValue();
      this.side=side;
      direct=limit.isInt() || limit.isLong();
      whole=limit.longValue();
    }
    @Override Violation test(JsonNode value,boolean report){
      if(!value.isNumber())return null;
      int compared=direct && (value.isInt() || value.isLong())?Long.compare(value.longValue(),whole)
          :value.decimalValue().compareTo(limit);
      return Integer.signum(compared)==side?Violation.HERE:null;
    }
  }

  private static final class Members extends Rule {
    private final int least;
    private final String[] required,names;
    private final Rule[] rules;
    private final boolean closed;
    private final Others others;
    static boolean asked(JsonNode schema,Dialect dialect){
      return schema.has("minProperties") || schema.has("required") || schema.has("properties")
          || dialect==Dialect.CODELIST && Others.asked(schema);
    }
    Members(CompiledSchema document,JsonNode schema){
      least=schema.has("minProperties")?schema.get("minProperties").intValue():0;
      required=texts(schema.path("required"));
      var names=new ArrayList<String>();
      var rules=new ArrayList<Rule>();
      for(var property:schema.path("properties").properties()){
        names.add(property.getKey());
        rules.add(document.compile(property.getValue()));
      }
      this.names=names.toArray(String[]::new);
      this.rules=rules.toArray(Rule[]::new);
      boolean codelist=document.dialect==Dialect.CODELIST;
      var additional=schema.path("additionalProperties");
      closed=!codelist && schema.has("properties") && additional.isBoolean() && !additional.booleanValue();
      others=codelist && Others.asked(schema)?new Others(document,schema,names):null;
    }
    @Override Violation test(JsonNode value,boolean report){
      if(!value.isObject())return null;
      if(value.size()<least)return Violation.HERE;
      for(String name:required)if(!value.has(name))return step(Violation.HERE,name,report);
      if(others!=null){
        var wrong=others.test(value,report);
        if(wrong!=null)return wrong;
      }
      int known=0;
      for(int i=0;i<names.length;i++){
        var member=value.get(names[i]);
        if(member==null)continue;
        known++;
        var wrong=rules[i].test(member,report);
        if(wrong!=null)return step(wrong,names[i],report);
      }
      return closed && known<value.size()?Violation.HERE:null;
    }
    private static Violation step(Violation wrong,String name,boolean report){return report?wrong.under("."+name):wrong;}
  }
  /** What the codelist contracts ask of the members beyond the named ones, before looking into these. */
  private static final class Others extends Rule {
    private record Dependency(String name,String[] needed){}
    private record Named(Pattern pattern,Rule rule){}
    private final int most;
    private final Dependency[] dependencies;
    private final Set<String> known;
    private final Rule names,additional;
    private final Named[] patterns;
    static boolean asked(JsonNode schema){
      return schema.has("maxProperties") || schema.has("dependentRequired") || schema.has("propertyNames")
          || schema.has("patternProperties") || schema.has("additionalProperties");
    }
    Others(CompiledSchema document,JsonNode schema,Collection<String> known){
      most=schema.has("maxProperties")?schema.get("maxProperties").asInt():Integer.MAX_VALUE;
      dependencies=schema.path("dependentRequired").propertyStream()
          .map(e->new Dependency(e.getKey(),texts(e.getValue()))).toArray(Dependency[]::new);
      this.known=Set.copyOf(known);
      names=schema.has("propertyNames")?document.compile(schema.get("propertyNames")):null;
      patterns=schema.path("patternProperties").propertyStream()
          .map(e->new Named(Pattern.compile(e.getKey()),document.compile(e.getValue()))).toArray(Named[]::new);
      additional=schema.has("additionalProperties")?document.compile(schema.get("additionalProperties")):null;
    }
    @Override Violation test(JsonNode value,boolean report){
      if(value.size()>most)return Violation.HERE;
      for(var dependency:dependencies)if(value.has(dependency.name))
        for(String name:dependency.needed)if(!value.has(name))return Violation.HERE;
      if(names==null && additional==null && patterns.length==0)return null;
      for(var member:value.properties()){
        var wrong=member(member.getKey(),member.getValue(),report);
        if(wrong!=null)return wrong;
      }
      return null;
    }
    private Violation member(String name,JsonNode value,boolean report){
      if(names!=null){
        var wrong=names.test(TextNode.valueOf(name),report);
        if(wrong!=null)return wrong;
      }
      boolean found=known.contains(name);
      for(var named:patterns)if(named.pattern.matcher(name).find()){
        found=true;
        var wrong=named.rule.test(value,report);
        if(wrong!=null)return report?wrong.under(".*"):wrong;
      }
      return found || additional==null?null:additional.test(value,report);
    }
  }
  private static final class Items extends Rule {
    private final int least,most;
    private final boolean unique;
    private final Rule contained,items;
    static boolean asked(JsonNode schema,Dialect dialect){
      return schema.has("minItems") || schema.path("uniqueItems").asBoolean(false) || schema.has("items")
          || dialect.extended() && schema.has("maxItems") || dialect==Dialect.CODELIST && schema.has("contains");
    }
    Items(CompiledSchema document,JsonNode schema){
      least=schema.has("minItems")?schema.get("minItems").intValue():0;
      most=document.dialect.extended() && schema.has("maxItems")?schema.get("maxItems").intValue():Integer.MAX_VALUE;
      unique=schema.path("uniqueItems").asBoolean(false);
      contained=document.dialect==Dialect.CODELIST && schema.has("contains")?document.compile(schema.get("contains")):null;
      items=schema.has("items")?document.compile(schema.get("items")):null;
    }
    @Override Violation test(JsonNode value,boolean report){
      if(!value.isArray())return null;
      int size=value.size();
      if(size<least || size>most || contained!=null && !contains(value) || unique && size>1 && repeated(value))
        return Violation.HERE;
      if(items!=null)for(int i=0;i<size;i++){
        var wrong=items.test(value.get(i),report);
        if(wrong!=null)return report?wrong.under("["+i+"]"):wrong;
      }
      return null;
    }
    private boolean contains(JsonNode value){
      for(int i=0;i<value.size();i++)if(contained.accepts(value.get(i)))return true;
      return false;
    }
    private static boolean repeated(JsonNode value){
      var seen=new HashSet<JsonNode>();
      for(var item:value)if(!seen.add(item))return true;
      return false;
    }
  }
}
