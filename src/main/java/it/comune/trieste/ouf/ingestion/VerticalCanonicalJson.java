package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** RFC 8785 uses UTF-16 key order and the ECMAScript shortest binary64 representation. */
final class VerticalCanonicalJson {
  private VerticalCanonicalJson(){}
  static String hash(JsonNode node){
    return ExecutionGatewayClient.hash(bytes(node)).substring(7);
  }
  static byte[] bytes(JsonNode node){
    var out=new StringBuilder();
    append(node,out);
    return out.toString().getBytes(StandardCharsets.UTF_8);
  }
  private static void append(JsonNode n,StringBuilder out){
    if(n.isObject()){
      var keys=new TreeSet<String>();
      n.fieldNames().forEachRemaining(keys::add);
      out.append('{');
      boolean first=true;
      for(String key:keys){
        if(!first)out.append(',');
        first=false; string(key,out);out.append(':');append(n.get(key),out);
      }
      out.append('}');
    }else if(n.isArray()){
      out.append('[');
      for(int i=0;i<n.size();i++){if(i!=0)out.append(',');append(n.get(i),out);}
      out.append(']');
    }else if(n.isTextual())string(n.textValue(),out);
    else if(n.isNumber())out.append(number(n.doubleValue()));
    else if(n.isBoolean() || n.isNull())out.append(n.asText());
    else throw VerticalSourceAdapter.badPage();
  }
  static String number(double d){
    if(!Double.isFinite(d))throw VerticalSourceAdapter.badPage();
    if(d==0)return "0";
    if(d<0)return "-"+number(-d);
    BigDecimal decimal=BigDecimal.valueOf(d).stripTrailingZeros();
    // Java chooses at least two significant digits for some subnormals.
    if(decimal.precision()==2){
      var shortValue=new BigDecimal(d).round(new MathContext(1,RoundingMode.HALF_EVEN));
      if(shortValue.doubleValue()==d)decimal=shortValue.stripTrailingZeros();
    }
    int exponent=decimal.precision()-decimal.scale()-1;
    if(exponent>=-6 && exponent<21)return decimal.toPlainString();
    return decimal.movePointLeft(exponent).stripTrailingZeros().toPlainString()+"e"+(exponent>=0?"+":"")+exponent;
  }
  private static void string(String value,StringBuilder out){
    out.append('"');
    for(int i=0;i<value.length();i++){
      char c=value.charAt(i);
      switch(c){
        case '"' -> out.append("\\\"");
        case '\\' -> out.append("\\\\");
        case '\n' -> out.append("\\n");
        case '\r' -> out.append("\\r");
        case '\t' -> out.append("\\t");
        case '\b' -> out.append("\\b");
        case '\f' -> out.append("\\f");
        default -> {
          if(c<32)out.append("\\u").append(HexFormat.of().toHexDigits(c));
          else if(Character.isHighSurrogate(c) && i+1<value.length() && Character.isLowSurrogate(value.charAt(i+1)))
            out.append(c).append(value.charAt(++i));
          else if(Character.isSurrogate(c))throw VerticalSourceAdapter.badPage();
          else out.append(c);
        }
      }
    }
    out.append('"');
  }
}
