package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;

final class CodelistNormalization {
  private CodelistNormalization(){}
  static String apply(JsonNode policy,String value){
    String spaces=policy.path("spaces").asText("PRESERVE");
    boolean upper="UPPER_ASCII".equals(policy.path("case").textValue());
    boolean lower="LOWER_ASCII".equals(policy.path("case").textValue());
    int start=0,end=value.length();
    if(!spaces.equals("PRESERVE")){
      while(start<end && space(value.charAt(start)))start++;
      while(end>start && space(value.charAt(end-1)))end--;
    }
    var out=new StringBuilder();
    for(int i=start;i<end;i++){
      char c=value.charAt(i);
      if(space(c) && spaces.equals("COLLAPSE_ASCII")){
        while(i+1<end && space(value.charAt(i+1)))i++;
        c=' ';
      }
      if(upper && c>='a' && c<='z')c-=32;
      if(lower && c>='A' && c<='Z')c+=32;
      out.append(c);
    }
    String zeros=policy.path("leadingZeros").asText("PRESERVE");
    if(zeros.equals("PRESERVE"))return out.toString();
    if(out.isEmpty() || !out.chars().allMatch(c->c>='0' && c<='9'))return null;
    if(zeros.equals("STRIP")){
      int i=0;
      while(i+1<out.length() && out.charAt(i)=='0')i++;
      return out.substring(i);
    }
    // Represent padding by the significant digits and effective length, even for very large widths.
    int first=0;
    while(first+1<out.length() && out.charAt(first)=='0')first++;
    return Math.max(policy.required("width").longValue(),out.length())+":"+out.substring(first);
  }
  private static boolean space(char c){return c==' ' || c>=9 && c<=13;}
}
