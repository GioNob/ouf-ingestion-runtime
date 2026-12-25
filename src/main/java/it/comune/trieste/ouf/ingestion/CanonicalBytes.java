package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.security.MessageDigest;
import java.util.*;

/**
 * The canonical bytes of {@link LotJson}, written straight in UTF-8: every element of a file is written and hashed
 * several times. The order of the names is that of their UTF-16 units, as in {@link VerticalCanonicalJson}.
 */
final class CanonicalBytes {
  private static final byte[] HEX="0123456789abcdef".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  @SuppressWarnings("unchecked") private static final Map.Entry<String,JsonNode>[] EMPTY=new Map.Entry[0];
  private static final Comparator<Map.Entry<String,JsonNode>> BY_NAME=(a,b)->a.getKey().compareTo(b.getKey());
  private byte[] bytes=new byte[1024];
  private int size;

  byte[] toByteArray(){return Arrays.copyOf(bytes,size);}
  void update(MessageDigest digest){digest.update(bytes,0,size);}

  CanonicalBytes append(JsonNode n){
    if(n.isObject())object(n);
    else if(n.isArray()){
      write('[');
      for(int i=0;i<n.size();i++){
        if(i>0)write(',');
        append(n.get(i));
      }
      write(']');
    }else if(n.isTextual())text(n.textValue());
    else if(exact(n) || n.isNull() || n.isBoolean())ascii(n.asText());
    else throw LotJson.invalid();
    return this;
  }
  /** Beyond 53 bits a reader that uses binary64 would see another number. */
  private static boolean exact(JsonNode n){
    if(n.isInt() || n.isLong())return Math.abs(n.longValue())>>>53==0;
    return n.isIntegralNumber() && n.bigIntegerValue().abs().bitLength()<=53;
  }
  private void object(JsonNode n){
    var members=n.properties().toArray(EMPTY);
    Arrays.sort(members,BY_NAME);
    write('{');
    for(int i=0;i<members.length;i++){
      if(i>0)write(',');
      text(members[i].getKey());
      write(':');
      append(members[i].getValue());
    }
    write('}');
  }

  private void room(int more){
    if(bytes.length-size<more)bytes=Arrays.copyOf(bytes,Math.max(Math.addExact(size,more),(int)Math.min(2L*bytes.length,Integer.MAX_VALUE-8)));
  }
  private void write(char c){
    room(1);
    bytes[size++]=(byte)c;
  }
  private void ascii(String text){
    room(text.length());
    for(int i=0;i<text.length();i++)bytes[size++]=(byte)text.charAt(i);
  }
  private void text(String text){
    int length=text.length(),i=0;
    // Almost every text has nothing to escape and only ASCII characters.
    room(length+2);
    var out=bytes;
    int at=size;
    out[at++]='"';
    for(;i<length;i++){
      char c=text.charAt(i);
      if(c<32 || c>126 || c=='"' || c=='\\')break;
      out[at++]=(byte)c;
    }
    size=at;
    if(i<length)others(text,i);
    write('"');
  }
  private void others(String text,int from){
    for(int i=from;i<text.length();i++){
      char c=text.charAt(i);
      // The longest escape.
      room(6);
      if(c>=0x80){
        if(Character.isSurrogate(c)){
          if(!Character.isHighSurrogate(c) || i+1==text.length() || !Character.isLowSurrogate(text.charAt(i+1)))
            throw VerticalSourceAdapter.badPage();
          int point=Character.toCodePoint(c,text.charAt(++i));
          bytes[size++]=(byte)(0xf0|point>>18);
          bytes[size++]=(byte)(0x80|point>>12&0x3f);
          bytes[size++]=(byte)(0x80|point>>6&0x3f);
          bytes[size++]=(byte)(0x80|point&0x3f);
        }else if(c<0x800){
          bytes[size++]=(byte)(0xc0|c>>6);
          bytes[size++]=(byte)(0x80|c&0x3f);
        }else{
          bytes[size++]=(byte)(0xe0|c>>12);
          bytes[size++]=(byte)(0x80|c>>6&0x3f);
          bytes[size++]=(byte)(0x80|c&0x3f);
        }
      }else if(c>=32 && c!='"' && c!='\\')bytes[size++]=(byte)c;
      else{
        bytes[size++]='\\';
        switch(c){
          case '"','\\' -> bytes[size++]=(byte)c;
          case '\n' -> bytes[size++]='n';
          case '\r' -> bytes[size++]='r';
          case '\t' -> bytes[size++]='t';
          case '\b' -> bytes[size++]='b';
          case '\f' -> bytes[size++]='f';
          default -> {
            bytes[size++]='u';
            bytes[size++]='0';
            bytes[size++]='0';
            bytes[size++]=HEX[c>>4];
            bytes[size++]=HEX[c&15];
          }
        }
      }
    }
  }
}
