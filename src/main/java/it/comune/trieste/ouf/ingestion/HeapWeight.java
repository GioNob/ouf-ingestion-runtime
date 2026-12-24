package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;

/** Bytes of heap taken by immutable values, rounded up. References are the compressed ones of any heap below 32 GB. */
final class HeapWeight {
  private HeapWeight(){}
  private static long align(long bytes){return bytes+7&~7;}
  static long array(long elements,int width){return align(16+elements*width);}
  static long text(String s){
    if(s==null)return 0;
    // One byte for each character until one of them needs two.
    boolean wide=false;
    for(int i=0;i<s.length() && !wide;i++)wide=s.charAt(i)>255;
    return 24+array(s.length(),wide?2:1);
  }
  static long list(int size){return size==0?0:24+array(size,4);}
  static long tree(JsonNode node){
    if(node.isObject()){
      long bytes=24+56+array(Math.max(16,Integer.highestOneBit(Math.max(1,node.size()*4/3))*2L),4);
      // The parser shares the names of the fields.
      for(var field:node.properties())bytes+=40+tree(field.getValue());
      return bytes;
    }
    if(node.isArray()){
      long bytes=24+24+array(Math.max(10,node.size()*3L/2),4);
      for(var item:node)bytes+=tree(item);
      return bytes;
    }
    return node.isTextual()?16+text(node.textValue()):24;
  }
}
