package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Whole rows, in order, with all their elements. Its identity is the hash of its items. */
final class LotBulkGroup {
  static final int MAX_ELEMENTS=5000;
  // Contract, lot and names around the two lists.
  private static final int ENVELOPE=512;
  private final LotBulkItems items=new LotBulkItems();
  private final List<LotBulkFile.Row> rows=new ArrayList<>();
  private long bytes=ENVELOPE;

  /** A row that no group can carry. Nothing of the lot has been announced when it is found. */
  static final class TooLarge extends IllegalArgumentException {
    final int row;
    final long bytes;
    TooLarge(int row,long bytes){
      super("ING_LOT_ROW_TOO_LARGE");
      this.row=row;
      this.bytes=bytes;
    }
  }
  boolean isEmpty(){return rows.isEmpty();}
  int last(){return rows.getLast().ordinal();}
  int elements(){return items.size();}
  List<LotBulkFile.Row> rows(){return rows;}

  boolean fits(LotBulkFile.Row row,int elements,int limit){
    return rows.isEmpty() || items.size()+row.elements().size()<=elements && bytes+row.bytes()<=limit;
  }
  void add(LotBulkFile.Row row){
    if(row.elements().size()>MAX_ELEMENTS || ENVELOPE+row.bytes()>LotBulkContract.Route.GROUP.maxBytes)
      throw new TooLarge(row.ordinal(),row.bytes());
    rows.add(row);
    bytes+=row.bytes();
    for(var element:row.elements())items.add(element.item());
  }
  ObjectNode declared(){
    return obj().put("itemsHash",items.hash()).put("elements",items.size())
        .put("firstRow",rows.getFirst().ordinal()).put("lastRow",last());
  }
  /** Two groups with about half of the elements each. Only after a new announcement. */
  List<LotBulkGroup> halves(){
    if(rows.size()==1)throw new TooLarge(last(),bytes);
    var first=new LotBulkGroup();
    var second=new LotBulkGroup();
    for(int i=0;i<rows.size();i++){
      boolean fill=i==0 || i<rows.size()-1 && second.isEmpty() && 2*(first.elements()+rows.get(i).elements().size())<=elements();
      (fill?first:second).add(rows.get(i));
    }
    return List.of(first,second);
  }
  byte[] body(String lotId,String itemsHash){
    var out=new java.io.ByteArrayOutputStream((int)Math.min(bytes,Integer.MAX_VALUE-8));
    write(out,"{\"contract\":\"ouf.lot-handoff-group.v1\",\"elements\":[");
    boolean first=true;
    for(var row:rows)for(var element:row.elements()){
      if(!first)out.write(',');
      first=false;
      out.writeBytes(element.json());
    }
    write(out,"],\"itemsHash\":\""+itemsHash+"\",\"lotId\":\""+lotId+"\",\"rows\":[");
    first=true;
    for(var row:rows){
      if(!first)out.write(',');
      first=false;
      out.writeBytes(row.json());
    }
    write(out,"]}");
    return out.toByteArray();
  }
  private static void write(java.io.ByteArrayOutputStream out,String text){out.writeBytes(text.getBytes(StandardCharsets.UTF_8));}
}
