package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;

/** H of the items in order of handoffId, for a lot whose items do not fit in memory as JSON: 98 bytes each. */
final class LotBulkItems {
  private static final int SIZE=98,BLOCK=4096,INDEX=24;
  private static final HexFormat HEX=HexFormat.of();
  private final List<byte[]> blocks=new ArrayList<>();
  private final Map<String,Integer> types=new LinkedHashMap<>();
  private int size;
  int size(){return size;}

  void add(JsonNode item){
    require(item.size()==5 && size<1<<INDEX);
    if(size%BLOCK==0)blocks.add(new byte[SIZE*BLOCK]);
    var out=ByteBuffer.wrap(blocks.getLast(),SIZE*(size%BLOCK),SIZE);
    for(String name:List.of("handoffId","lineageId")){
      String text=str(item,name);
      var id=UUID.fromString(text);
      require(id.toString().equals(text));
      out.putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
    }
    for(String name:List.of("payloadHash","sourceObjectId")){
      String text=str(item,name);
      byte[] hash=HEX.parseHex(text,7,text.length());
      require(text.length()==71 && text.equals("sha256:"+HEX.formatHex(hash)));
      out.put(hash);
    }
    int type=types.computeIfAbsent(str(item,"typeCode"),k->types.size());
    require(type<=Short.MAX_VALUE);
    out.putShort((short)type);
    size++;
  }
  private ByteBuffer item(int n){return ByteBuffer.wrap(blocks.get(n/BLOCK),SIZE*(n%BLOCK),SIZE).slice();}
  private int compare(int a,int b){return Arrays.compareUnsigned(blocks.get(a/BLOCK),SIZE*(a%BLOCK),SIZE*(a%BLOCK)+16,
      blocks.get(b/BLOCK),SIZE*(b%BLOCK),SIZE*(b%BLOCK)+16);}

  /** A UUID in lowercase hexadecimal sorts as its bytes. The first 40 bits order almost all, the full id the rest. */
  private int[] order(){
    var keys=new long[size];
    for(int i=0;i<size;i++)keys[i]=(item(i).getLong()&-1L<<INDEX|i)^Long.MIN_VALUE;
    Arrays.sort(keys);
    var order=new int[size];
    for(int i=0;i<size;i++){
      int n=(int)(keys[i]&(1<<INDEX)-1),at=i;
      for(;at>0 && compare(order[at-1],n)>0;at--)order[at]=order[at-1];
      order[at]=n;
    }
    return order;
  }

  /** Refuses two items with the same handoffId. */
  String hash(){
    MessageDigest digest;
    try{digest=MessageDigest.getInstance("SHA-256");}
    catch(NoSuchAlgorithmException impossible){throw new IllegalStateException(impossible);}
    var names=new ArrayList<String>();
    for(String type:types.keySet())names.add(new String(canonical(JSON.getNodeFactory().textNode(type)),StandardCharsets.UTF_8));
    var out=new StringBuilder("[");
    var hash=new byte[32];
    int before=-1;
    for(int n:order()){
      require(before<0 || compare(before,n)<0);
      if(before>=0)out.append(',');
      before=n;
      var item=item(n);
      out.append("{\"handoffId\":\"").append(new UUID(item.getLong(),item.getLong()))
          .append("\",\"lineageId\":\"").append(new UUID(item.getLong(),item.getLong()));
      item.get(hash);
      out.append("\",\"payloadHash\":\"sha256:").append(HEX.formatHex(hash));
      item.get(hash);
      out.append("\",\"sourceObjectId\":\"sha256:").append(HEX.formatHex(hash))
          .append("\",\"typeCode\":").append(names.get(item.getShort())).append('}');
      if(out.length()>65536){
        digest.update(out.toString().getBytes(StandardCharsets.UTF_8));
        out.setLength(0);
      }
    }
    digest.update(out.append(']').toString().getBytes(StandardCharsets.UTF_8));
    return "sha256:"+HEX.formatHex(digest.digest());
  }
}
