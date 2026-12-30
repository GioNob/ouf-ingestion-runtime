package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.io.*;
import java.util.Base64;
import java.util.zip.*;

/**
 * One immutable block per API page in the same forced journal frame as its positions.
 * An integer in rows points to the page. Only isolated, immutable faults may be packed:
 * rivals, handoffs and exclusions stay addressable for subsequent classification.
 */
final class LotRowBlocks {
  private LotRowBlocks(){}

  static void append(ObjectNode state,ArrayNode rows){
    var index=state.withArray("rows");
    if(!state.path("periodic").asBoolean() || index.size()+rows.size()<256){
      index.addAll(rows);
      return;
    }
    int number=state.required("pages").size();
    var block=arr();
    for(var row:rows){
      if(row.has("quarantine") && !row.has("rivals")){
        block.add(arr().add(row.required("quarantine")).add(row.required("raw")));
        index.add(number);
      }else index.add(row);
    }
    if(block.isEmpty())return;
    state.withObject("/rowBlocks").set(Integer.toString(number),pack(block));
  }

  static JsonNode pack(ArrayNode block){
    byte[] data=canonical(block);
    if(data.length>32*1024*1024)return block;
    var bytes=new ByteArrayOutputStream();
    try(var zip=new GZIPOutputStream(bytes)){zip.write(data);}
    catch(IOException impossible){throw new UncheckedIOException(impossible);}
    return obj().put("length",data.length).put("body",Base64.getEncoder().encodeToString(bytes.toByteArray()));
  }

  static JsonNode unpack(JsonNode block){
    if(block.isMissingNode())return arr();
    if(block.isArray())return block;
    int size=Math.toIntExact(LotFeed.position(block.required("length")));
    require(size>0 && size<=32*1024*1024);
    var bytes=Base64.getDecoder().decode(str(block,"body"));
    try(var zip=new GZIPInputStream(new ByteArrayInputStream(bytes))){
      var raw=zip.readNBytes(size);
      require(raw.length==size && zip.read()==-1);
      return parse(raw);
    }catch(IOException damaged){throw invalid();}
  }

  static ArrayNode page(JsonNode state,JsonNode page){
    int number=page.required("page").intValue(),start=page.required("start").intValue();
    var block=unpack(state.path("rowBlocks").path(Integer.toString(number)));
    var rows=arr();
    int position=0;
    for(int i=start;i<page.required("end").intValue();i++){
      var slot=state.required("rows").required(i);
      if(slot.isObject()){rows.add(slot);continue;}
      require(slot.isIntegralNumber() && slot.longValue()==number);
      var pair=block.required(position++);
      var row=obj().put("ordinal",i).put("offset",i-start).put("page",number);
      row.set("quarantine",pair.required(0));
      row.set("raw",pair.required(1));
      row.put("rawHash",digest(Base64.getDecoder().decode(row.required("raw").textValue())));
      row.putArray("items");
      rows.add(row);
    }
    require(position==block.size());
    return rows;
  }
}
