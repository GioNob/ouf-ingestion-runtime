package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;

/** Protected review evidence. Only the complete authorized residual population may leave I. */
final class LotDistinct {
  private LotDistinct(){}
  private record Pair(String code,String description){}
  static JsonNode resolve(JsonNode request,JsonNode state,Set<String> fields){
    var lot=request.required("lot");
    var outcome=state.required("outcome");
    String field=str(request,"field");
    require(request.size()==7 && fields.contains(field) && !state.has("revoked")
        && lot.equals(state.required("lot")) && lot.equals(outcome.required("lot"))
        && str(request,"outcomeHash").equals(str(outcome,"outcomeHash"))
        && h(without(outcome,"outcomeHash")).equals(str(request,"outcomeHash")));
    JsonNode list=null,review=null;
    for(var leaf:state.at("/bundle/include"))if(field.equals(str(leaf,"field")))list=leaf.required("codelist");
    for(var entry:outcome.required("reviews"))if(field.equals(str(entry,"field")))review=entry;
    // A v1 original is available only through the provenance-authorized recovery channel.
    require(review!=null && list!=null && !list.has("rule") && str(list,"criterion").equals(str(request,"criterion"))
        && str(list,"period").equals(str(request,"period"))
        && str(review,"originalRef").equals(str(state.required("references"),"original"))
        && str(review,"distinctRef").equals(str(state.required("references"),"distinct"))
        && str(review,"distinctRef").equals(str(request,"distinctRef"))
        && str(review,"distinctHash").equals(str(request,"distinctHash")));
    String description="PAIR".equals(str(list,"criterion"))?str(list,"descriptionField"):null;
    require(description==null || fields.contains(description));
    var distinct=state.required("evidence").required(field).required("distinct");
    require(distinct.isArray() && !distinct.isEmpty() && h(distinct).equals(str(review,"distinctHash")));
    var expected=new HashSet<String>();
    for(var value:distinct)require(value.isTextual() && expected.add(value.textValue()));
    var codes=new TreeSet<String>();
    var counts=new TreeMap<Pair,Integer>(Comparator.comparing(Pair::code).thenComparing(Pair::description));
    boolean found=false;
    for(var row:state.required("rows"))for(var cell:row.path("cells")){
      if(!field.equals(str(cell,"field")) || !cell.has("comparison") || !expected.contains(cell.path("comparison").asText()))continue;
      String code=CellWhitespace.trim(str(cell,"original"));
      require(code.equals(str(cell,"comparison")) && !code.isBlank());
      var raw=row.has("raw")?Base64.getDecoder().decode(str(row,"raw")):canonical(row.required("original"));
      require(digest(raw).equals(str(row,"rawHash")) && !has(cell.path("warnings"),TextNode.valueOf("TYPE")));
      codes.add(code);
      String lineage=str(cell,"lineageId");
      boolean traced=false;
      for(var index:row.required("items")){
        var msg=state.required("handoffs").required(index.intValue());
        if(lineage.equals(msg.at("/item/lineageId").textValue()) && lot.equals(msg.required("lot"))
            && msg.at("/payload/lotOccurrence/indices").equals(cell.required("index"))
            && msg.at("/payload/lotOccurrence/ordinal").equals(row.required("ordinal"))
            && h(msg.required("payload")).equals(msg.at("/item/payloadHash").textValue()))traced=true;
      }
      require(traced);
      found|=lineage.equals(str(review,"lineageId"));
      String text="";
      if(description!=null){
        for(var dep:row.path("cells"))if(description.equals(str(dep,"field")) && dep.path("index").equals(cell.path("index"))){
          require(text.isEmpty() && !has(dep.path("warnings"),TextNode.valueOf("TYPE")));
          text=CellWhitespace.trim(str(dep,"original"));
        }
        require(!text.isBlank());
      }
      counts.merge(new Pair(code,text),1,Math::addExact);
    }
    require(found && distinct.equals(JSON.valueToTree(codes)));
    var frequencies=new HashMap<String,Integer>();
    counts.forEach((pair,n)->frequencies.merge(h(TextNode.valueOf(pair.code)),n,Math::addExact));
    for(var measure:outcome.required("measures"))if(field.equals(str(measure,"field"))){
      for(var bucket:measure.required("distribution")){
        var count=frequencies.remove(str(bucket,"bucketHash"));
        if(count!=null)require(count==bucket.required("count").intValue());
      }
    }
    require(frequencies.isEmpty());
    var response=obj().put("field",field).put("distinctRef",str(review,"distinctRef"))
        .put("distinctHash",str(review,"distinctHash"));
    var values=response.putArray("values");
    counts.forEach((pair,n)->{
      var v=values.addObject().put("code",pair.code);
      if(description!=null)v.put("description",pair.description);
      v.put("count",n);
    });
    require(canonical(response).length<=2097152);
    return response;
  }
}
