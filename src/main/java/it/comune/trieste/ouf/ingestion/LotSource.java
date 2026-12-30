package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.databind.DeserializationFeature;
import java.io.IOException;
import java.time.*;
import java.util.function.Supplier;

/** Slice the original UTF-8 item before decoding any projected numeric token. */
final class LotSource {
  private LotSource(){}
  static JsonNode tree(byte[] bytes){
    try{
      return JSON.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readTree(bytes);
    }catch(IOException malformed){throw invalid();}
  }
  record Snapshot(JsonNode header,List<byte[]> originals){}
  static List<byte[]> originals(byte[] bytes){return snapshot(bytes).originals();}

  // The first pass finds boundaries only. Reject duplicate fields in the envelope immediately and
  // in each raw item under the next claim. Never let a duplicate id silently select a tombstone.
  static Snapshot snapshot(byte[] bytes){
    var items=new ArrayList<byte[]>();
    int begin=-1,end=-1;
    try(var parser=JSON.createParser(bytes)){
      parser.disable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
      require(parser.nextToken()==JsonToken.START_OBJECT);
      while(parser.nextToken()==JsonToken.FIELD_NAME){
        String key=parser.currentName();
        parser.nextToken();
        if(!"items".equals(key)){parser.skipChildren();continue;}
        require(begin<0 && parser.currentToken()==JsonToken.START_ARRAY);
        begin=Math.toIntExact(parser.currentLocation().getByteOffset());
        while(parser.nextToken()!=JsonToken.END_ARRAY){
          int from=Math.toIntExact(parser.currentTokenLocation().getByteOffset());
          parser.skipChildren();
          parser.finishToken();
          int to=Math.toIntExact(parser.currentLocation().getByteOffset());
          items.add(Arrays.copyOfRange(bytes,from,to));
        }
        end=Math.toIntExact(parser.currentTokenLocation().getByteOffset());
      }
      require(end>=begin && begin>=0 && parser.currentToken()==JsonToken.END_OBJECT && parser.nextToken()==null);
      var envelope=Arrays.copyOf(bytes,begin+bytes.length-end);
      System.arraycopy(bytes,end,envelope,begin,bytes.length-end);
      var header=tree(envelope);
      require(header.path("items").isArray() && header.path("items").isEmpty());
      return new Snapshot(header,items);
    }catch(IOException malformed){throw invalid();}
  }

  static long revision(JsonNode item,boolean fromTime){
    var time=OffsetDateTime.parse(str(item,"changedAt")).toInstant();
    long rev=fromTime?Math.addExact(Math.multiplyExact(time.getEpochSecond(),1000000),time.getNano()/1000)
        :LotFeed.position(item.required("revision"));
    require(rev>0);
    return rev;
  }
  static boolean usableId(JsonNode item){
    String id=item.path("id").textValue();
    return id!=null && !id.isBlank() && id.codePointCount(0,id.length())<=256
        // Half of a UTF-16 pair cannot be written, hashed or sent.
        && id.codePoints().noneMatch(c->Character.isISOControl(c) || Character.getType(c)==Character.SURROGATE);
  }
  static void validate(JsonNode item,boolean fromTime){
    require(usableId(item));
    revision(item,fromTime);
    if(item.has("revision"))require(LotFeed.position(item.required("revision"))>0);
    var keys=Set.of("id","op","changedAt","revision","properties");
    item.fieldNames().forEachRemaining(k->require(keys.contains(k)));
    // The authenticated explicit tombstone uses only the source identity and ordering evidence.
    if(!"DELETE".equals(str(item,"op")))require("UPSERT".equals(str(item,"op")) && item.path("properties").isObject());
  }
  static String verifiedRaw(JsonNode receipt,String type,String digest){
    require(!type.isBlank() && receipt.isObject() && receipt.size()==5 && digest.matches("sha256:[0-9a-f]{64}")
        && receipt.path("durable").isBoolean() && receipt.path("durable").booleanValue()
        && type.equals(str(receipt,"typeCode"))
        && Set.of("VERIFIED","COMPACTED").contains(str(receipt,"state"))
        && digest.equals(str(receipt,"contentHash")));
    String ref=str(receipt,"objectRef");
    require(ref.startsWith("lake://") && !ref.equals("lake://"+new UUID(0,0))
        && ref.equals("lake://"+UUID.fromString(ref.substring(7))));
    return ref;
  }
  @FunctionalInterface interface Lake {
    JsonNode persist(String type,String object,byte[] content,String key);
  }
  @FunctionalInterface interface Writes {
    Supplier<JsonNode> start(String type,String object,byte[] content,String key);
  }
  static LotHandoff.Native metadata(JsonNode lot,ObjectNode row,JsonNode c,Lake lake){
    return start(lot,row,c,(type,object,bytes,key)->{
      var receipt=lake.persist(type,object,bytes,key);
      return ()->receipt;
    }).get();
  }
  /** An element of a file kept whole in the lake: the same identities as one element at a time, with the reference of the file. */
  static LotHandoff.Native inFile(JsonNode lot,JsonNode position,JsonNode row,JsonNode c,String reference){
    String key=LotHandoff.key(lot,position.required("unitProfileRef"),LotHandoff.occurrence(row,c));
    return file(key,position,str(row,"rawHash"),reference,null);
  }
  private static LotHandoff.Native file(String key,JsonNode position,String hash,String reference,JsonNode receipt){
    return new LotHandoff.Native("handoff:"+key.substring(7),uuid(key,"handoff").toString(),uuid(key,"lineage"),
        uuid(key,"ingestion").toString(),key,reference,hash,str(position,"acquiredAt"),"UPSERT",position.required("contractRefs"),
        obj().put("mode","FULL_SNAPSHOT"),null,position.required("labels"),obj(),null,receipt);
  }
  /** Starts the RAW write. The supplier waits for its receipt and proves it. */
  static Supplier<LotHandoff.Native> start(JsonNode lot,ObjectNode row,JsonNode c,Writes lake){
    var pos=row.required("position");
    var scope=lot.required("scope");
    var occurrence=LotHandoff.occurrence(row,c);
    String key=LotHandoff.key(lot,pos.required("unitProfileRef"),occurrence);
    String type=str(c.required("projection"),"typeCode");
    boolean root="record".equals(str(occurrence,"node")) && occurrence.path("step").asInt()==0;
    boolean api=pos.has("snapshot");
    byte[] raw=api?Base64.getDecoder().decode(str(row,"raw")):canonical(row.required("original"));
    String expected=digest(raw);
    require(expected.equals(str(row,"rawHash")));
    String object=key,wire=uuid(key,"handoff").toString(),reference=null,action="UPSERT";
    var change=obj().put("mode","FULL_SNAPSHOT");
    var identity=obj();
    ObjectNode observation=null;
    // CSV domain keys belong to the group. Even old staged rows use K on both wires.
    if(api){
      var snapshot=pos.required("snapshot");
      var item=tree(raw);
      boolean fromTime=snapshot.path("revisionFromTime").booleanValue();
      validate(item,fromTime);
      require(str(item,"id").equals(str(row,"rootId")));
      if(root)object=str(item,"id");
      long generation=LotFeed.position(snapshot.required("generation"));
      require(generation>0);
      String revision=Long.toString(revision(item,fromTime));
      identity.put("sourceRevision",revision).put("observedAt",str(item,"changedAt"));
      boolean deleted="DELETE".equals(str(item,"op"));
      require(!deleted || root && pos.path("explicitDeletes").asBoolean());
      if(deleted)action="TOMBSTONE";
      String kind=deleted?"SNAPSHOT_DELETE":"PRESENCE";
      String epoch=str(snapshot,"epoch");
      observation=obj().put("schema","ouf.api-observation.v1").put("kind",kind).put("epoch",epoch)
          .put("renderedSchemaVersion",str(snapshot,"schemaVersion")).put("generation",generation)
          .put("snapshotAt",str(snapshot,"snapshotAt")).put("itemSha256",VerticalSourceAdapter.itemDigest(item));
      change.put("eventSequence",generation);
      wire="api:"+h(arr().add(str(scope,"tenant")).add(str(scope,"sourceId")).add(str(snapshot,"collection"))
          .add(epoch).add(kind).add(object).add(revision).add(generation).add(str(scope,"bundleRef"))).substring(7);
      long base=row.has("basePage")?LotFeed.position(row.required("basePage")):0;
      long page=PeriodicGeneration.page(base,LotFeed.position(row.required("page")));
      reference="api-page:"+UUID.fromString(str(snapshot,"scopeId"))+"/"+page+"/"+LotFeed.position(row.required("offset"));
    }
    String sourceObject=object,handoff=wire,ref=reference,op=action;
    var observed=observation;
    var write=lake.start(type,object,raw,"raw:"+key.substring(7));
    return ()->{
      var receipt=write.get();
      require(expected.equals(digest(raw)));
      String rawRef=verifiedRaw(receipt,type,expected);
      if(!api)return file(key,pos,expected,rawRef,receipt);
      return new LotHandoff.Native(handoff,handoff,uuid(key,"lineage"),
          uuid(key,"ingestion").toString(),sourceObject,rawRef,expected,str(pos,"acquiredAt"),op,pos.required("contractRefs"),
          change,observed,pos.required("labels"),identity,ref,receipt);
    };
  }
  private static UUID uuid(String key,String kind){
    return UUID.nameUUIDFromBytes(canonical(arr().add(key).add(kind)));
  }
}
