package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;

/** Transaction-local Jackson view. Only materialize children visited by the callback.
 * Replacing a container supersedes edits below it. Arrays optimize append and set. */
final class LotDelta {
  private final JsonNode base;
  private final Map<String,LotDelta> children=new HashMap<>();
  private final Map<String,JsonNode> edits=new LinkedHashMap<>();
  private final JsonNode view;
  private List<JsonNode> rebuilt;

  LotDelta(JsonNode base){
    this.base=base;
    view=base.isObject()?new ObjectNode(JsonNodeFactory.instance,new Fields())
        :new ArrayNode(JsonNodeFactory.instance,new Items());
  }
  ObjectNode root(){return (ObjectNode)view;}

  private JsonNode visit(String key,JsonNode value){
    if(edits.containsKey(key))return edits.get(key);
    if(value==null || !value.isContainerNode())return value;
    return children.computeIfAbsent(key,k->new LotDelta(value)).view;
  }

  private final class Fields extends AbstractMap<String,JsonNode>{
    private int count=base.size();
    public int size(){return count;}
    public JsonNode get(Object key){return visit((String)key,base.get((String)key));}
    public boolean containsKey(Object key){return get(key)!=null;}
    public JsonNode put(String key,JsonNode value){
      var old=get(key);
      count+=(value==null?0:1)-(old==null?0:1);
      edits.put(key,value);
      return old;
    }
    public JsonNode remove(Object key){return put((String)key,null);}
    public Set<Entry<String,JsonNode>> entrySet(){
      return new AbstractSet<>(){
        public int size(){return count;}
        public Iterator<Entry<String,JsonNode>> iterator(){
          var keys=new LinkedHashSet<String>();
          base.fieldNames().forEachRemaining(keys::add);
          edits.forEach((k,v)->{if(v==null)keys.remove(k);else keys.add(k);});
          var it=keys.iterator();
          return new Iterator<>(){
            String current;
            public boolean hasNext(){return it.hasNext();}
            public Entry<String,JsonNode> next(){
              String key=current=it.next();
              return new SimpleEntry<>(key,Fields.this.get(key)){
                public JsonNode setValue(JsonNode value){
                  Fields.this.put(key,value);
                  return super.setValue(value);
                }
              };
            }
            public void remove(){it.remove();Fields.this.remove(current);}
          };
        }
      };
    }
  }

  private final class Items extends AbstractList<JsonNode>{
    private int count=base.size();
    public int size(){return rebuilt==null?count:rebuilt.size();}
    public JsonNode get(int i){
      Objects.checkIndex(i,size());
      return rebuilt==null?visit(Integer.toString(i),base.get(i)):rebuilt.get(i);
    }
    public JsonNode set(int i,JsonNode value){
      if(rebuilt!=null)return rebuilt.set(i,value);
      var old=get(i);
      edits.put(Integer.toString(i),value);
      return old;
    }
    private List<JsonNode> materialize(){
      if(rebuilt==null)rebuilt=new ArrayList<>(this);
      return rebuilt;
    }
    public void add(int i,JsonNode value){
      if(rebuilt==null && i==count)edits.put(Integer.toString(count++),value);
      else materialize().add(i,value);
    }
    public JsonNode remove(int i){return materialize().remove(i);}
  }

  ArrayNode changes(){
    var result=arr();
    collect(arr(),result);
    return result;
  }
  private void collect(ArrayNode path,ArrayNode result){
    if(rebuilt!=null){
      if(!base.equals(view))result.add(arr().add(path).add(view));
      return;
    }
    children.forEach((key,child)->{
      if(!edits.containsKey(key))child.collect(path.deepCopy().add(key),result);
    });
    edits.forEach((key,value)->{
      var old=base.isObject()?base.get(key):base.get(Integer.parseInt(key));
      if(Objects.equals(old,value))return;
      var op=arr().add(path.deepCopy().add(key));
      if(value!=null)op.add(value);
      result.add(op);
    });
  }

  // Return the change in canonical byte length, including separators and object keys.
  static long apply(ObjectNode state,JsonNode changes){
    long delta=0;
    for(var op:changes){
      var path=op.required(0);
      require(op.isArray() && (op.size()==1 || op.size()==2) && path.isArray() && !path.isEmpty());
      JsonNode parent=state;
      for(int i=0;i<path.size()-1;i++){
        String key=path.required(i).textValue();
        parent=parent.isObject()?parent.required(key):parent.required(Integer.parseInt(key));
      }
      String key=path.required(path.size()-1).textValue();
      JsonNode value=op.get(1),old;
      if(parent instanceof ObjectNode object){
        old=object.get(key);
        if(old==null || value==null){
          require(old!=value);
          int overhead=canonical(JsonNodeFactory.instance.textNode(key)).length+1;
          delta+=old==null?overhead+(object.isEmpty()?0:1):-overhead-(object.size()>1?1:0);
        }
        if(value==null)object.remove(key);else object.set(key,value);
      }else{
        var array=(ArrayNode)parent;
        int index=Integer.parseInt(key);
        require(value!=null && index>=0 && index<=array.size());
        old=array.get(index);
        if(old==null){
          if(!array.isEmpty())delta++;
          array.add(value);
        }else array.set(index,value);
      }
      if(old!=null)delta-=canonical(old).length;
      if(value!=null)delta+=canonical(value).length;
    }
    return delta;
  }
}
