package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** Cross-field rules shared by v2 CSV model validation and the check of a frozen file. */
final class CsvKeyPlan {
  private CsvKeyPlan() {}

  private static void require(boolean valid,String code){
    if(!valid)throw new IllegalArgumentException(code);
  }

  private static Map<String,JsonNode> index(JsonNode items,String field){
    var result=new LinkedHashMap<String,JsonNode>();
    for(var item:items)result.put(item.required(field).asText(),item);
    return result;
  }

  private static Set<String> strings(JsonNode items){
    var result=new HashSet<String>();
    for(var item:items)result.add(item.asText());
    return result;
  }

  static void check(JsonNode plan,Map<String,JsonNode> leaves,boolean versioned) {
    var groups=index(plan.path("groups"),"id");
    var keys=new HashSet<String>();
    for (var group:groups.values()) keys.addAll(strings(group.path("key")));
    for (var group:groups.values()) for (var condition:group.path("when")) {
      String field=condition.path("field").asText();
      if (leaves.containsKey(field)) require(!CsvLocalKey.technical(leaves.get(field)),"CSV_LOCAL_KEY_USAGE");
      if (keys.contains(field)) {
        var leaf=leaves.get(field);
        require(leaf!=null && "record".equals(leaf.at("/target/node").textValue())
            && "IDENTITY".equals(leaf.at("/target/role").textValue()),"GROUP_CONDITION");
      }
    }

    var nodes=index(plan.path("nodes"),"id");
    var parents=new HashMap<String,Roles>();
    for (var root:plan.path("roots").properties()) parents.put(root.getKey(),new Roles());
    for (String id:nodes.keySet()) {
      var chain=new LinkedHashSet<String>();
      String parent=id;
      while (!parents.containsKey(parent)) {
        require(nodes.containsKey(parent),"UNKNOWN_PARENT");
        require(chain.add(parent),"NODE_CYCLE");
        parent=nodes.get(parent).path("parent").asText();
      }
      var role=parents.get(parent);
      for (String name:chain.reversed()) {
        for (var step:nodes.get(name).path("path")) {
          String scope=step.path("identityScope").textValue();
          String target=step.path("recordGroup").textValue();
          if (target!=null) scope=destination(step,groups.get(target),leaves,versioned);
          role=role.child(new Link(step.path("direction").textValue(),step.path("propertyIri").textValue(),
              step.path("key"),scope,target));
        }
        parents.put(name,role);
      }
    }
  }

  private static String destination(JsonNode step,JsonNode group,Map<String,JsonNode> leaves,boolean versioned) {
    var key=step.path("key");
    require(group!=null && "INCLUDE".equals(group.path("action").textValue())
        && step.path("classIri").equals(group.path("classIri"))
        && (!step.has("identityScope") || step.get("identityScope").equals(group.path("scope"))),"RECORD_GROUP_REF");
    var remote=group.path("key");
    require(key.size()==remote.size() && (key.equals(remote)
        || !strings(key).equals(strings(remote))),"RECORD_GROUP_REF");
    for (int i=0;i<key.size();i++) {
      var local=leaves.get(key.get(i).asText());
      var other=leaves.get(remote.get(i).asText());
      require(local!=null && other!=null,"RECORD_GROUP_REF");
      var left=local.path("reader");
      var right=other.path("reader");
      require(versioned?CsvKeyPart.type(left.asText("IDENTITY")).equals(CsvKeyPart.type(right.asText("IDENTITY")))
          :left.equals(right),"RECORD_GROUP_REF");
    }
    return group.path("scope").textValue();
  }

  private record Link(String direction,String property,JsonNode key,String scope,String target) {}

  /** Aliases of the same keyed parent share its children, including unnamed intermediate steps. */
  private static final class Roles {
    private final Map<Link,Roles> children=new HashMap<>();

    Roles child(Link link) {
      require(!link.key().isEmpty() || !children.containsKey(link),"NODE_SCOPE");
      return children.computeIfAbsent(link,k->new Roles());
    }
  }
}
