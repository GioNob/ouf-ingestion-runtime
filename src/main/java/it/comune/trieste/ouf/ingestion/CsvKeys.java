package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.util.*;
import it.comune.trieste.ouf.ingestion.CsvKeyPart.*;

/** One pass over the original file. Keep indexes and positions, never the records. */
final class CsvKeys {
  static boolean held(String label){
    return CsvVersion.AMBIGUOUS.equals(label)
        || MappingAuthority.csvCode(label) && !"!NOT_A_RECORD".equals(label) && !"!IDENTICAL_COPY".equals(label);
  }

  static final class Difference extends IllegalStateException {
    Difference(){super("ING_LOT_CONVERSION_DIFFERS");}
  }
  static final class Origin {
    final List<String> fields;
    final String hash;
    int first;
    boolean identical=true;
    Set<String> invalidProperties=Set.of();
    Origin(List<String> fields,int first,String hash){
      this.fields=fields;
      this.first=first;
      this.hash=hash;
    }
  }

  /** Shared with the check of the represented rows in the durable trace. */
  static final class Population {
    final Map<Tuple,Origin> index=new HashMap<>();
    private boolean pending;
    void observe(String label){pending |= held(label);}
    boolean minimal(){
      if(pending)return true;
      var candidates=new HashSet<String>();
      for(var entry:index.values())if(entry.fields.size()>1)candidates.addAll(entry.fields);
      for(String field:candidates){
        var reduced=new HashSet<Tuple>();
        for(var e:index.entrySet()){
          var names=e.getValue().fields;
          int position=names.size()>1?names.indexOf(field):-1;
          if(!reduced.add(position<0?e.getKey():e.getKey().without(position)))break;
        }
        if(reduced.size()==index.size())return false;
      }
      return true;
    }
  }

  static List<String> names(JsonNode key){return key.valueStream().map(JsonNode::asText).toList();}
  static Tuple tuple(JsonNode row,List<String> fields,Map<String,String> readers,Set<String> invalid){
    var parts=new ArrayList<Part>(fields.size());
    for(String field:fields){
      var cell=row.path(field);
      if(CsvKeyPart.blank(cell))return null;
      String reader=readers.getOrDefault(field,"IDENTITY");
      var value=CsvKeyPart.of(cell,reader);
      if(value==null)invalid.add(field);
      else parts.add(new Part(CsvKeyPart.type(reader),value));
    }
    return parts.size()==fields.size()?new Tuple(parts):null;
  }

  private static final class Step {
    final List<String> key;
    final String target;
    final boolean optional;
    final Reference reference;
    final Map<Tuple,Object> owners=new HashMap<>();
    boolean conflict;
    // Only for rows without a code, and only for the last step of a path. The steps before it have no values.
    Shared shared;
    Step(JsonNode step,Reference reference){
      this.reference=reference;
      key=names(step.path("key"));
      target=step.path("recordGroup").textValue();
      optional=target==null && step.path("optionalKey").asBoolean();
    }
  }

  // Only for a recordGroup covered by an approved QUARANTINE_RELATION projection.
  // Resolve after the last row: a later duplicate can disqualify an earlier destination.
  private record Reference(String node,int step,Tuple[] values){}

  /**
   * Rows without a code share the object that they name with the same key, as in UDP. It is one object only if they all
   * say the same of it: otherwise nobody knows which row is right, and all of them wait. Onboarding uses the same rule.
   */
  private static final class Shared {
    private static final class Said {
      final String hash;
      int last;
      boolean contradicted;
      Said(String hash,int row){this.hash=hash;last=row;}
    }
    final List<JsonNode> columns;
    final Map<Tuple,Said> objects=new HashMap<>();
    // For each row, the row before it that names the same object.
    final int[] previous;
    Shared(List<JsonNode> columns,int count){
      this.columns=columns;
      previous=new int[count];
    }
    void add(Tuple key,int i,JsonNode row){
      String hash=content(row);
      var said=objects.putIfAbsent(key,new Said(hash,i));
      previous[i]=said==null?-1:said.last;
      if(said==null)return;
      said.last=i;
      said.contradicted |= !said.hash.equals(hash);
    }
    void hold(String[] labels){
      for(var said:objects.values())if(said.contradicted)
        for(int i=said.last;i>=0;i=previous[i])labels[i]="!KEY_REPEATED";
    }
    /** What these columns publish. A value that comes from a list also depends on the columns that the list reads. */
    private String content(JsonNode row){
      var values=arr();
      for(var leaf:columns){
        var cell=row.path(str(leaf,"field"));
        String reader=leaf.path("reader").asText("IDENTITY");
        if(leaf.has("constructor")){
          for(var input:leaf.at("/constructor/inputs"))
            values.add(CsvKeyPart.published(row.path(str(input,"fieldName")),str(input,"reader"),MissingNode.getInstance()));
        }else if(leaf.has("codelist") || leaf.has("valueMapRef") || leaf.has("nativeList") || reader.startsWith("VALUE_MAP_")){
          values.add(cell.textValue());
          for(var other:leaf.path("dependsOn"))values.add(row.path(other.asText()).textValue());
        }else values.add(CsvKeyPart.published(cell,reader,leaf.path("transformations")));
      }
      return h(values);
    }
  }
  private record Group(String id,List<String> key,Population population){}
  private final Map<String,Group> groups=new LinkedHashMap<>();
  private final Map<String,Population> scopes=new HashMap<>();
  private final Map<String,String> readers=new LinkedHashMap<>();
  private final Map<String,JsonNode> leaves=new HashMap<>();
  private final List<Step> steps=new ArrayList<>();
  private final boolean numbered;
  private final Map<String,Set<Tuple>> destinations=new HashMap<>();
  private final Set<String> components=new HashSet<>(),invalid=new HashSet<>();
  private final Set<List<String>> guaranteed=new HashSet<>();
  private final BitSet allowance=new BitSet(),seen=new BitSet(),approvedMissing=new BitSet(),ambiguous=new BitSet();
  private final String[] labels;
  // Intrusive lists of repetitions. The representative is the least file ordinal.
  private final int[] next;
  private final List<String> issues=new ArrayList<>();
  private final boolean checkCopies;
  private final JsonNode definitions;
  private final Set<String> properties=new HashSet<>();

  static CsvKeys forFile(JsonNode model,JsonNode approved){return forFile(model,approved,MissingNode.getInstance());}
  /**
   * The next edition of a list is judged by the same rule, with two differences. The key it inherits is not proved
   * necessary again. A row whose linked element has no identity of its own is held by the comparison, that both owners
   * confirmed row by row: here it must be a row that the key alone would let in.
   */
  static CsvKeys forFile(JsonNode model,JsonNode approved,JsonNode version){
    return forFile(model,approved,version,Map.of());
  }
  static CsvKeys forFile(JsonNode model,JsonNode approved,JsonNode version,Map<String,BitSet> isolated){
    boolean typed=model.path("evidence").valueStream().anyMatch(item->
        "csv-typed-v1".equals(item.path("id").asText()) &&
        Set.of("ouf.csv-reader-proofs.v1","ouf.csv-reader-proofs.v2","ouf.csv-reader-proofs.v3").contains(item.path("ref").asText()));
    var check=new CsvKeys(model.required("plan"),approved.size(),
        approved.valueStream().anyMatch(v->Set.of("!IDENTICAL_COPY","!NODE_KEY_MISSING",CsvVersion.AMBIGUOUS).contains(v.asText())),
        version.isObject(),isolated);
    check.inherited="REPLACE".equals(version.path("mode").textValue());
    if(typed)check.properties.removeIf(f->Set.of("INTEGER_V1","DATE_ISO_V1","DATE_DMY_V1","DATE_DMY_DASH_V1")
        .contains(check.readers.get(f)));
    return check;
  }
  private boolean unattributed,inherited;
  private final boolean versioned;

  CsvKeys(JsonNode plan,int count,boolean checkCopies){
    this(plan,count,checkCopies,false,Map.of());
  }
  private CsvKeys(JsonNode plan,int count,boolean checkCopies,boolean versioned,Map<String,BitSet> isolated){
    this.versioned=versioned;
    this.checkCopies=checkCopies;
    labels=new String[count];
    next=new int[count];
    Arrays.fill(next,-1);
    for(var leaf:plan.path("leaves"))if("INCLUDE".equals(leaf.path("action").asText())){
      String field=str(leaf,"field");
      leaves.put(field,leaf);
      readers.put(field,leaf.path("reader").asText("IDENTITY"));
    }
    definitions=plan.required("groups");
    for(var g:definitions){
      var key=names(g.path("key"));
      var scope="INCLUDE".equals(str(g,"action"))?scopes.computeIfAbsent(g.path("scope").asText(),k->new Population()):null;
      if(scope!=null)components.addAll(key);
      groups.put(str(g,"id"),new Group(str(g,"id"),key,scope));
    }
    // MappingPlan has already refused the plans that cannot be numbered.
    numbered=CsvKeyPlan.keyless(plan).equals(Set.of(true));
    for(var node:plan.path("nodes"))for(int i=1;i<=node.path("path").size();i++){
      var path=node.path("path").get(i-1);
      String id=str(node,"id");
      var positions=isolated.get(id);
      var step=new Step(path,positions!=null && positions.get(i)?new Reference(id,i,new Tuple[count]):null);
      if(step.key.isEmpty())continue;
      components.addAll(step.key);
      steps.add(step);
      if(numbered && i==node.path("path").size())step.shared=new Shared(leaves.values().stream()
          .filter(leaf->node.path("id").equals(leaf.at("/target/node"))).toList(),count);
      if(step.target!=null && step.reference==null)destinations.computeIfAbsent(step.target,k->new HashSet<>());
    }
    leaves.forEach((f,leaf)->{
      if(!components.contains(f) && !Set.of("IDENTITY","TEXT_NFC_TRIM_V1").contains(readers.get(f))
          && !leaf.has("constructor") && !leaf.has("valueMapRef") && !leaf.has("nativeList") && !leaf.has("codelist"))
        properties.add(f);
    });
    try{CsvKeyPlan.check(plan,leaves);}
    catch(IllegalArgumentException rejected){issues.add(rejected.getMessage());}
  }

  static JsonNode group(JsonNode definitions,JsonNode row){
    JsonNode found=null,fallback=null;
    outer:for(var g:definitions){
      if(g.path("when").isEmpty()){
        if(fallback!=null)throw new Difference();
        fallback=g;
        continue;
      }
      for(var condition:g.path("when")){
        var cell=row.path(str(condition,"field"));
        if(!cell.isTextual() || !has(condition.path("in"),cell))continue outer;
      }
      if(found!=null)throw new Difference();
      found=g;
    }
    return found==null?fallback:found;
  }

  // An unreadable, unmatched or empty record leaves every scope uncertain.
  // Non-records never reach this decision. Only included fields count as content.
  record Attribution(JsonNode group,boolean global){}
  static Attribution attribute(JsonNode definitions,JsonNode row,Collection<String> included,boolean unreadable){
    var definition=unreadable?null:group(definitions,row);
    return new Attribution(definition,definition==null || included.stream().allMatch(f->CsvKeyPart.blank(row.path(f))));
  }

  void add(int i,JsonNode row,String unreadable,String approved){
    if(i<0 || i>=labels.length || seen.get(i))throw new Difference();
    seen.set(i);
    if(unreadable==null && "!NOT_A_RECORD".equals(approved)){labels[i]=approved;return;}
    var attribution=attribute(definitions,row,readers.keySet(),unreadable!=null);
    if(attribution.global()){
      unattributed=true;
      allowance.set(i);
    }
    if(attribution.group()==null){labels[i]=unreadable==null?"!NO_GROUP":unreadable;return;}
    var group=groups.get(str(attribution.group(),"id"));
    labels[i]=group.id;
    var scope=group.population;
    if(scope==null)return;
    var key=group.key;
    if(key.stream().anyMatch(f->CsvKeyPart.blank(row.path(f)))){
      labels[i]="!KEY_MISSING";
      scope.observe(labels[i]);
      allowance.set(i);
      return;
    }
    boolean complete=true;
    for(var step:steps){
      long missing=step.key.stream().filter(f->CsvKeyPart.blank(row.path(f))).count();
      if(missing>0 && !(step.optional && missing==step.key.size()))complete=false;
      // Rows without a code are judged one by one: a linked code that cannot be read holds its row and no other.
      if(numbered && missing==0 && tuple(row,step.key,readers,new HashSet<>())==null)complete=false;
    }
    if(!complete){
      labels[i]="!NODE_KEY_MISSING";
      scope.observe(labels[i]);
      allowance.set(i);
    }
    if(complete && versioned && CsvVersion.AMBIGUOUS.equals(approved)){
      labels[i]=approved;
      scope.observe(approved);
      ambiguous.set(i);
    }
    var identity=key.isEmpty()?null:tuple(row,key,readers,complete?invalid:new HashSet<>());
    Origin origin=null;
    if(identity!=null){
      if("!IDENTICAL_COPY".equals(approved))guaranteed.add(key);
      if(!complete && "!NODE_KEY_MISSING".equals(approved))approvedMissing.set(i);
      String hash=checkCopies?h(row):null;
      var fresh=new Origin(key,i,hash);
      origin=scope.index.putIfAbsent(identity,fresh);
      if(origin==null)origin=fresh;
      else{
        origin.identical &= checkCopies && origin.hash.equals(hash);
        int first=origin.first;
        allowance.set(first);
        allowance.set(i);
        if(i<first){next[i]=first;origin.first=i;}
        else{next[i]=next[first];next[first]=i;}
      }
      if(complete && destinations.containsKey(group.id))destinations.get(group.id).add(identity);
    }
    if(!complete)return;
    if(origin!=null){
      for(String f:properties){
        if(!CsvKeyPart.blank(row.path(f)) && CsvKeyPart.of(row.path(f),readers.get(f))==null){
          if(origin.invalidProperties.isEmpty())origin.invalidProperties=new HashSet<>();
          origin.invalidProperties.add(f);
        }
      }
    }
    Object owner=origin==null?new Object():origin;
    for(var step:steps){
      var value=tuple(row,step.key,readers,invalid);
      if(value==null)continue;
      if(step.reference!=null){
        step.reference.values[i]=value;
        continue;
      }
      if(numbered){
        if(step.shared!=null)step.shared.add(value,i,row);
        continue;
      }
      var prior=step.owners.putIfAbsent(value,owner);
      if(prior!=null && prior!=owner)step.conflict=true;
    }
  }

  record Result(String[] labels,List<String> issues,int entered,JsonNode relations){
    String code(){return !issues.isEmpty()?issues.getFirst():entered==0?"NO_RECORD_GROUP":null;}
    void verify(JsonNode approved){
      if(code()!=null || approved.size()!=labels.length)throw new Difference();
      for(int i=0;i<labels.length;i++)if(!labels[i].equals(approved.get(i).textValue()))throw new Difference();
    }
  }

  Result finish(){
    if(seen.cardinality()!=labels.length)throw new Difference();
    // A confirmed run inherits its first row's hold. A singleton proves nothing.
    // Infer once per key across all scopes, then verify every label, including contradictory runs.
    approvedMissing.or(ambiguous);
    if(!approvedMissing.isEmpty())for(var scope:scopes.values())for(var origin:scope.index.values())
      if(next[origin.first]>=0 && origin.identical && approvedMissing.get(origin.first))
        guaranteed.add(origin.fields);
    for(var scope:scopes.values())for(var origin:scope.index.values()){
      int first=origin.first;
      if(next[first]<0)continue;
      invalid.addAll(origin.invalidProperties);
      boolean copies=origin.identical && guaranteed.contains(origin.fields);
      if(!copies)labels[first]="!KEY_REPEATED";
      scope.observe(labels[first]);
      for(int i=next[first];i>=0;i=next[i])
        labels[i]=labels[first].startsWith("!")?labels[first]:"!IDENTICAL_COPY";
    }
    for(var step:steps)if(step.shared!=null)step.shared.hold(labels);
    int entered=0;
    for(String label:labels){
      var g=groups.get(label);
      if(g!=null && g.population!=null)entered++;
    }
    for(String field:readers.keySet())if(invalid.contains(field))issues.add("TARGET_VALUES_INVALID");
    var missing=new HashMap<String,Set<Tuple>>();
    int remaining=allowance.cardinality();
    // Historical key-only contracts have no projection authorizing isolation.
    for(var step:steps)if(step.reference==null && step.target!=null && groups.containsKey(step.target)
        && Collections.disjoint(step.key,invalid) && Collections.disjoint(groups.get(step.target).key,invalid)){
      var absent=missing.computeIfAbsent(step.target,k->new HashSet<>());
      for(var ref:step.owners.keySet())if(!destinations.get(step.target).contains(ref) && absent.add(ref))remaining--;
    }
    if(remaining<0)issues.add("RECORD_REFERENCE_UNRESOLVED");
    for(var step:steps)if(step.target==null && step.conflict && Collections.disjoint(step.key,invalid))
      issues.add("NODE_KEY_REPEATED");
    if(issues.isEmpty() && !inherited && !unattributed && scopes.values().stream().anyMatch(p->!p.minimal()))
      issues.add("KEY_NOT_MINIMAL");
    return new Result(labels,List.copyOf(issues),entered,issues.isEmpty()?relations():null);
  }

  /** Private proof. The file and bundle already bind every ordinal and path to the exact original cells.
   * Keep one bit per unresolved occurrence, never the cells or a list of candidate values. */
  private JsonNode relations(){
    var paths=arr();
    long held=0;
    for(var step:steps){
      var ref=step.reference;
      if(ref==null)continue;
      var index=groups.get(step.target).population.index;
      var unresolved=new BitSet();
      for(int i=0;i<labels.length;i++){
        if(ref.values[i]==null || !groups.containsKey(labels[i]))continue;
        var target=index.get(ref.values[i]);
        // A confirmed copy has one admitted representative. A collision has none.
        // LotGraph.groupKey uses a single LOT identity across groups for versioned files.
        if(target==null || !(versioned?groups.containsKey(labels[target.first]):step.target.equals(labels[target.first])))
          unresolved.set(i);
      }
      held+=unresolved.cardinality();
      paths.addObject().put("node",ref.node).put("step",ref.step)
          .put("ordinals",Base64.getEncoder().encodeToString(unresolved.toByteArray()));
    }
    return paths.isEmpty()?null:obj().put("held",held).set("paths",paths);
  }
}
