package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;

/** Pure closure over durable, ordinal-indexed occurrences. No dependency on delivery or promotion. */
final class LotQuality {
  private LotQuality(){}
  record Evidence(String trace,String measure,String duplicate,String original,String distinct){}
  /** A digest in a third of the memory of its text: a file can have a hundred thousand different values in a column. */
  private record Bucket(long a,long b,long c,long d) implements Comparable<Bucket> {
    static Bucket of(JsonNode value){
      String hash=h(value);
      return new Bucket(part(hash,0),part(hash,1),part(hash,2),part(hash,3));
    }
    private static long part(String hash,int n){return Long.parseUnsignedLong(hash,7+16*n,23+16*n,16);}
    @Override public int compareTo(Bucket o){
      int cmp=Long.compareUnsigned(a,o.a);
      if(cmp==0)cmp=Long.compareUnsigned(b,o.b);
      if(cmp==0)cmp=Long.compareUnsigned(c,o.c);
      return cmp==0?Long.compareUnsigned(d,o.d):cmp;
    }
    @Override public String toString(){
      var hex=HexFormat.of();
      return "sha256:"+hex.toHexDigits(a)+hex.toHexDigits(b)+hex.toHexDigits(c)+hex.toHexDigits(d);
    }
  }
  private static final class Metric {
    final Map<Bucket,Integer> histogram=new HashMap<>();
    final TreeMap<String,Integer> warnings=new TreeMap<>();
    final TreeSet<String> residuals=new TreeSet<>();
    final TreeSet<String> changed=new TreeSet<>();
    final Set<Bucket> unmatched=new HashSet<>(), collisions=new HashSet<>(), pending=new HashSet<>();
    final Map<Bucket,String> concepts=new HashMap<>();
    int collisionRows;
    int missing, observations, unmatchedRows, sentinels;
    String reason,lineage,notice,noticeLineage;
    final String description;
    final boolean controlled,v2,third,listed;
    final CodelistV3.Counts rows=new CodelistV3.Counts(),distinct=new CodelistV3.Counts();
    final Set<Bucket> seen=new HashSet<>();
    final Map<Bucket,Set<String>> pairs=new HashMap<>();
    /** @param brief count the values of a column without codelist, and do not list them */
    Metric(JsonNode leaf,boolean brief){
      description=leaf.at("/codelist/descriptionField").textValue();
      controlled=leaf.at("/codelist/rule").isObject();
      listed=!controlled && !(brief && !leaf.has("codelist"));
      v2=CodelistV2Exchange.published(leaf.path("codelist"));
      third=CodelistV2.third(leaf.path("codelist"));
    }
    void add(JsonNode cell,JsonNode row){
      for(var warning:cell.path("warnings"))warnings.merge(warning.asText(),1,Integer::sum);
      if(third){
        var proof=cell.required("resolution");
        var tuple=obj();
        for(var pair:proof.required("originals"))require(tuple.replace(str(pair,"field"),pair.required("original"))==null);
        for(var dep:proof.required("dependsOn"))if(!tuple.has(dep.asText()))tuple.putNull(dep.asText());
        String field=str(cell,"field");
        if(!tuple.has(field))tuple.putNull(field);
        var key=Bucket.of(tuple);
        rows.add(proof,1);
        if(seen.add(key))distinct.add(proof,1);
        if("FIELD_MISSING".equals(str(proof,"reason"))){missing++;return;}
        observations++;
        histogram.merge(key,1,Integer::sum);
        if(!proof.has("iri")){
          unmatched.add(key);
          unmatchedRows++;
          if("DOUBT".equals(str(proof,"class")))pending.add(key);
        }
        return;
      }
      // Older durable traces could carry a date failure even for an absent primary.
      if(v2 && (!cell.hasNonNull("comparison") || "".equals(cell.get("comparison").textValue())
          || "FIELD_MISSING".equals(cell.at("/resolution/reason").asText()))){
        missing++;
        return;
      }
      if(!cell.has("comparison")){missing++;return;}
      var value=cell.path("comparison");
      // In v2 the same spelling can identify different periods or depend on another field.
      var originals=cell.at("/resolution/originals");
      Bucket bucket;
      if(v2){
        require(originals.isArray());
        var tuple=obj();
        for(var pair:originals)require(tuple.replace(str(pair,"field"),pair.required("original"))==null);
        bucket=Bucket.of(tuple);
      }else bucket=Bucket.of(value);
      histogram.merge(bucket,1,Integer::sum);
      observations++;
      if(cell.has("resolution")){
        var resolution=cell.required("resolution");
        if(resolution.has("iri")){
          var iri=str(resolution,"iri");
          var previous=concepts.putIfAbsent(bucket,iri);
          if(previous!=null && !previous.equals(iri))unmatched.add(bucket);
        }else{
          pending.add(bucket);
          if(Set.of("AMBIGUOUS","AMBIGUOUS_CODE","NORMALIZATION_COLLISION").contains(str(resolution,"reason"))){
            collisions.add(bucket);
            collisionRows++;
          }
        }
      }
      if(cell.path("sentinel").asBoolean())sentinels++;
      if(!cell.hasNonNull("value")){
        unmatched.add(bucket);
        unmatchedRows++;
        if(description!=null)for(var dep:row.path("cells")){
          if(description.equals(str(dep,"field")) && dep.path("index").equals(cell.path("index"))
              && dep.path("original").isTextual() && dep.has("comparison"))
            pairs.computeIfAbsent(bucket,k->new HashSet<>()).add(CellWhitespace.trim(str(dep,"original")));
        }
      }
      if(cell.has("listNotice")){
        notice=str(cell,"listNotice");
        noticeLineage=cell.path("lineageId").textValue();
        changed.add(value.asText());
      }
      if(cell.has("review")){
        var order=List.of("UNRESOLVED_CODE","LIST_CHANGED","LIST_MISSING");
        String next=str(cell,"review");
        if(reason==null || order.indexOf(next)>order.indexOf(reason)){
          reason=next;
          lineage=cell.path("lineageId").textValue();
        }
        residuals.add(value.asText());
      }
    }
    void render(String f,ObjectNode out,Evidence refs,ObjectNode evidence){
      var measure=out.withArray("measures").addObject().put("field",f)
          .put("observations",observations).put("missing",missing).put("distinct",histogram.size());
      if(third){
        var summary=measure.putObject("summary").put("contract","ouf.codelist.summary.v3")
            .put("status",rows.negative+rows.doubt==0?"VERIFIED":"VERIFIED_PARTIAL");
        summary.set("rows",rows.json());
        summary.set("distinct",distinct.json());
        summary.put("route","Combinazioni distinte esaminate: "+seen.size()+".")
            .put("meaning","Relazioni confermate: "+rows.positive+".")
            .put("explanation","Esiti negativi: "+rows.negative+". Dubbi: "+rows.doubt+". Mancanti: "+rows.missing+".");
      }
      var dist=measure.putArray("distribution");
      if(listed)histogram.entrySet().stream().sorted(Map.Entry.comparingByKey())
          .forEach(e->dist.addObject().put("bucketHash",e.getKey().toString()).put("count",e.getValue()));
      int ambiguous=collisions.size(),ambiguousRows=collisionRows;
      for(var pair:pairs.entrySet())if(pair.getValue().size()>1){
        ambiguous++;
        ambiguousRows+=histogram.get(pair.getKey());
      }
      measure.putObject("coverage").put("matched",histogram.size()-unmatched.size())
          .put("unmatched",unmatched.size()).put("ambiguous",ambiguous)
          .put("matchedRows",observations-unmatchedRows).put("unmatchedRows",unmatchedRows).put("ambiguousRows",ambiguousRows);
      warnings.forEach((code,count)->out.withArray("anomalies").addObject().put("field",f)
          .put("code",code).put("count",count).put("evidenceRef",refs.trace));
      var proof=evidence.putObject(f).put("sentinels",sentinels);
      if(reason!=null && lineage!=null){
        JsonNode values=JSON.valueToTree(residuals);
        proof.set("distinct",values);
        out.withArray("reviews").addObject().put("field",f).put("reason",reason)
          .put("distinctRef",refs.distinct).put("distinctHash",h(values)).put("originalRef",refs.original)
          .put("lineageId",lineage).put("action","THS_REVIEW");
      }
    }
  }

  static ObjectNode measure(JsonNode bundle,JsonNode lot,JsonNode rows,JsonNode handoffs,Evidence refs,ObjectNode evidence){
    return measure(bundle,lot,rows,handoffs,refs,evidence,null);
  }
  static ObjectNode measure(JsonNode bundle,JsonNode lot,JsonNode rows,JsonNode handoffs,Evidence refs,ObjectNode evidence,
                            JsonNode version){
    return measure(bundle,lot,rows,handoffs,refs,evidence,version,false,LotBulkSettings.SINGLE_BYTES);
  }
  static ObjectNode measure(JsonNode bundle,JsonNode lot,JsonNode rows,JsonNode handoffs,Evidence refs,ObjectNode evidence,
                            JsonNode version,boolean fromTime,int limit){
    return measure(bundle,lot,rows,handoffs,refs,evidence,version,fromTime,limit,null);
  }
  static ObjectNode measure(JsonNode bundle,JsonNode lot,JsonNode rows,JsonNode handoffs,Evidence refs,ObjectNode evidence,
                            JsonNode version,boolean fromTime,int limit,JsonNode state){
    var measured=new Rows(bundle,lot,false,version,fromTime,limit);
    if(!measured.csv)measured.held.index(rows);
    var manifest=new TreeMap<String,JsonNode>();
    for(var msg:handoffs){
      var item=msg.required("item");
      require(lot.equals(msg.required("lot")) && h(msg.required("payload")).equals(str(item,"payloadHash"))
          && manifest.put(str(item,"handoffId"),item)==null);
    }
    if(state!=null && state.has("rowBlocks")){
      for(var page:state.required("pages"))for(var row:LotRowBlocks.page(state,page))measured.add(row);
    }else for(var row:rows)measured.add(row);
    return measured.finish(manifest.size(),h(JSON.valueToTree(manifest.values())),refs,evidence);
  }

  /** The measure of the rows, one at a time and in their order. A row is not kept once added. */
  static final class Rows {
    private final JsonNode bundle,lot;
    private final Map<String,Metric> fields=new LinkedHashMap<>();
    private final Map<String,Integer> excluded=new TreeMap<>();
    private final Set<String> keys=new HashSet<>();
    private final boolean csv,local;
    private final LotRows.Held held;
    private final int limit;
    private final Map<String,JsonNode> groups=new HashMap<>();
    private final Map<String,Map<String,ArrayNode>> localKeys=new HashMap<>();
    private final Map<String,String> keyIssues=new HashMap<>();
    private final Map<String,String> readers=new HashMap<>();
    private final Map<String,CsvKeys.Population> csvKeys=new HashMap<>();
    // The proof that every component is necessary passes to the next edition of the list.
    private final boolean inherited,versioned;
    private final Set<String> blocks=new TreeSet<>();
    private int rows,duplicates,represented;
    private boolean cardinality=true,unattributed;
    private CsvKeys.Population population(JsonNode group){
      return csvKeys.computeIfAbsent(group.path("scope").asText(),k->new CsvKeys.Population());
    }

    Rows(JsonNode bundle,JsonNode lot){this(bundle,lot,false);}
    /** @param brief for the bulk delivery of a file: UDP compares the counts with the rows, and needs no list */
    Rows(JsonNode bundle,JsonNode lot,boolean brief){this(bundle,lot,brief,null);}
    Rows(JsonNode bundle,JsonNode lot,boolean brief,JsonNode version){
      this(bundle,lot,brief,version,false,LotBulkSettings.SINGLE_BYTES);
    }
    Rows(JsonNode bundle,JsonNode lot,boolean brief,JsonNode version,boolean fromTime,int limit){
      versioned=version!=null && version.isObject();
      inherited=versioned && "REPLACE".equals(str(version,"mode"));
      this.bundle=bundle;
      this.lot=lot;
      require(lot.required("scope").equals(bundle.required("scope"))
          && lot.required("revision").equals(bundle.at("/model/revision"))
          && lot.required("bundleHash").equals(bundle.required("bundleHash")));
      csv="CSV".equals(bundle.at("/source/mode").asText());
      held=csv?null:new LotRows.Held(lot.required("scope"),fromTime);
      this.limit=limit;
      for(var l:bundle.path("include"))fields.put(str(l,"field"),new Metric(l,brief && csv));
      local=csv && CsvLocalKey.present(bundle.path("include"));
      if(csv)for(var leaf:bundle.required("include")){
        String reader=leaf.path("reader").asText("IDENTITY");
        readers.put(str(leaf,"field"),reader);
      }
      if(csv)for(var group:bundle.required("groups")){
        groups.put(str(group,"id"),group);
      }
    }
    /** Different values that the outcome lists one by one, over all the columns. */
    long listed(){return fields.values().stream().filter(m->m.listed).mapToLong(m->m.histogram.size()).sum();}

    void add(JsonNode row){
      rows++;
      if(!csv)held.add(row);
      // v1 balances positions without a delivery in excluded. Keep source quarantine distinct from plan rules.
      if(!csv && row.has("quarantine")){excluded.merge(LotRows.PREFIX+str(row,"quarantine"),1,Integer::sum);return;}
      if(csv){
        unattributed |= row.path("unattributed").asBoolean();
        if(row.has("recordScope"))
          csvKeys.computeIfAbsent(row.required("recordScope").asText(),k->new CsvKeys.Population()).observe(str(row,"group"));
      }
      if(row.has("excluded")){excluded.merge(str(row,"excluded"),1,Integer::sum);return;}
      represented++;
      if(row.has("block"))blocks.add(str(row,"block"));
      if(!csv){
        if(row.has("keyHash") && !keys.add(str(row,"keyHash")))duplicates++;
      }else if(row.has("group")){
        String group=str(row,"group");
        var definition=groups.get(group);
        require(definition!=null);
        var names=definition.path("key");
        var identity=LotCells.csvIdentity(definition,bundle.path("nodes"),row.path("original"));
        if(!LotCells.usableIdentity(row.path("cells"),identity)){
          blocks.add("UNUSABLE_IDENTITY");
          if(local)keyIssues.putIfAbsent(group,"KEY_COMPLETENESS_UNIQUENESS");
        }
        if(!names.isEmpty()){
          var tuple=LotCells.csvGroupKey(row.required("original"),names);
          if(tuple.size()!=names.size()){
            blocks.add("UNUSABLE_IDENTITY");
            if(local)keyIssues.putIfAbsent(group,"KEY_COMPLETENESS_UNIQUENESS");
          }else{
            if(local){
              String digest=CsvLocalKey.digest(lot.required("scope"),definition,tuple);
              var prior=localKeys.computeIfAbsent(group,k->new HashMap<>()).putIfAbsent(digest,tuple);
              if(prior!=null && !prior.equals(tuple)){
                blocks.add("INCOMPATIBLE_DRIFT");
                keyIssues.put(group,"CSV_LOCAL_KEY_MISMATCH");
              }
            }
            var fields=CsvKeys.names(names);
            var typed=CsvKeys.tuple(row.required("original"),fields,readers,new HashSet<>(),versioned);
            var population=population(definition);
            if(typed==null)blocks.add("UNUSABLE_IDENTITY");
            else if(population.index.putIfAbsent(typed,new CsvKeys.Origin(fields,rows,null))!=null){
              duplicates++;
              if(local)keyIssues.putIfAbsent(group,"KEY_COMPLETENESS_UNIQUENESS");
            }
          }
        }
      }else require(row.has("block"));
      cardinality &= row.path("cardinality").asBoolean(true);
      for(var cell:row.path("cells"))fields.get(str(cell,"field")).add(cell,row);
    }

    ObjectNode finish(int handoffs,String handoffsHash,Evidence refs,ObjectNode evidence){
      var out=obj().put("contract",MappingPlan.PROFILE.get(2)).put("rows",rows)
          .put("handoffCount",handoffs).put("handoffsHash",handoffsHash);
      out.set("lot",lot);
      for(String k:List.of("measures","anomalies","reviews","results","blocks","excluded"))out.putArray(k);
      if(local && represented==0)blocks.add("QUALITY_FAILED");
      // Only a genuinely unattributed record leaves every scope uncertain.
      if(!inherited && !unattributed && duplicates==0 && blocks.isEmpty())for(var entry:csvKeys.entrySet()){
        if(!entry.getValue().minimal()){
          blocks.add("QUALITY_FAILED");
          if(local)groups.forEach((id,g)->{
            if(entry.getKey().equals(g.path("scope").asText()) && g.path("key").size()>1)
              keyIssues.put(id,"KEY_NOT_MINIMAL");
          });
        }
      }
      out.put("represented",represented).put("duplicateRows",duplicates);
      excluded.forEach((reason,count)->out.withArray("excluded").addObject().put("reason",reason).put("count",count));
      boolean coverage=blocks.isEmpty();
      for(var entry:fields.entrySet()){
        var m=entry.getValue();
        if(m.reason==null && m.notice!=null){
          m.reason=m.notice;
          m.lineage=m.noticeLineage;
          m.residuals.addAll(m.changed);
        }
        if(m.reason!=null && m.lineage==null){coverage=false;blocks.add("QUALITY_FAILED");continue;}
        m.render(entry.getKey(),out,refs,evidence);
      }
      // Keep diagnostics under the existing protected evidence, outside the wire outcome.
      keyIssues.forEach((id,reason)->{
        for(var name:groups.get(id).required("key")){
          var proof=evidence.has(name.asText())?(ObjectNode)evidence.get(name.asText()):evidence.putObject(name.asText());
          proof.withObject("/keyIssues").put(id,reason);
        }
      });
      var rules=new TreeMap<String,String>();
      for(var rule:bundle.path("obligations"))if("INGESTION".equals(str(rule,"owner"))){
        boolean ok=switch(str(rule,"code")){
          case "KEY_COMPLETENESS_UNIQUENESS" -> duplicates==0 && !blocks.contains("UNUSABLE_IDENTITY");
          case "INSTANCE_CARDINALITY" -> cardinality;
          case "VALUE_COVERAGE" -> coverage;
          default -> false;
        };
        if(!ok)blocks.add("OBLIGATION_FAILED");
        rules.put(h(rule),ok?"PASS":"FAIL");
      }
      if((duplicates>0 || !cardinality) && !rules.containsValue("FAIL"))blocks.add("QUALITY_FAILED");
      rules.forEach((hash,status)->out.withArray("results").addObject().put("ruleHash",hash)
          .put("status",status).put("evidenceRef",refs.measure));
      blocks.forEach(code->out.withArray("blocks").addObject().put("code",code)
          .put("evidenceRef",code.equals("OBLIGATION_FAILED") && out.path("duplicateRows").asInt()>0?refs.duplicate:refs.trace));
      out.put("status",blocks.isEmpty()?"COMPLETE":"BLOCKED");
      boolean controlled=CodelistIndexCache.present(bundle.path("include"));
      if(controlled)out.putObject("pendingSummary")
          .put("codes",fields.values().stream().mapToLong(m->m.pending.size()).sum())
          .put("occurrences",fields.values().stream().filter(m->!m.pending.isEmpty()).mapToLong(m->m.third?m.rows.doubt:m.unmatchedRows).sum());
      if(!csv){
        // UDP requires every bucket. Only shorten repeated evidence addresses, relative to
        // the protected journal of this lot. The full values remain in its references object.
        if(!held.fitsMinimum(out,limit)){
          for(String section:List.of("results","blocks","anomalies"))for(var entry:out.required(section)){
            String ref=str(entry,"evidenceRef");
            String key=section.equals("results")?"measure":ref.equals(refs.duplicate)?"duplicate":"trace";
            String pointer="#/references/"+key;
            if(pointer.length()<ref.length())((ObjectNode)entry).put("evidenceRef",pointer);
          }
        }
        out.set("heldRows",held.render(out,limit));
      }
      out.put("outcomeHash",h(out));
      if(fields.values().stream().anyMatch(m->m.third))CodelistV3.validateOutcome(out);
      else CONTRACTS.validate(controlled?CodelistResolver.BASE+"lot-outcome.v1.codelist-v1.schema.json":
          "/ondata2/ouf.lot-outcome.v1.schema.json",baseOutcome(out));
      return out;
    }
  }
  static ObjectNode baseOutcome(ObjectNode out){
    if(!out.has("heldRows"))return out;
    var base=shallow(out);
    CONTRACTS.validate("/ondata2/ouf.held-rows.v1.schema.json",base.remove("heldRows"));
    return base;
  }
}
