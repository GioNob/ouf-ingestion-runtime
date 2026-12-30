package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.math.BigDecimal;
import java.util.*;

final class LotParity {
  private static void line(String name,String expected,String observed,String diff){
    System.out.println("| "+name+" | "+expected+" | "+observed+" | "+diff+" |");
  }
  private static JsonNode legacy(String name)throws Exception{
    try(var in=LotParity.class.getResourceAsStream("/ondata1/"+name+".json")){
      return parse(in.readAllBytes());
    }
  }
  private static void compare(String name,JsonNode example){
    var p=plan(name);
    var expected=example.at("/expected/mapping");
    expected.fields().forEachRemaining(e->{
      var leaf=p.fields.get(e.getKey());
      var wanted=e.getValue();
      if("ABSTAIN".equals(str(wanted,"verdetto"))){check(leaf==null);return;}
      check(leaf!=null && wanted.required("dataAccessLabel").equals(leaf.required("dataAccessLabel")));
      if(wanted.hasNonNull("iri"))check(wanted.required("iri").equals(leaf.at("/target/propertyIri")));
      if(!wanted.path("valori").isEmpty())check(wanted.required("valori").equals(JSON.valueToTree(p.maps.get(str(leaf,"valueMapRef")))));
    });
    if(!p.csv){
      check("ATTESA_LOTTO".equals(p.bundle.at("/model/status").asText()));
      line("v2/"+name,"4 campi, attesa","4 campi, attesa senza run","0 sul mapping");
      return;
    }
    String csv=str(example.required("input"),"csv");
    check(digest(csv.getBytes(StandardCharsets.UTF_8)).equals(p.source.at("/observed/fileHash").textValue()));
    var lines=csv.lines().toList();
    String[] headers=lines.getFirst().split(";",-1);
    var triples=example.at("/expected/triples");
    ObjectNode lot=fixture("esempi/esito").required("lot").deepCopy();
    lot.set("scope",p.bundle.required("scope"));
    lot.set("bundleHash",p.bundle.required("bundleHash"));
    for(int i=1;i<lines.size();i++){
      // Frozen cases have no quoting, empty lines or embedded delimiters.
      String[] parts=lines.get(i).split(";",-1);
      check(parts.length==headers.length && !lines.get(i).contains("\""));
      var input=obj();
      for(int k=0;k<parts.length;k++)input.put(headers[k],parts[k]);
      var row=new LotCells(p,Map.of()).read(canonical(input)).put("ordinal",i-1);
      row.set("position",MappingExchange.position(p,lot));
      check(row.path("contributions").size()==1 && !row.path("original").has("collaudo"));
      var c=row.at("/contributions/0");
      var msg=LotHandoff.build(p,lot,row,c,MappingExchange.metadata(lot,row,c)).message();
      var values=msg.at("/payload/canonicalPayload");
      check(values.size()==p.fields.size());
      String subject="<urn:lot:tabella:"+parts[0]+">";
      for(var cell:row.required("cells")){
        check(cell.required("lineageId").equals(msg.at("/item/lineageId")));
        String field=str(cell,"field"),property=str(p.fields.get(field).required("target"),"propertyIri");
        var value=values.required(property);
        if("lista".equals(field)){check(value.equals(input.required(field)));continue;}
        String term="\""+value.asText()+"\"^^<urn:ns:xsd:string>";
        if("voce".equals(field))term="<urn:lot:tabella:liste-condivise:serie:"+parts[1]+":voce:"+value.asText()+">";
        if("peso".equals(field)){
          check(new BigDecimal(str(value,"decimal")).compareTo(new BigDecimal(str(cell,"original")))==0);
          term="\""+str(cell,"original")+"\"^^<urn:ns:xsd:decimal>";
        }
        check(has(triples,arr().add(subject).add("<"+property+">").add(term)));
      }
    }
    line("v2/"+name,"2 contributi da CSV","2 con lineage e RAW INCLUDE",
        switch(name){
          case "decimali" -> "12.50 in RAW, 12.5 canonico OUF";
          case "liste" -> "LIST tecnica OUF, grafo a 35";
          default -> "0 sui valori";
        });
  }
  public static void main(String[] args)throws Exception{
    var manifest=load("impronte");
    check(manifest.size()==51);
    for(var it=manifest.fieldNames();it.hasNext();){
      String name=it.next();
      fixture(name.substring(0,name.length()-5));
    }
    System.out.println("| Caso | Atteso | Osservato Java | Scarto o rinvio |");
    System.out.println("|---|---|---|---|");
    var bundle=fixture("esempi/bundle-attesa");
    for(String name:List.of("array","array-errore","attesa","csv","csv-errore","esclusione","prima","rettifica","decimali","liste")){
      if(!Set.of("decimali","liste").contains(name)){
        var one=legacy("casi-riferimento/"+name);
        rejects(()->new MappingPlan(bundle,archive(one.required("model"),bundle)));
        line("v1/"+name,str(one.required("expected"),"verification"),"rifiutato dal lettore v2","31/32, nessun bundle v2");
      }
      var two=fixture("casi-riferimento/"+name);
      if(Set.of("attesa","decimali","esclusione","liste").contains(name))compare(name,two);
      else{
        rejects(()->new MappingPlan(bundle,archive(two.required("model"),bundle)));
        line("v2/"+name,str(two.required("expected"),"verification"),"nessun abbinamento con bundle attesa","31/32, manca bundle proprio");
      }
    }
    for(String name:List.of("attesa","liste","decimali")){
      check(fixture("esempi/"+name).equals(fixture("casi-riferimento/"+name).required("model")));
      line("v2/esempi/"+name,"modello fissato","identico al modello eseguito","0");
    }
    var oldReasons=legacy("esempi/motivi");
    for(var it=oldReasons.fields();it.hasNext();){
      var entry=it.next();
      var model=legacy("esempi/"+entry.getKey().replace(".json",""));
      rejects(()->new MappingPlan(bundle,archive(model,bundle)));
      var reason=entry.getValue();
      line("v1/"+entry.getKey(),reason.path("code").asText(reason.path("keyword").asText()),
          "v1 respinto dal lettore v2","validazione specifica a 31/32");
    }
    for(String name:List.of("array","attesa","csv","esclusione","prima","rettifica")){
      var model=legacy("esempi/"+name);
      rejects(()->new MappingPlan(bundle,archive(model,bundle)));
      line("v1/esempi/"+name,"lettura storica v1","v1 respinto dal lettore v2","31/32 e regressione v1");
    }
    var reasons=fixture("esempi/motivi");
    for(var it=reasons.fields();it.hasNext();){
      var e=it.next();
      String base=str(e.getValue(),"base");
      var bad=fixture("esempi/"+e.getKey().replace(".json",""));
      String observed;
      if(base.startsWith("bundle-")){
        rejects(()->new MappingPlan(bad,archive(base.substring(7),bad)));
        observed="bundle respinto";
      }else if(base.startsWith("esito")){
        check(!bad.equals(fixture("esempi/"+base)));
        observed="diverso da esito ricalcolato";
      }else if(Set.of("attesa","liste","decimali").contains(base)){
        var candidate=fixture("esempi/bundle-"+base);
        rejects(()->new MappingPlan(candidate,archive(bad,candidate)));
        observed="modello respinto";
      }else observed="rinvio a 31/32";
      line("v2/"+e.getKey(),str(e.getValue(),"error"),observed,"codice specifico al validatore proprietario");
    }
    for(String reason:List.of("","LIST_MISSING","LIST_CHANGED")){
      lot(false,reason);
      line("lotto-sintetico "+reason,"esito completo","uguale incluso H","0");
    }
    lot(true,"");
    line("lotto-duplicato","bloccato","uguale incluso H","0");
    readers();
    numbers();
    line("composizione, numero","E01 Alfa e decimali esatti","verificati","estensione OUF");
    var intent=fixture("intento");
    check(intent.at("/propose/commandKey").equals(intent.at("/reconcile/commandKey")));
    line("intento","stessa chiave","chiave invariata","PROPOSE e riconciliazione a 33");
  }
}
