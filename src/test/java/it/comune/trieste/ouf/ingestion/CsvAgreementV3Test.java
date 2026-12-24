package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

/**
 * The candidates and grants come from CsvAgreementV3Test in Onboarding, from synthetic data. Every
 * file goes through the checks of CHECK and INSTALL and then through a whole lot. UDP keeps the
 * messages and the outcome written here: rebuild them with -Dcsv.agreement.write=true.
 */
class CsvAgreementV3Test {
  static final Path ROOT=Path.of("src/test/resources/csv-agreement-v3");

  static Stream<String> cases()throws Exception{
    try(var files=Files.list(ROOT)){
      return files.map(p->p.getFileName().toString()).filter(p->p.endsWith(".json") && !p.equals("index.json"))
          .map(p->p.substring(0,p.length()-5)).sorted().toList().stream();
    }
  }

  private static final class Artifacts extends JdbcTemplate {
    final Map<String,byte[]> stored=new HashMap<>();
    Artifacts(JsonNode index,JsonNode proofs){
      stored.put(str(index.required("manifest"),"indexHash"),canonical(without(index.required("manifest"),"indexHash")));
      for(var page:index.required("pages"))stored.put(h(page),canonical(page));
      for(var entry:proofs.properties())stored.put(entry.getKey(),canonical(entry.getValue()));
    }
    @Override @SuppressWarnings("unchecked")
    public <T> List<T> query(String sql,RowMapper<T> mapper,Object... args){
      var value=stored.get(args[2]);
      return value==null?List.of():List.of((T)value);
    }
  }

  @ParameterizedTest @MethodSource("cases")
  void everyCandidateRunsAWholeLot(String name)throws Exception{
    var fixture=parse(Files.readAllBytes(ROOT.resolve(name+".json")));
    var candidate=(ObjectNode)fixture.required("candidate");
    var grant=fixture.at("/grant/grant");
    assertEquals(h(candidate),str(grant,"candidateHash"));
    // The same door the candidate comes through, before anything reads it.
    if(CodelistV2Exchange.selected(candidate.required("evidence")))
      CodelistV2Exchange.request("CHECK_I",candidate,List.of());
    var cache=new CodelistIndexCache(new Artifacts(parse(Files.readAllBytes(ROOT.resolve("index.json"))),
        fixture.required("artifacts")),true);
    cache.v3=true;
    var archive=MappingAuthority.candidateArchive(candidate,grant);
    var gateway=new MappingActivation.Gateway(candidate,str(archive.scope(),"tenant"));
    var execution=PublishedExecutionMapper.map(gateway.mappingPublication(gateway.active).execution());
    var plan=new MappingPlan(candidate.required("mapping"),archive,execution,true,cache,true);
    MappingInstallation.checkNative(candidate.required("publication"),plan);

    var lot=grant.required("lot");
    var client=new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused"){
      @Override byte[] lotCsv(ExecutionBundle b,LotCredentials credentials,String scope){
        var bytes=str(fixture,"csv").getBytes(StandardCharsets.UTF_8);
        verifyCsv(bytes,bytes.length,(String)b.configuration().get("expectedHash"));
        return bytes;
      }
    };
    var page=MappingInput.page(lot,plan,plan.execution,grant,null,client,null);
    assertTrue(page.closed());
    ((ObjectNode)page.position()).put("acquiredAt","2026-01-02T00:01:00Z");
    var rows=arr();
    var messages=arr();
    var raws=arr();
    var asset=candidate.required("asset");
    for(var input:page.records()){
      int ordinal=rows.size();
      var row=new LotCells(plan,MappingInput.listChanges(grant)).read(input.original()).put("ordinal",ordinal);
      assertFalse(row.has("block"),name+" row "+ordinal);
      assertEquals(asset.at("/rowHashes/"+ordinal),row.required("rawHash"));
      assertEquals(asset.at("/rowGroups/"+ordinal),row.required("group"));
      row.set("position",page.position());
      raws.add(parse(input.original()));
      for(var part:row.required("contributions")){
        var metadata=LotSource.metadata(lot,row,part,(type,id,bytes,key)->obj()
            .put("objectRef","lake://"+UUID.nameUUIDFromBytes(canonical(arr().add(key)))).put("contentHash",digest(bytes))
            .put("state","VERIFIED").put("durable",true).put("typeCode",type));
        var message=LotHandoff.build(plan,lot,row,part,metadata).message();
        if(plan.localKey)CsvLocalKey.verifyMessage(plan.bundle,row.required("original"),asset,message,lot,plan.access.labels());
        messages.add(message);
      }
      rows.add(row);
    }
    var outcome=LotQuality.measure(plan.bundle,lot,rows,messages,
        new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj());
    assertEquals("COMPLETE",str(outcome,"status"),()->outcome.required("blocks").toString());
    assertEquals(rows.size(),outcome.required("represented").intValue());
    // The person approved these counts. The lot must find the same ones in the same file.
    for(var measure:outcome.required("measures")){
      var leaf=plan.fields.get(str(measure,"field"));
      if(!leaf.at("/codelist/rule").isObject())continue;
      var receipt=fixture.required("artifacts").required(leaf.at("/codelist/verification/receiptHash").asText());
      for(String bucket:List.of("rows","distinct"))
        assertEquals(h(receipt.required(bucket)),h(measure.at("/summary/"+bucket)),name+" "+bucket);
    }

    var result=obj();
    result.set("lot",lot);
    result.set("rows",raws);
    result.set("handoffs",messages);
    result.set("outcome",outcome);
    var file=ROOT.resolve("lots/"+name+".json");
    if(Boolean.getBoolean("csv.agreement.write")){
      Files.createDirectories(file.getParent());
      Files.write(file,canonical(result));
    }
    assertEquals(h(parse(Files.readAllBytes(file))),h(result));
  }

  /** The person confirmed day/month/year: the calendar date is stored, the cell of the file is kept. */
  @Test
  void italianDatesBecomeCalendarDates()throws Exception{
    var lot=parse(Files.readAllBytes(ROOT.resolve("lots/dated-dmy.json")));
    var dates=new ArrayList<String>();
    for(var message:lot.required("handoffs"))for(var field:List.of("scadenza","chiusura"))
      if(message.at("/payload/canonicalPayload").has("urn:fixture:prisma:"+field))
        dates.add(message.at("/payload/canonicalPayload").get("urn:fixture:prisma:"+field).textValue());
    assertTrue(dates.containsAll(List.of("1999-10-22","2026-04-03","2024-02-29","2025-11-12")),dates::toString);
    assertTrue(dates.stream().allMatch(d->d.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")),dates::toString);
    assertEquals("22/10/1999",lot.at("/rows/0/scadenza").textValue());
    assertEquals(" 12-11-2025 ",lot.at("/rows/4/chiusura").textValue());
  }

  @ParameterizedTest @ValueSource(strings={"/target/schemeIri","/target/level","/indexHash","/unmatchedPolicy"})
  void onePropertyKeepsOneVocabulary(String path)throws Exception{
    var mapping=parse(Files.readAllBytes(ROOT.resolve("shared-vocabulary.json"))).at("/candidate/mapping");
    var shared=mapping.required("include").valueStream()
        .filter(l->"urn:fixture:property".equals(l.at("/target/propertyIri").asText())).toList();
    assertEquals(2,shared.size());
    Map<String,JsonNode> columns=Map.of("voce",obj().put("type","string"),"categoria",obj().put("type","string"));
    CsvPropertyConflict.checkLeaves(shared.get(0),shared.get(1),columns);
    int cut=path.lastIndexOf('/');
    ((ObjectNode)shared.get(1).at("/codelist/rule"+path.substring(0,cut))).put(path.substring(cut+1),"urn:other");
    assertEquals("CSV_PROPERTY_MATERIALIZATION_CONFLICT",assertThrows(CsvPropertyConflict.class,
        ()->CsvPropertyConflict.checkLeaves(shared.get(0),shared.get(1),columns)).getMessage());
  }
}
