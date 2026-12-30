package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class CsvKeyTest {
  private static CsvKeyPart.Tuple key(String value,String reader){
    return CsvKeys.tuple(obj().put("x",value),List.of("x"),Map.of("x",reader),new HashSet<>());
  }

  @Test void formatsShareAnIdentityOnlyWithinTheirValueType(){
    assertEquals(key("007","INTEGER_V1"),key("7,0","DECIMAL_COMMA_V1"));
    assertEquals(key("1.000","INTEGER_GROUP_DOT_V1"),key("1000.00","DECIMAL_DOT_V1"));
    assertEquals(key("\u0085e\u0301","IDENTITY"),key("\u00e9","VALUE_MAP_V2"));
    assertEquals(key("007","VALUE_MAP_V1"),key("007","TEXT_NFC_TRIM_V1"));
    assertNotEquals(key("007","IDENTITY"),key("7","IDENTITY"));
    assertNotEquals(key("7","IDENTITY"),key("7","INTEGER_V1"));
    assertEquals(key("01/01/2026","DATE_DMY_V1"),key("2026-01-01","DATE_ISO_V1"));
    var instant=key("2026-01-01T00:00:00Z","DATETIME_ISO_OFFSET_V1");
    assertEquals(instant,key("2026-01-01 01:00","DATETIME_LOCAL_ROME_V1"));
    assertNotEquals(instant,key("2026-01-01","DATE_ISO_V1"));
    assertEquals(true,key("si","BOOLEAN_IT_V1").parts().getFirst().value());
    assertNull(key("POINT(0 1)","WKT_V1"));
  }

  @Test void localDigestUsesTypeAndValue(){
    var scope=obj().put("tenant","t").put("sourceId","s");
    var group=obj().put("classIri","urn:class");
    var number=CsvLocalKey.digest(scope,group,key("007","INTEGER_V1"));
    assertEquals(number,CsvLocalKey.digest(scope,group,key("7","INTEGER_GROUP_DOT_V1")));
    assertNotEquals(number,CsvLocalKey.digest(scope,group,key("7","IDENTITY")));
  }

  @Test void sameScopeAcrossGroups(){
    var p=LotVectors.plan("liste");
    var groups=((ObjectNode)p.bundle).withArray("groups");
    var row=new LotCells(p,Map.of()).read(canonical(obj().put("sigla","1").put("lista","A").put("voce","X")));
    groups.add(((ObjectNode)groups.get(0)).deepCopy().put("id","another"));
    var rows=arr().add(row).add(row.deepCopy().put("group","another"));
    for(boolean bulk:List.of(false,true)){
      var measure=new LotQuality.Rows(p.bundle,CsvVectors.lot(p),bulk);
      rows.forEach(measure::add);
      var out=measure.finish(0,h(arr()),new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj());
      assertEquals(1,out.required("duplicateRows").intValue());
    }
  }

  private static final Path ROOT=Path.of("contracts/ouf.csv-key.v1");
  @Test void contract()throws Exception{
    assertEquals("sha256:e017b275a59fc014f8d7cf89209dacfd6dd3a0f9c5b889ef3cf84894fbee561e",
        digest(Files.readAllBytes(ROOT.resolve("CONTRATTO.md"))));
    var bytes=Files.readAllBytes(ROOT.resolve("vectors.json"));
    assertEquals("sha256:f76a0d923ab4c401f174d0511732a0878a55acd9ea479436b7047490d0799efd",digest(bytes));
    var doc=parse(bytes);
    var header=doc.at("/conventions/header");
    assertEquals(54,doc.required("cases").size());
    for(var c:doc.required("cases"))for(boolean reverse:List.of(false,true)){
      var plan=doc.required("plans").required(str(c,"plan"));
      var expected=c.required("expect");
      var id=str(c,"id");
      var rows=c.required("rows");
      var check=new CsvKeys(plan,rows.size(),false);
      var ignored=new BitSet();
      c.path("notRecords").forEach(i->ignored.set(i.intValue()));
      for(int n=0;n<rows.size();n++){
        int i=reverse?rows.size()-1-n:n;
        var row=obj();
        for(int j=0;j<header.size();j++)row.put(header.get(j).asText(),rows.get(i).path(j).asText(null));
        check.add(i,row,null,ignored.get(i)?"!NOT_A_RECORD":null);
      }
      var result=check.finish();
      var held=arr();
      for(int i=0;i<rows.size();i++){
        if(CsvKeys.held(result.labels()[i]))held.add(i);
        assertEquals(ignored.get(i),"!NOT_A_RECORD".equals(result.labels()[i]),id);
      }
      assertEquals(expected.required("held"),held,id);
      assertEquals(expected.required("issues"),JSON.valueToTree(result.issues()),id);
      assertEquals(expected.required("code").textValue(),result.code(),id);
      assertEquals(str(expected,"outcome"),result.code()==null?"PASS":result.issues().isEmpty()?"HELD":"REJECT",id);
    }
  }

  @Test void onlyExactConfirmedCopiesKeepTheLowestOrdinal()throws Exception{
    var plan=parse(Files.readAllBytes(ROOT.resolve("vectors.json"))).at("/plans/shared");
    var approval=arr().add("A").add("!IDENTICAL_COPY").add("!NOT_A_RECORD").add("!IDENTICAL_COPY");
    for(boolean identical:List.of(true,false)){
      var check=new CsvKeys(plan,4,true);
      for(int i:List.of(3,1,2,0)){
        var row=obj().put("G","A").put("X","1").put("outside",i==2 || !identical && i==1?"y":"x");
        check.add(i,row,null,approval.get(i).textValue());
      }
      var result=check.finish();
      if(identical)result.verify(approval);
      else{
        assertEquals(0,result.entered());
        assertThrows(CsvKeys.Difference.class,()->result.verify(approval));
      }
    }
    var unconfirmed=new CsvKeys(plan,2,false);
    for(int i=0;i<2;i++)unconfirmed.add(i,obj().put("G","A").put("X","1"),null,null);
    assertArrayEquals(new String[]{"!KEY_REPEATED","!KEY_REPEATED"},unconfirmed.finish().labels());
  }

  @Test void noKeyLeavesIdenticalRecordsIndependent()throws Exception{
    var plan=parse(Files.readAllBytes(ROOT.resolve("vectors.json"))).at("/plans/shared");
    ((ObjectNode)plan.at("/groups/0")).putArray("key");
    var check=new CsvKeys(plan,2,false);
    for(int i=0;i<2;i++)check.add(i,obj().put("G","A").put("X","1"),null,null);
    check.finish().verify(arr().add("A").add("A"));
  }

  @Test void collisionLoad()throws Exception{
    var plan=parse(Files.readAllBytes(ROOT.resolve("vectors.json"))).at("/plans/shared");
    int count=100_000;
    var heap=java.lang.management.ManagementFactory.getMemoryMXBean();
    long peak=0,start=System.nanoTime();
    var check=new CsvKeys(plan,count,false);
    for(int i=0;i<count;i++){
      check.add(i,obj().put("G",i%2==0?"A":"B").put("X","same").put("Y",String.valueOf(i)),null,null);
      if(i%256==0)peak=Math.max(peak,heap.getHeapMemoryUsage().getUsed());
    }
    var result=check.finish();
    assertEquals(0,result.entered());
    assertTrue(Arrays.stream(result.labels()).allMatch("!KEY_REPEATED"::equals));
    System.out.printf("CSV 100000 %d ms peak %d KiB%n",(System.nanoTime()-start)/1000000,peak/1024);
  }
}
