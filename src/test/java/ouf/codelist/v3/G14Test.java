package ouf.codelist.v3;

import com.fasterxml.jackson.databind.*;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import static org.junit.jupiter.api.Assertions.*;

class G14Test {
  static final Path PACK=Path.of("contracts/ouf.codelist.v3");
  static final ObjectMapper JSON=new ObjectMapper();

  static List<G14.Entry> read(JsonNode rows) {
    var list=new ArrayList<G14.Entry>();
    for (var row:rows) list.add(new G14.Entry(row.get(0).asText(),row.get(3).asText(),
        JSON.convertValue(row.get(1),String[].class),JSON.convertValue(row.get(2),String[].class)));
    return list;
  }

  static int check(JsonNode group,G14.Tables tables,boolean reverse,int index) {
    var live=read(group.get("active"));
    var past=read(group.get("retired"));
    var engine=new G14(reverse?live.reversed():live,reverse?past.reversed():past,tables);
    var reference=reverse?new G14(live,past,tables):null;
    int errors=0, row=0;
    for (var test:group.get("cases")) {
      var result=engine.classify(test.get(0).asText(),test.get(1).textValue());
      if (!test.get(2).asText().equals(result.kind().name()) || !Objects.equals(test.get(3).textValue(),result.iri())
          || !test.get(4).asText().equals(result.reason().name())) {
        if (++errors<=10) System.out.println("G14 "+index+"/"+row+" "+test.get(4)+" -> "+result.reason());
      }
      assertEquals(result.kind()==G14.Kind.POSITIVE,result.iri()!=null);
      assertEquals(result.kind()==G14.Kind.DOUBT,!result.alternatives().isEmpty());
      assertTrue(result.alternatives().size()<=5);
      if (reverse) assertEquals(reference.classify(test.get(0).asText(),test.get(1).textValue()),result);
      row++;
    }
    return errors;
  }

  @Test void vectors() throws Exception {
    var tables=G14.tables(Files.readAllBytes(PACK.resolve("g14.txt")));
    var totals=new TreeMap<String,Integer>();
    int n=0;
    for (var group:JSON.readTree(PACK.resolve("oracle.json").toFile())) {
      assertEquals(0,check(group,tables,false,n));
      assertEquals(0,check(group,tables,true,n++));
      for (var test:group.get("cases")) totals.merge(test.get(2).asText(),1,Integer::sum);
    }
    assertTrue(n>=2);
    assertEquals(Set.of("NEGATIVE","DOUBT","POSITIVE"),totals.keySet());
    totals.values().forEach(count->assertTrue(count>=200));
  }

  @Test @EnabledIfEnvironmentVariable(named="OUF_G14_CASES",matches=".+")
  void extended() throws Exception {
    var tables=G14.tables(Files.readAllBytes(PACK.resolve("g14.txt")));
    int groups=0, total=0, errors=0;
    try (var reader=Files.newBufferedReader(Path.of(System.getenv("OUF_G14_CASES")))) {
      String line;
      while ((line=reader.readLine())!=null) {
        var group=JSON.readTree(line);
        errors+=check(group,tables,false,groups++);
        total+=group.get("cases").size();
      }
    }
    System.out.println("G14 groups="+groups+" cases="+total+" differences="+errors);
    assertTrue(total>=50000);
    assertEquals(0,errors);
  }

  @Test void orderAndLimits() throws Exception {
    byte[] data=Files.readAllBytes(PACK.resolve("g14.txt"));
    var tables=G14.tables(data);
    data[0]^=1;
    assertThrows(IllegalArgumentException.class,()->G14.tables(data));
    var entries=new ArrayList<G14.Entry>();
    for (int i=9;i>=1;i--) entries.add(new G14.Entry("urn:"+i,"urn:"+i,new String[]{"Duvoria"},new String[0]));
    var engine=new G14(entries,List.of(),tables);
    assertEquals(List.of("urn:1","urn:2","urn:3","urn:4","urn:5"),engine.classify("Duvoria",null).alternatives());
    for (String invalid:List.of("x ".repeat(65),"x".repeat(513)," ".repeat(4097)))
      assertEquals("G14_LIMIT",assertThrows(IllegalArgumentException.class,()->engine.classify(invalid,null)).getMessage());
    assertEquals("strasse",tables.normalize("Straße"));
    assertEquals(1,Neighbors.distance("abcd","acbd",1));
    assertEquals(3,Neighbors.distance("ca","abc",3));
  }

  @Test void isolatedNearRivalAndRetiredNames() throws Exception {
    var tables=G14.tables(Files.readAllBytes(PACK.resolve("g14.txt")));
    var live=new G14.Entry("urn:1","urn:a",new String[]{"Lavora"},new String[]{"p"});
    var old=new G14.Entry("urn:2","urn:b",new String[]{"Ravore"},new String[]{"q"});
    var alias=new G14.Entry("urn:3","urn:a",new String[]{"Zuvori"},new String[]{"p"});
    var engine=new G14(List.of(live),List.of(old,alias),tables);
    assertEquals("urn:1",engine.classify("Zuvori",null).iri());
    assertEquals(G14.Reason.EXACT_RETIRED,engine.classify("Ravore",null).reason());
    assertEquals(G14.Kind.DOUBT,engine.classify("Lavore",null).kind());
    assertEquals("urn:1",engine.classify("Lavore","p").iri());
  }
}
