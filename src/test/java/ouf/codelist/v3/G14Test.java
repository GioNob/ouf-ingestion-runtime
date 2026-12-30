package ouf.codelist.v3;

import com.fasterxml.jackson.databind.*;
import java.nio.file.*;
import java.time.LocalDate;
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

  private static G14.Entry entry(String iri,String label,String... parents) {
    return new G14.Entry(iri,iri,new String[]{label},parents);
  }

  @Test void doubtOffersEveryPlausibleEntryInOrder() throws Exception {
    var tables=G14.tables(Files.readAllBytes(PACK.resolve("g14.txt")));
    var composite=entry("urn:9","Duvoria del Zantico","p");
    var longer=entry("urn:8","Duvoria Zantico Belusco","p");
    var one=entry("urn:1","Duvorie","q");
    var two=entry("urn:2","Duvorio","q");
    var engine=new G14(List.of(composite,entry("urn:7","Zantico","p"),entry("urn:6","Belusco","p")),
        List.of(one,two,entry("urn:3","Duvoria Zantico Rem","q")),tables);
    // The similar names decide the outcome, the longer name that contains the text comes first.
    var result=engine.classify("Duvoria",null);
    assertEquals(G14.Reason.MULTIPLE,result.reason());
    assertEquals(List.of("urn:9","urn:1","urn:2"),result.alternatives());
    // A name of another context, then the entries of this one.
    engine=new G14(List.of(composite,longer,entry("urn:1","Duvoria","q"),entry("urn:4","Zantico","p")),List.of(),tables);
    result=engine.classify("Duvoria","p");
    assertEquals(G14.Reason.OUTSIDE_CONTEXT,result.reason());
    assertEquals(List.of("urn:1","urn:9"),result.alternatives());
    // A word of the text that an entry leaves out counts as an error.
    var both=entry("urn:2","Duvoria Moelano");
    engine=new G14(List.of(both,entry("urn:1","Moelro")),List.of(),tables);
    result=engine.classify("Dnuvoria Moelno",null);
    assertEquals(List.of("urn:2","urn:1"),result.alternatives());
    // More than five: an entry in force is never cut to keep a ceased one that is as near.
    var past=new ArrayList<G14.Entry>();
    for (String end:List.of("a","b","c","d","e","f")) past.add(entry("urn:a:"+end,"Lumizor"+end));
    result=new G14(List.of(entry("urn:z","Lumizorg")),past,tables).classify("Lumizor",null);
    assertEquals("urn:z",result.alternatives().getFirst());
    assertEquals(5,result.alternatives().size());
  }

  @Test void searchForTheOfferNeverChangesTheOutcome() throws Exception {
    var tables=G14.tables(Files.readAllBytes(PACK.resolve("g14.txt")));
    var words=new ArrayList<String>();
    for (char c='a';c<'s';c++) words.add("kovar"+c);
    String text=String.join(" ",words);
    // Eighteen words, each near all the others: their assignment is beyond the limit of the engine.
    var heavy=entry("urn:3",String.join(" ",words.reversed())+" zantico");
    var first=entry("urn:1",text.replaceFirst(" ",""));
    var last=entry("urn:2",text.substring(0,text.lastIndexOf(' '))+words.getLast());
    var result=new G14(List.of(first,last,heavy),List.of(),tables).classify(text,null);
    assertEquals(G14.Reason.MULTIPLE,result.reason());
    assertEquals(List.of("urn:1","urn:2"),result.alternatives());
  }

  @Test void columnsVoteWhenTheyDisagree() throws Exception {
    var tables=G14.tables(Files.readAllBytes(PACK.resolve("g14.txt")));
    var always=new RowIndex.Period(null,null);
    var entries=new ArrayList<RowIndex.Concept>();
    for (int i=1;i<=6;i++) entries.add(new RowIndex.Concept("urn:"+i,always,List.of(),Map.of(0,List.of("x"),1,List.of("c"+i),2,List.of("k"+i))));
    var routes=new ArrayList<RowIndex.Route>();
    for (String field:List.of("group","code","key")) routes.add(new RowIndex.Route(field,RowIndex.Criterion.NOTATION,List.of()));
    var index=new RowIndex(tables,"key",routes,Set.of(),always,entries,LocalDate.of(2026,1,1));
    var result=index.resolve(Map.of("group","x","code","c6","key","k5"),LocalDate.of(2026,1,1)).result();
    assertEquals(G14.Reason.CONFLICTING_EVIDENCE,result.reason());
    assertEquals(List.of("urn:5","urn:6","urn:1","urn:2","urn:3"),result.alternatives());
  }
}
