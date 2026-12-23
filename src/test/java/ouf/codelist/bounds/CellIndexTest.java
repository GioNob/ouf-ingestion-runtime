package ouf.codelist.bounds;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;
import org.junit.jupiter.api.Test;
import ouf.codelist.v3.G14;
import ouf.codelist.v3.G14.*;
import ouf.codelist.v3.RowIndex;
import ouf.codelist.v3.RowIndex.*;

class CellIndexTest {
  static final LocalDate FIRST=LocalDate.of(2000,1,1);
  static final Period ALWAYS=new Period(null,null);
  static final List<Route> ROUTES=List.of(new Route("x",Criterion.LABEL,List.of()));
  final byte[] lists=Files.readAllBytes(Path.of("contracts/ouf.codelist.v3/g14.txt"));
  final G14.Tables tables=G14.tables(lists);
  CellIndexTest()throws Exception{}

  CellIndex index(List<Concept> concepts){return new CellIndex(tables,lists,"x",ROUTES,Set.of(),ALWAYS,concepts);}
  static Concept concept(int i,Period period,String label){return new Concept("urn:"+i,period,List.of(),Map.of(0,List.of(label)));}
  static String word(int i){return "voce"+(char)('a'+i%26)+(char)('a'+i/26)+"qua";}

  /** Each concept starts ten days after the previous one, so every start opens an interval. */
  static List<Concept> calendar(int intervals){
    var out=new ArrayList<Concept>();
    for(int i=0;i<intervals;i++)out.add(concept(i,new Period(FIRST.plusDays(i*10L),null),word(i)));
    return out;
  }

  @Test void scatteredDatesShareTheirInterval(){
    var concepts=calendar(12);
    var index=index(concepts);
    var random=new Random(388);
    int positive=0;
    for(int n=0;n<2000;n++){
      var values=Map.of("x",word(random.nextInt(12)));
      var date=FIRST.plusDays(random.nextInt(140)-10);
      var expected=new RowIndex(tables,"x",ROUTES,Set.of(),ALWAYS,concepts,date).resolve(values,date);
      assertEquals(expected,index.resolve(values,date));
      if(expected.result().kind()==Kind.POSITIVE)positive++;
    }
    assertTrue(positive>500 && positive<1500);
    assertEquals(13,index.builds());
  }

  @Test void theRetainedIntervalsAreBounded(){
    var index=index(calendar(100));
    for(int n=0;n<300;n++)index.resolve(Map.of("x","voce"),FIRST.plusDays(n*37%100*10L));
    assertEquals(CellIndex.INTERVALS,index.ready());
    var many=new ArrayList<Concept>();
    for(int i=0;i<CellIndex.CONCEPTS/2+1;i++)many.add(concept(i,new Period(FIRST.plusDays(i%5),null),"voce "+Integer.toString(i,36)));
    var large=index(many);
    for(int n=0;n<4;n++)large.resolve(Map.of("x","voce"),FIRST.plusDays(n));
    assertEquals(1,large.ready());
  }

  @Test void aLabelBeyondTheLimitsIsNotReadAgainForEachCell(){
    var concepts=List.of(concept(0,ALWAYS,"Rosso"),
        concept(1,new Period(FIRST,FIRST.plusDays(10)),"verde ".repeat(70)),concept(2,ALWAYS,"Blu"));
    var index=index(concepts);
    for(int n=0;n<20;n++)for(var date:List.of(FIRST.minusDays(1),FIRST.plusDays(n%10))){
      var near=index.resolve(Map.of("x","rosso"),date).result();
      assertEquals(Kind.DOUBT,near.kind());
      assertEquals(List.of("urn:0"),near.alternatives());
      assertEquals(Reason.NONE,index.resolve(Map.of("x","tavolino"),date).result().reason());
    }
    assertEquals(2,index.builds());
    assertThrows(IllegalArgumentException.class,()->new CellIndex(tables,lists,"y",ROUTES,Set.of(),ALWAYS,concepts.subList(0,1))
        .resolve(Map.of("x","rosso"),FIRST));
  }
}
