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

/** Within its bounds the engine is the oracle: whatever it finds must stay open here. */
class CellBoundsTest {
  static final LocalDate DAY=LocalDate.of(2024,1,1);
  static final Period ALWAYS=new Period(null,null);
  static final List<Route> ROUTES=List.of(new Route("x",Criterion.LABEL,List.of()));
  final byte[] lists=Files.readAllBytes(Path.of("contracts/ouf.codelist.v3/g14.txt"));
  final Tables tables=G14.tables(lists);
  CellBoundsTest()throws Exception{}

  static final String[] POOL={"commercio","dettaglio","attività","fiori","acqua","scuola","materna","non","senza","di","del","il",
      "2","24","B","casa","case","caso","ristorante","ristorazione","vendita","ambulante","servizi","sociali","pubblico","tel"};

  static String phrase(Random random,int n){
    var out=new StringJoiner(" ");
    for(int i=0;i<n;i++)out.add(POOL[random.nextInt(POOL.length)]);
    return out.toString();
  }
  static String damaged(Random random,String text){
    var s=new StringBuilder(text);
    for(int n=random.nextInt(4);n>0 && s.length()>2;n--){
      int i=random.nextInt(s.length()-1);
      switch(random.nextInt(6)){
        case 0 -> s.deleteCharAt(i);
        case 1 -> s.insert(i,(char)('a'+random.nextInt(26)));
        case 2 -> s.setCharAt(i,"01358 .-'à".charAt(random.nextInt(10)));
        case 3 -> { char c=s.charAt(i); s.setCharAt(i,s.charAt(i+1)); s.setCharAt(i+1,c); }
        case 4 -> s.insert(i,' ');
        default -> {
          int end=s.indexOf(" ",i);
          if(end>i)s.replace(i,end,".");
        }
      }
    }
    return s.toString();
  }

  @Test void nothingFoundByTheEngineIsEverExcluded(){
    var random=new Random(388);
    int found=0,excluded=0;
    for(int round=0;round<1500;round++){
      var concepts=new ArrayList<Concept>();
      var labels=new ArrayList<String>();
      for(int i=0;i<5;i++){
        labels.add(phrase(random,1+random.nextInt(round%3==0?20:4)));
        var period=i==4?new Period(null,LocalDate.of(2020,1,1)):ALWAYS;
        concepts.add(new Concept("urn:"+i,period,List.of(),Map.of(0,List.of(labels.get(i)))));
      }
      var index=new RowIndex(tables,"x",ROUTES,Set.of(),ALWAYS,concepts,DAY);
      var bounds=new CellBounds(tables,lists,"x",ROUTES,ALWAYS,concepts);
      for(int n=0;n<20;n++){
        String text=damaged(random,random.nextInt(4)==0?phrase(random,1+random.nextInt(40)):labels.get(random.nextInt(5)));
        if(random.nextInt(3)==0)text+=" "+phrase(random,random.nextInt(12));
        Outcome expected;
        try{
          assertEquals(tables.normalize(text),bounds.key(text));
          expected=index.resolve(Map.of("x",text),DAY);
        }catch(IllegalArgumentException stop){continue;}
        var open=bounds.resolve(Map.of("x",text),DAY).result();
        assertNotEquals(Kind.POSITIVE,open.kind());
        if(open.kind()==Kind.NEGATIVE){
          excluded++;
          assertEquals(Kind.NEGATIVE,expected.result().kind());
          continue;
        }
        if(expected.result().kind()==Kind.NEGATIVE)continue;
        found++;
        var ids=new HashSet<>(expected.result().alternatives());
        if(expected.result().iri()!=null)ids.add(expected.result().iri());
        assertTrue(open.alternatives().containsAll(ids));
      }
    }
    assertTrue(found>5000 && excluded>1000,found+" "+excluded);
  }

  @Test void searchLimitsAndOtherColumns(){
    var routes=List.of(new Route("x",Criterion.LABEL,List.of()),new Route("x",Criterion.NOTATION,List.of()),
        new Route("y",Criterion.LABEL,List.of()));
    var concepts=List.of(new Concept("urn:a",ALWAYS,List.of(),Map.of(0,List.of("Rosso"),1,List.of("A1"),2,List.of("Caldo"))),
        new Concept("urn:b",ALWAYS,List.of(),Map.of(0,List.of("Blu"),1,List.of("B1"),2,List.of("Freddo"))),
        new Concept("urn:c",new Period(LocalDate.of(2030,1,1),null),List.of(),Map.of(0,List.of("Verde"))));
    var bounds=new CellBounds(tables,lists,"x",routes,new Period(null,LocalDate.of(2025,1,1)),concepts);
    String filler="il ".repeat(70);
    var rows=new String[][]{{filler+"rosso",null,"WEAK"},{filler+"rosso","freddo","WEAK"},{filler+"rosso",filler+"freddo","CONFLICTING_EVIDENCE"},
        {filler+"viola",filler+"freddo","NONE"},{filler+"verde",null,"NONE"},{null,filler+"freddo","FIELD_MISSING"},
        {"rosso","freddo","CONFLICTING_EVIDENCE"},{"A1",filler+"caldo","WEAK"},{"A1",null,"WEAK"},{"\\ud800",null,"NONE"}};
    for(var row:rows){
      var values=new HashMap<String,String>();
      values.put("x",row[0]);
      values.put("y",row[1]);
      var result=bounds.resolve(values,DAY).result();
      assertEquals(row[2],result.reason().name());
      assertEquals(result.kind()==Kind.DOUBT,!result.alternatives().isEmpty());
      assertEquals(Reason.RULE_OUT_OF_PERIOD,bounds.resolve(values,LocalDate.of(2026,1,1)).result().reason());
    }
  }

  @Test void thousandsOfLongTextsStayCheap(){
    var random=new Random(1);
    var concepts=new ArrayList<Concept>();
    for(int i=0;i<8000;i++)concepts.add(new Concept("urn:"+i,ALWAYS,List.of(),Map.of(0,List.of(phrase(random,3+random.nextInt(30))+" "+i))));
    var bounds=new CellBounds(tables,lists,"x",ROUTES,ALWAYS,concepts);
    long start=System.nanoTime();
    for(int i=0;i<200;i++){
      var text=new StringJoiner(" ");
      for(int k=0;k<80;k++)text.add(Long.toString(random.nextLong(1L<<40),36).replaceAll("[0-9]","q"));
      assertEquals(Reason.NONE,bounds.resolve(Map.of("x",text.toString()),DAY).result().reason());
    }
    long each=(System.nanoTime()-start)/200000;
    System.out.println("BOUNDS concepts=8000 longText us="+each);
    assertTrue(each<50000);
  }
}
