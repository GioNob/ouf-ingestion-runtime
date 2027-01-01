package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;

class ManagedTabularAdapterTest {
  // Captured with ManagedTabularAdapter and ManagedIdentity from 0437dec, sourceId "source".
  private static final String PLAIN="managed:239a05a0c88e625fcdd6e4a1a636e437657645fa95b1d1f37fc041fd02dd6e6f";
  private static final String PADDED="managed:c0079eb9497eb0ccb0d263a6947055e33762de7aa01f841ff6fc138deaab3c5c";

  @Test void aSlowOpenStillProcessesTheFirstRow(){
    var runs=mock(RunExecutionRepository.class);
    var pipeline=mock(CanonicalRecordPipeline.class);
    var schemas=mock(SchemaSurveillanceService.class);
    var health=mock(RunStateRepository.class);
    var run=UUID.randomUUID();
    var claim=new RunExecutionRepository.Claim(run,"p",Map.of(),1,"worker");
    var bytes="id,name\n1,Alpha\n".getBytes(StandardCharsets.UTF_8);
    var adapter=new ManagedTabularAdapter((ref,size,hash)->{
      try{Thread.sleep(46_000);}catch(InterruptedException e){throw new AssertionError(e);}
      return bytes;
    });
    when(runs.claim(anyString(),any())).thenReturn(Optional.of(claim));
    when(runs.context(run)).thenReturn(new RunExecutionRepository.RunContext("source-1","test"));
    when(runs.bundle(run)).thenReturn(bundle("INTERNAL_MANAGED_CSV",bytes,Map.of(
        "adapterId",adapter.adapterId(),"adapterRuntimeVersion","1.0.0","identityFields",List.of("id"))));
    when(schemas.observe(eq(run),any(),any(),any())).thenReturn(
        new SchemaSurveillanceService.Observation(run,SchemaSurveillanceService.Outcome.MATCH,"hash"));
    when(pipeline.process(any())).thenReturn(new CanonicalRecordPipeline.Result(run,run,run,null));
    new RunExecutionWorker(runs,b->adapter,pipeline,schemas,health).executeOne("worker");
    verify(pipeline).process(argThat(command->command.sequenceNo()==1));
    verify(health).recordSuccess("source-1");
  }

  @Test void historicalUnicodeIdentityMatchesHead(){
    historicalRows("\u00a0A\u0085,Alpha\n",List.of("id"),List.of(PADDED));
    historicalRows("\u00a0\u0085,Alpha\n",List.of("id"),
        List.of("managed:63a4b74d3d25fd4c937fa6d7502abc81a01e93ace63e92c7a26e4dc7229f9205"));
  }

  @Test void historicalUnicodePairStaysDistinctAcrossRestart(){
    historicalRows("A,Alpha\n\u00a0A\u0085,Again\n",List.of("id"),List.of(PLAIN,PADDED));
  }

  @Test void historicalBlankAndShortRowsMatchHead(){
    historicalRows("A,Alpha\n\nB\n",List.of(),List.of(
        "managed:3d62ea35d354e7179d7b1822bdf22d38754028616630d4bc9c4008aec9f43a23",
        "managed:99a25bc503f420baf963ba91dd9fbe1349f797f4acddeff8ac9c84e6522e972a",
        "managed:d3883815839360a68222d66cca0bd59ed7ec85f5567eb4469e127de65698aa09"));
    historicalRows("A,Alpha\nB\n",List.of("id"),List.of(PLAIN,
        "managed:0ed0c66456a44a3eb95d7b3e4a56b3a25b3a6cbbcecb4a7d0064278f1f9b22f5"));
  }

  private void historicalRows(String data,List<String> keys,List<String> expected){
    byte[] bytes=("id,name\n"+data).getBytes(StandardCharsets.UTF_8);
    var b=historicalBundle(bytes,keys);
    AdapterSpi.Checkpoint checkpoint=null;
    for(int offset=0;offset<=expected.size();offset++){
      try(var rows=adapter(bytes).open(b,checkpoint)){
        for(int i=offset;i<expected.size();i++){
          var row=rows.next().orElseThrow();
          assertThat(row.ordinal()).isEqualTo(i+1);
          assertThat(row.sourceObjectId()).isEqualTo(expected.get(i));
          if(i==offset)checkpoint=rows.checkpoint();
        }
        assertThat(rows.next()).isEmpty();
      }
    }
  }

  @Test void historicalErrorsMatchHeadEvenOnResume(){
    for(String last:List.of(""," ,Beta"," A ,Beta","B,Beta,Extra")){
      byte[] bytes=("id,name\nA,Alpha\n"+last+"\n").getBytes(StandardCharsets.UTF_8);
      var b=historicalBundle(bytes,List.of("id"));
      String code=switch(last){
        case " A ,Beta" -> "ING_MANAGED_DUPLICATE_IDENTITY";
        case "B,Beta,Extra" -> "ING_MANAGED_TOO_MANY_COLUMNS";
        default -> "ING_MANAGED_IDENTITY_MISSING";
      };
      for(int offset:List.of(0,1)){
        assertThatThrownBy(()->adapter(bytes).open(b,new AdapterSpi.Checkpoint(Map.of("ordinal",offset))))
            .isInstanceOfSatisfying(AdapterSpi.AdapterException.class,error->{
              assertThat(error.errorClass()).isEqualTo(AdapterSpi.ErrorClass.DATA);
              assertThat(error.code()).isEqualTo(code);
              assertThat(error.getMessage()).isEqualTo(code.equals("ING_MANAGED_IDENTITY_MISSING")
                  ?"Configured identity field is missing":code);
            });
      }
    }
  }

  private ExecutionBundle historicalBundle(byte[] bytes,List<String> keys){
    var b=bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("identityFields",keys));
    return new ExecutionBundle("bundle","1",sha(bytes),"source",b.acquisitionMode(),"object:1",b.configuration());
  }

  @Test void v2ReadsTheSharedRowsAtEveryCheckpoint()throws IOException{
    try(var in=getClass().getResourceAsStream("/csv-row-cases/cases.json")){
      for(var sample:LotJson.parse(in.readAllBytes()).required("cases")){
        var bytes=sample.required("csv").textValue().getBytes(StandardCharsets.UTF_8);
        var expected=sample.required("rows");
        var b=bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("csvDelimiter",sample.required("delimiter").textValue(),
            "maxRows",expected.size()));
        for(int from=0;from<=expected.size();from++){
          var adapter=ManagedTabularAdapter.csvV2((ref,size,hash)->bytes);
          try(var rows=adapter.open(b,new AdapterSpi.Checkpoint(Map.of("ordinal",from)))){
            for(int i=from;i<expected.size();i++){
              var row=rows.next().orElseThrow();
              assertThat(row.ordinal()).isEqualTo(i+1);
              var values=LotJson.arr();
              for(var value:row.payload().values())values.add("".equals(value)?null:(String)value);
              assertThat(values).isEqualTo(expected.get(i).required("cells"));
              assertThat(ManagedTabularAdapter.unreadable(row)).isEqualTo(expected.get(i).has("code"));
            }
            assertThat(rows.next()).isEmpty();
          }
        }
      }
    }
  }

  @Test void v2SingleColumnKeepsQuotedEmptyAndSpaceAcrossRestart(){
    var bytes="id\r\n\r\nA\n\n\"\"\r\n \r\n\n".getBytes(StandardCharsets.UTF_8);
    var b=bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("maxRows",3));
    AdapterSpi.Checkpoint checkpoint=null;
    for(String expected:List.of("A",""," ")){
      var adapter=ManagedTabularAdapter.csvV2((ref,size,hash)->bytes);
      try(var rows=adapter.open(b,checkpoint)){
        var row=rows.next().orElseThrow();
        assertThat(row.payload()).containsEntry("id",expected);
        checkpoint=rows.checkpoint();
        assertThat(checkpoint.value()).containsEntry("ordinal",(int)row.ordinal());
        if(expected.equals(" "))assertThat(rows.next()).isEmpty();
      }
    }
    assertThat(checkpoint.value()).containsEntry("ordinal",3);
  }

  @Test void v2OnlyChecksConfiguredIdentitiesOnIncomingRecords(){
    byte[] bytes="a,b\n7,X\n7,Y\n,Z\n8,W\n".getBytes(StandardCharsets.UTF_8);
    var labels=LotJson.arr().add("all").add("!KEY_REPEATED").add("!KEY_MISSING").add("all");
    var b=historicalBundle(bytes,List.of("a"));
    var adapter=ManagedTabularAdapter.csvV2((ref,size,hash)->bytes,labels);
    try(var rows=adapter.open(b,null)){
      var ids=new HashSet<String>();
      for(int i=0;i<4;i++)assertThat(ids.add(rows.next().orElseThrow().sourceObjectId())).isTrue();
      assertThat(rows.next()).isEmpty();
    }
    labels.set(1,"all");
    assertThatThrownBy(()->adapter.open(b,null)).hasMessage("ING_MANAGED_DUPLICATE_IDENTITY");
  }

  @Test void v2OversizedTextDoesNotLoseNeighbours(){
    var huge="z".repeat(1001);
    var bytes=("id,value,ignored\n1,a,b\n2,"+huge+",b\n3,c,"+huge+"\n"+huge+",d,b\n5,e,b\n").getBytes(StandardCharsets.UTF_8);
    var adapter=ManagedTabularAdapter.csvV2((ref,size,hash)->bytes);
    try(var cursor=adapter.open(bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("identityFields",List.of("id"))),null)){
      assertEquals("1",cursor.next().orElseThrow().payload().get("id"));
      var record=cursor.next().orElseThrow();
      assertEquals(Map.of("cellType","OVERSIZED_TEXT"),record.payload().get("value"));
      // The marker enters the row fingerprint. LotCells then reads it as a missing value.
      assertEquals("OVERSIZED_TEXT",LotJson.parse(MappingInput.selected(List.of("value"),record.payload())).at("/value/cellType").asText());
      assertEquals("c",cursor.next().orElseThrow().payload().get("value"));
      assertTrue(ManagedTabularAdapter.unreadable(cursor.next().orElseThrow()));
      assertEquals(5,cursor.next().orElseThrow().ordinal());
    }
  }

  @Test void v2TrimsOnlyTheIdentity(){
    var bytes="id,name\n\u00a0A\u0085,Alpha\n".getBytes(StandardCharsets.UTF_8);
    var adapter=ManagedTabularAdapter.csvV2((ref,size,hash)->bytes);
    try(var rows=adapter.open(historicalBundle(bytes,List.of("id")),null)){
      var row=rows.next().orElseThrow();
      assertThat(row.sourceObjectId()).isEqualTo(PLAIN);
      assertThat(row.payload()).containsEntry("id","\u00a0A\u0085");
    }
  }

  @Test void csvMakesExactlyOneObjectPerRowAndResumesAfterCheckpoint() throws Exception {
    byte[] bytes="id,name\nA,Alpha\nB,Beta\n".getBytes(StandardCharsets.UTF_8);
    ManagedTabularAdapter adapter=adapter(bytes);
    ExecutionBundle b=bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("identityFields",List.of("id")));
    try(AdapterSpi.RecordCursor c=adapter.open(b,new AdapterSpi.Checkpoint(Map.of("ordinal",1)))){
      AdapterSpi.SourceRecord row=c.next().orElseThrow();
      assertThat(row.payload()).containsEntry("id","B").containsEntry("name","Beta");
      assertThat(c.next()).isEmpty();assertThat(c.checkpoint().value()).containsEntry("ordinal",2);
    }
  }

  @Test void newlyAdmittedRunStartsFromEmptyCheckpoint(){
    byte[] bytes="id,name\nA,Alpha\n".getBytes(StandardCharsets.UTF_8);
    try(var cursor=adapter(bytes).open(bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("identityFields",List.of("id"))),new AdapterSpi.Checkpoint(Map.of()))){
      assertThat(cursor.next().orElseThrow().payload()).containsEntry("name","Alpha");assertThat(cursor.next()).isEmpty();
    }
  }

  @Test void semicolonCsvWithBomAndQuotedDelimiterKeepsTheApprovedFields(){
    byte[] bytes="\uFEFFnome_teatro;precisione_coordinate\r\nTeatro Miela;\"edificio; circa 10 m\"\r\n"
        .getBytes(StandardCharsets.UTF_8);
    var b=bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("csvDelimiter",";","identityFields",List.of()));
    try(var cursor=adapter(bytes).open(b,new AdapterSpi.Checkpoint(Map.of()))){
      var record=cursor.next().orElseThrow();
      assertThat(record.payload()).containsEntry("nome_teatro","Teatro Miela")
          .containsEntry("precisione_coordinate","edificio; circa 10 m");
      assertThat(record.payload()).doesNotContainKey("\uFEFFnome_teatro");
      assertThat(cursor.next()).isEmpty();
    }
  }

  @Test void keyedIdentitySurvivesRowReordering() throws Exception {
    byte[] one="id,name\nA,Alpha\nB,Beta\n".getBytes(StandardCharsets.UTF_8);
    byte[] two="id,name\nB,Beta\nA,Alpha\n".getBytes(StandardCharsets.UTF_8);
    assertThat(ids(one)).containsExactlyInAnyOrderElementsOf(ids(two));
  }

  @Test void duplicateConfiguredIdentityIsRejected() throws Exception {
    byte[] bytes="id,name\nA,Alpha\nA,Again\n".getBytes(StandardCharsets.UTF_8);
    assertThatThrownBy(()->adapter(bytes).open(bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("identityFields",List.of("id"))),new AdapterSpi.Checkpoint(Map.of("ordinal",0))))
      .isInstanceOf(AdapterSpi.AdapterException.class).hasMessage("ING_MANAGED_DUPLICATE_IDENTITY");
  }

  @Test void xlsxUsesExplicitSheetAndNeverEvaluatesFormula() throws Exception {
    byte[] bytes;
    try(var wb=new XSSFWorkbook();var out=new ByteArrayOutputStream()){
      var s=wb.createSheet("objects");s.createRow(0).createCell(0).setCellValue("id");s.createRow(1).createCell(0).setCellFormula("1+1");wb.write(out);bytes=out.toByteArray();
    }
    ExecutionBundle b=bundle("INTERNAL_MANAGED_XLSX",bytes,Map.of("sheet","objects","identityFields",List.of("id")));
    assertThatThrownBy(()->adapter(bytes).open(b,new AdapterSpi.Checkpoint(Map.of("ordinal",0))))
      .isInstanceOf(AdapterSpi.AdapterException.class).hasMessage("ING_MANAGED_FORMULA_FORBIDDEN");
  }

  @Test void wideCsvRemainsOneObjectPerRowWithStableResumeAndFullWidth(){
    for(int columns:List.of(300,400,1024)){
      StringBuilder csv=new StringBuilder();
      for(int c=0;c<columns;c++)csv.append(c==0?"":";").append("campo_").append(c);csv.append('\n');
      for(int r=0;r<3;r++){for(int c=0;c<columns;c++)csv.append(c==0?"":";").append("r").append(r).append("c").append(c);csv.append('\n');}
      byte[] bytes=csv.toString().getBytes(StandardCharsets.UTF_8);
      var b=bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("maxColumns",1024,"csvDelimiter",";"));
      String second;AdapterSpi.Checkpoint checkpoint;
      try(var cursor=adapter(bytes).open(b,new AdapterSpi.Checkpoint(Map.of()))){
        assertThat(cursor.next().orElseThrow().payload()).hasSize(columns);checkpoint=cursor.checkpoint();
        var row=cursor.next().orElseThrow();second=row.sourceObjectId();
        assertThat(row.payload()).containsEntry("campo_"+(columns-1),"r1c"+(columns-1));
      }
      try(var cursor=adapter(bytes).open(b,checkpoint)){
        assertThat(cursor.next().orElseThrow().sourceObjectId()).isEqualTo(second);
        assertThat(cursor.next().orElseThrow().payload()).hasSize(columns);
        assertThat(cursor.next()).isEmpty();
      }
    }
  }

  @Test void extraFieldsAndLateInvalidRowsAreRejectedBeforeAnyCursorIsReturned(){
    for(String csv:List.of("a;b\n1;2;3\n","a;b\n1;2\n3;"+"x".repeat(1001)+"\n")){
      byte[] bytes=csv.getBytes(StandardCharsets.UTF_8);
      assertThatThrownBy(()->adapter(bytes).open(bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("maxColumns",1024,"csvDelimiter",";")),new AdapterSpi.Checkpoint(Map.of())))
          .isInstanceOf(AdapterSpi.AdapterException.class);
    }
    String header=java.util.stream.IntStream.range(0,1025).mapToObj(n->"campo_"+n).collect(java.util.stream.Collectors.joining(";"))+"\n";
    byte[] bytes=header.getBytes(StandardCharsets.UTF_8);
    assertThatThrownBy(()->adapter(bytes).open(bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("maxColumns",1024,"csvDelimiter",";")),new AdapterSpi.Checkpoint(Map.of())))
        .hasMessage("ING_MANAGED_TOO_MANY_COLUMNS");
  }

  @Test void maximumSparseProfileCanBeReadWithoutRetainingAllRows(){
    String header=java.util.stream.IntStream.range(0,1024).mapToObj(n->"campo_"+n).collect(java.util.stream.Collectors.joining(";"))+"\n";
    byte[] bytes=(header+(";".repeat(1023)+"\n").repeat(10000)).getBytes(StandardCharsets.UTF_8);
    long start=System.nanoTime();int count=0;
    var b=bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("maxColumns",1024,"maxRows",10000,"csvDelimiter",";"));
    try(var cursor=adapter(bytes).open(b,new AdapterSpi.Checkpoint(Map.of()))){
      for(var row=cursor.next();row.isPresent();row=cursor.next()){
        assertThat(row.get().payload()).hasSize(1024);count++;
      }
      assertThat(cursor.checkpoint().value()).containsEntry("ordinal",10000);
    }
    assertThat(count).isEqualTo(10000);
    long elapsed=(System.nanoTime()-start)/1_000_000;
    assertThat(elapsed).isLessThan(120_000);
    System.out.println("OUF_WIDE_INGESTION_PROBE={\"columns\":1024,\"rows\":"+count+",\"elapsedMs\":"+elapsed+",\"maxHeapBytes\":"+Runtime.getRuntime().maxMemory()+"}");
  }

  private List<String> ids(byte[] bytes){
    var c=adapter(bytes).open(bundle("INTERNAL_MANAGED_CSV",bytes,Map.of("identityFields",List.of("id"))),new AdapterSpi.Checkpoint(Map.of("ordinal",0)));
    List<String> ids=new ArrayList<>();for(var r=c.next();r.isPresent();r=c.next())ids.add(r.get().sourceObjectId());return ids;
  }
  private ManagedTabularAdapter adapter(byte[] bytes){return new ManagedTabularAdapter((ref,size,hash)->bytes);}
  private ExecutionBundle bundle(String mode,byte[] bytes,Map<String,Object> extra){
    Map<String,Object> c=new HashMap<>(extra);c.put("expectedSize",(long)bytes.length);c.put("expectedHash",sha(bytes));c.putIfAbsent("maxRows",100);c.putIfAbsent("maxColumns",20);c.put("maxCellChars",1000);
    return new ExecutionBundle("bundle","1",sha(bytes),"source-1",mode,"object:1",c);
  }
  private static String sha(byte[] bytes){try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));}catch(Exception e){throw new IllegalStateException(e);}}
}
