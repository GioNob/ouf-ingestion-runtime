package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class RowProvenanceTest {
  private static final String URL = "https://example.test/fonti/uno?pagina=2#scheda";
  private static final String DAY = "2024-02-29";
  private static final String URL_FIELD = "fonte_struttura";
  private static final String DATE_FIELD = "data_consultazione";
  private static final String NAME_IRI = "https://example.test/nome";
  private static final String TYPE_IRI = "https://example.test/tipo";
  private static final String ENVELOPE = "/contracts/rc3/canonical-data-envelope-v1.json";
  private static final String HANDOFF = "/contracts/rc3/handoff-payload-v1.json";
  private static final List<Map<String, String>> RULES = List.of(
      rule(URL_FIELD, "SOURCE_URL", "ROW"), rule(DATE_FIELD, "CONSULTED_ON", "ROW"));

  private final ObjectMapper json = new ObjectMapper();
  private final FrozenContractValidator validator = new FrozenContractValidator(json);
  private final DurablePipelineRepository durable = mock(DurablePipelineRepository.class);
  private final QuarantineService quarantine = mock(QuarantineService.class);
  private final Map<RuntimePorts.DataLakePort.Zone, byte[]> lakeBodies = new EnumMap<>(RuntimePorts.DataLakePort.Zone.class);
  private final Clock clock = Clock.fixed(Instant.parse("2026-11-26T15:30:00Z"), ZoneOffset.UTC);
  private final RuntimePorts.DataLakePort lake = (zone, run, object, content, hash, key) -> {
    lakeBodies.put(zone, content);
    return new RuntimePorts.DataLakePort.Receipt("lake:" + key,true);
  };
  private DurablePipelineRepository.StageCommand staged;

  @BeforeEach void captureStagedHandoff() {
    when(durable.stage(any(),any(),any(),any())).thenAnswer(call -> {
      staged = call.getArgument(0);
      return call.getArgument(3);
    });
  }

  @Test void csvRiportaUnaSolaCoppiaRowAccantoAiDueContributi() throws Exception {
    var handoff = run("1", URL, DAY);
    var normalized = json.readTree(lakeBodies.get(RuntimePorts.DataLakePort.Zone.NORMALIZED));
    var expected = Map.of("version",1,"row",Map.of(
        "sourceUrl", evidence(URL, URL_FIELD), "consultedOn", evidence(DAY, DATE_FIELD)));
    assertThat(handoff.payload().get("propertyProvenance")).isEqualTo(expected);
    assertThat(normalized.get("propertyProvenance")).isEqualTo(json.valueToTree(expected));
    assertThat(handoff.payload().get("canonicalPayload")).isEqualTo(Map.of(NAME_IRI,"Biblioteca",TYPE_IRI,"Cultura"));
    assertThat(handoff.payload().get("publicationRef")).isEqualTo(handoff.bundleRef());
    assertThat(handoff.payload().get("lineageId")).isNotNull();
    assertThat(normalized.path("observedAt").asText()).isEqualTo(clock.instant().toString());
    assertThat(normalized.path("acquiredAt").asText()).isEqualTo(clock.instant().toString());
  }

  @Test void bustePrecedentiECelleVuoteMantengonoLaFormaPrecedente() throws Exception {
    var handoff = run("1", "", " ");
    assertThat(handoff.payload()).doesNotContainKeys("propertyProvenance","publicationRef");
    assertThat(json.readTree(lakeBodies.get(RuntimePorts.DataLakePort.Zone.NORMALIZED)).has("propertyProvenance")).isFalse();
  }

  @Test void unaCellaVuotaLasciaLaSolaEvidenzaPresente() {
    var handoff = run("1", "", DAY);
    assertThat(handoff.payload().get("propertyProvenance")).isEqualTo(Map.of(
        "version",1,"row",Map.of("consultedOn",evidence(DAY,DATE_FIELD))));
  }

  @Test void mappingLocaleEstraneoIgnoratoEPreparazioneSempreDisponibile() {
    byte[] csv = csv(URL, DAY);
    var unpublished = snapshot("1",csv,false);
    var spoofed = new LinkedHashMap<>(unpublished.configuration());
    spoofed.put("provenanceMappings",RULES);
    assertThat(PublishedExecutionMapper.map(copy(unpublished,spoofed)).configuration())
        .doesNotContainKey("provenanceMappings");

    var published = PublishedExecutionMapper.map(snapshot("1",csv,true));
    var pipeline = new CanonicalRecordPipeline(json,validator,durable,quarantine,lake,clock);
    assertThatCode(() -> pipeline.validateConfiguration(published)).doesNotThrowAnyException();
    verifyNoInteractions(durable,quarantine);
    assertThat(lakeBodies).isEmpty();
  }

  @Test void mappingAmbiguoOppureFuoriProiezioneVieneRifiutato() {
    byte[] csv = csv(URL, DAY);
    var snapshot = snapshot("1",csv,true);
    var published = new LinkedHashMap<>(PublishedActivation.map(snapshot.configuration(),"publishedBundle"));
    var next = Map.<String,Object>of("publishedBundle",published);
    for (var rules : List.of(
        List.of(rule(URL_FIELD,"SOURCE_URL","ROW"),rule(DATE_FIELD,"SOURCE_URL","ROW")),
        List.of(rule(URL_FIELD,"SOURCE_URL",NAME_IRI)),
        List.of(rule("colonna_assente","CONSULTED_ON","ROW")))) {
      published.put("provenanceMappings",rules);
      assertThatThrownBy(() -> PublishedExecutionMapper.map(copy(snapshot,next)))
          .hasMessage("ING_PROVENANCE_MAPPING_INVALID");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "https://editor@example.test/p", "ftp://example.test/p", "//example.test/p", "https:///p",
      "https://example.test/p?access_token=segnaposto", "https://example.test/p#password=segnaposto",
      "https://example.test/p?%2561ccess%255Ftoken%253Dsegnaposto",
      "https://example.test/p#%70assword%3Dsegnaposto", "https://example.test/token/segnaposto",
      "https://example.test/p?next=https%3A%2F%2Feditor%40example.test",
      "https://example.test/p#Bearer%20segnaposto",
      "https://example.test/p?code=segnaposto",
      "https://example.test/p#%2563ode%253Dsegnaposto",
      "https://example.test/p?code_verifier=segnaposto",
      "https://example.test/p?authorization_code=segnaposto",
      "https://example.test/p?authorization_code[0]=segnaposto",
      "https://example.test/p?authorization_code%5B0%5D=segnaposto",
      "https://example.test/p?authorization_code%255B0%255D=segnaposto",
      "https://example.test/p#%2561uthorization%255Fcode%253Dsegnaposto",
      "https://example.test/p?authorization_code=%ZZ"
  })
  void urlInvalidoScartaLaRigaConSoloCodiceSicuro(String url) {
    verifyInvalidRow(url,DAY,"ING_PROVENANCE_URL_INVALID");
  }

  @ParameterizedTest
  @ValueSource(strings = {"2026-02-29","2026-11-31","2026-1-01","2026-01-01T00:00:00Z","26/11/2026","0000-01-01"})
  void dataInvalidaScartaLaRigaConSoloCodiceSicuro(String date) {
    verifyInvalidRow(URL,date,"ING_PROVENANCE_DATE_INVALID");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false,true})
  void limiteCellaRowNonImpedisceDiElaborareLaRigaSeguente(boolean xlsx) throws Exception {
    String oversized = "https://example.test/" + "x".repeat(128);
    var rows = List.of(List.of("id","nome","tipo",URL_FIELD,DATE_FIELD),
        List.of("1","Biblioteca","Cultura",oversized,DAY),
        List.of("2","Biblioteca","Cultura",URL,DAY));
    byte[] bytes;
    if (xlsx) {
      try (var wb = new XSSFWorkbook(); var out = new ByteArrayOutputStream()) {
        var sheet = wb.createSheet("oggetti");
        for (int i=0;i<rows.size();i++) {
          var row = sheet.createRow(i);
          for (int j=0;j<rows.get(i).size();j++) row.createCell(j).setCellValue(rows.get(i).get(j));
        }
        wb.write(out);
        bytes = out.toByteArray();
      }
    } else {
      bytes = String.join("\n", rows.stream().map(row -> String.join(";",row)).toList())
          .getBytes(StandardCharsets.UTF_8);
    }
    var mapped = PublishedExecutionMapper.map(snapshot("1",bytes,true));
    var cfg = new LinkedHashMap<>(mapped.configuration());
    cfg.put("maxCellChars",128);
    cfg.put("sheet","oggetti");
    cfg.put("nonBlockingQuarantineReasonCodes",List.of("ING_PROVENANCE_URL_INVALID"));
    var bundle = new ExecutionBundle(mapped.bundleId(),mapped.bundleVersion(),mapped.checksum(),mapped.sourceId(),
        xlsx ? "INTERNAL_MANAGED_XLSX" : "INTERNAL_MANAGED_CSV",mapped.bindingRef(),cfg);
    var pipeline = new CanonicalRecordPipeline(json,validator,durable,quarantine,lake,clock);
    UUID runId = UUID.randomUUID();
    try (var cursor = adapter(bytes).open(bundle,new AdapterSpi.Checkpoint(Map.of()))) {
      var invalid = cursor.next().orElseThrow();
      var rejected = pipeline.process(new CanonicalRecordPipeline.Command(runId,"tabella",invalid.ordinal(),1,
          "managed-tabular-v1",bundle,invalid,"correlazione",cursor.checkpoint().value(),Map.of()));
      assertThat(rejected.succeeded()).isFalse();
      assertThat(rejected.blockingFailure()).isFalse();
      assertThat(lakeBodies).isEmpty();
      verify(durable).recordFailure(eq(runId),eq(invalid.sourceObjectId()),eq(1),eq("managed-tabular-v1"),eq("1"),
          eq("ING_PROVENANCE_URL_INVALID"));

      var valid = cursor.next().orElseThrow();
      var accepted = pipeline.process(new CanonicalRecordPipeline.Command(runId,"tabella",valid.ordinal(),1,
          "managed-tabular-v1",bundle,valid,"correlazione",cursor.checkpoint().value(),Map.of()));
      assertThat(accepted.succeeded()).isTrue();
      assertThat(staged.payload().get("propertyProvenance")).isEqualTo(Map.of("version",1,"row",Map.of(
          "sourceUrl",evidence(URL,URL_FIELD),"consultedOn",evidence(DAY,DATE_FIELD))));
      assertThat(cursor.next()).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false,true})
  void xlsxLeggeIlGiornoCivileERifiutaFormuleEOrePerRiga(boolean date1904) throws Exception {
    byte[] bytes;
    var localDate = LocalDate.of(2024,2,29);
    try (var wb = new XSSFWorkbook(); var out = new ByteArrayOutputStream()) {
      wb.getCTWorkbook().getWorkbookPr().setDate1904(date1904);
      var sheet = wb.createSheet("oggetti");
      var headers = sheet.createRow(0);
      headers.createCell(0).setCellValue("id");
      headers.createCell(1).setCellValue(DATE_FIELD);
      var style = wb.createCellStyle();
      style.setDataFormat(wb.createDataFormat().getFormat("yyyy-mm-dd"));
      var first = sheet.createRow(1);
      first.createCell(0).setCellValue("a");
      var day = first.createCell(1);
      day.setCellValue(localDate.atStartOfDay());
      day.setCellStyle(style);
      var second = sheet.createRow(2);
      second.createCell(0).setCellValue("b");
      second.createCell(1).setCellFormula("1+1");
      var third = sheet.createRow(3);
      third.createCell(0).setCellValue("c");
      var time = third.createCell(1);
      time.setCellValue(localDate.atTime(12,0));
      time.setCellStyle(style);
      wb.write(out);
      bytes = out.toByteArray();
    }
    var cfg = new LinkedHashMap<>(limits(bytes));
    cfg.put("sheet","oggetti");
    cfg.put("identityFields",List.of("id"));
    cfg.put("expectedFieldNames",List.of("id",DATE_FIELD));
    cfg.put("provenanceMappings",List.of(RULES.getLast()));
    var bundle = new ExecutionBundle("bundle","1","sha256:asset","source","INTERNAL_MANAGED_XLSX","object:asset",cfg);
    var evidence = RowProvenance.compile(cfg);
    try (var cursor = adapter(bytes).open(bundle,new AdapterSpi.Checkpoint(Map.of()))) {
      assertThat(evidence.extract(cursor.next().orElseThrow().payload())).isEqualTo(
          Map.of("version",1,"row",Map.of("consultedOn",evidence(DAY,DATE_FIELD))));
      for (int i=0;i<2;i++) {
        var row = cursor.next().orElseThrow();
        assertThatThrownBy(() -> evidence.extract(row.payload())).hasMessage("ING_PROVENANCE_DATE_INVALID");
      }
      assertThat(cursor.next()).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false,true})
  void correzioneDiUnaSolaEvidenzaMantieneIdentitaEValoreERiconsegnaLaPubblicazioneOriginale(boolean urlChanged) {
    var original = run("1",URL,DAY);
    var corrected = run("2",urlChanged ? "https://example.test/fonti/due" : URL,urlChanged ? DAY : "2024-03-01");

    assertThat(corrected.sourceObjectId()).isEqualTo(original.sourceObjectId());
    assertThat(corrected.payload().get("sourceIdentity")).isEqualTo(original.payload().get("sourceIdentity"));
    assertThat(corrected.payload().get("canonicalPayload")).isEqualTo(original.payload().get("canonicalPayload"));
    assertThat(corrected.payload().get("contentHash")).isEqualTo(original.payload().get("contentHash"));
    assertThat(corrected.payload().get("propertyProvenance")).isNotEqualTo(original.payload().get("propertyProvenance"));
    assertThat(corrected.payload().get("publicationRef")).isNotEqualTo(original.payload().get("publicationRef"));
    verifyReplayAfterNewPublication(original,corrected);
  }

  @ParameterizedTest
  @MethodSource("schemaViolations")
  void schemaComuneRifiutaCiascunaViolazioneInEntrambeLeBuste(Consumer<ObjectNode> corrupt) {
    run("1",URL,DAY);
    for (var item : validBodies().entrySet()) {
      ObjectNode body = item.getValue();
      corrupt.accept(body.withObject("/propertyProvenance"));
      assertThatThrownBy(() -> validator.validate(item.getKey(),body))
          .isInstanceOf(FrozenContractValidator.ContractViolation.class)
          .hasMessage("ING_CONTRACT_INVALID");
    }
  }

  static Stream<Arguments> schemaViolations() {
    String exact = "https://example.test/" + "a".repeat(2048 - "https://example.test/".length());
    return Stream.<Consumer<ObjectNode>>of(
        p -> p.remove("row"), p -> p.putObject("row"), p -> p.put("version",2),
        p -> p.putObject("byProperty").putObject(NAME_IRI), p -> p.put("dato_riservato","segnaposto"),
        p -> p.withObject("/row").put("dato_riservato","segnaposto"),
        p -> p.withObject("/row/sourceUrl").put("dato_riservato","segnaposto"),
        p -> p.withObject("/row/sourceUrl").remove("sourceField"),
        p -> p.withObject("/row/sourceUrl").put("sourceField",""),
        p -> p.withObject("/row/sourceUrl").put("sourceField","a".repeat(257)),
        p -> p.withObject("/row/sourceUrl").put("value",exact + "a"),
        p -> p.withObject("/row/sourceUrl").put("value",""),
        p -> p.withObject("/row/sourceUrl").put("value","https://example.test/?token=segnaposto"),
        p -> p.withObject("/row/sourceUrl").put("value","https://example.test/?code=segnaposto"),
        p -> p.withObject("/row/consultedOn").put("value","2026-02-29"),
        p -> p.withObject("/row/consultedOn").put("value","2026-02-28Z")
    ).map(Arguments::of);
  }

  @Test void schemaComuneAccettaILimitiERifiutaChiaviDuplicatePrimaDelBinding() throws Exception {
    run("1",URL,DAY);
    String prefix = "https://example.test/";
    for (var item : validBodies().entrySet()) {
      var value = item.getValue().withObject("/propertyProvenance/row/sourceUrl");
      value.put("sourceField","a".repeat(256));
      value.put("value",prefix + "a".repeat(2048-prefix.length()));
      var body = json.writeValueAsString(item.getValue());
      validator.validateJson(item.getKey(),body);
      for (String key : List.of("propertyProvenance","sourceUrl","sourceField","value","version")) {
        String duplicate = body.replace("\""+key+"\":","\""+key+"\":null,\""+key+"\":");
        assertThat(duplicate).isNotEqualTo(body);
        assertThatThrownBy(() -> validator.validateJson(item.getKey(),duplicate))
            .isInstanceOf(FrozenContractValidator.ContractViolation.class)
            .hasMessage("ING_CONTRACT_INVALID").hasNoCause();
      }
    }
  }

  @Test void rc3RichiedeIlRiferimentoDellaPubblicazioneConEvidenza() {
    run("1",URL,DAY);
    var handoff = validBodies().get(HANDOFF);
    handoff.remove("publicationRef");
    assertThatThrownBy(() -> validator.validate(HANDOFF,handoff))
        .isInstanceOf(FrozenContractValidator.ContractViolation.class);
  }

  private void verifyInvalidRow(String url,String date,String code) {
    var result = process("1",url,date);
    assertThat(result.succeeded()).isFalse();
    assertThat(lakeBodies).isEmpty();
    verify(durable).recordFailure(any(),anyString(),eq(1),eq("managed-tabular-v1"),eq("1"),eq(code));
    verify(quarantine).quarantine(any(),any(),anyString(),eq(code),eq("object:asset"),
        eq("contract-or-mapping:"+code),eq("correlazione"),eq(true));
    verify(durable,never()).stage(any(),any(),any(),any());
  }

  private void verifyReplayAfterNewPublication(DurablePipelineRepository.StageCommand original,
                                                DurablePipelineRepository.StageCommand corrected) {
    var replay = mock(DurablePipelineRepository.class);
    var metrics = mock(IngestionMetrics.class);
    var receiver = mock(RuntimePorts.DurableHandoffPort.class);
    UUID oldId = UUID.fromString((String)original.payload().get("handoffId"));
    UUID newId = UUID.fromString((String)corrected.payload().get("handoffId"));
    when(replay.claim(anyString(),any(),eq(true))).thenReturn(Optional.of(
        new DurablePipelineRepository.ClaimedHandoff(oldId,original.payload(),original.idempotencyKey(),2)),
        Optional.of(new DurablePipelineRepository.ClaimedHandoff(newId,corrected.payload(),corrected.idempotencyKey(),1)),
        Optional.of(new DurablePipelineRepository.ClaimedHandoff(newId,corrected.payload(),corrected.idempotencyKey(),2)),
        Optional.empty());
    when(receiver.deliver(any(),anyMap(),anyString())).thenReturn(new RuntimePorts.DurableHandoffPort.Receipt("udp:ack",true));
    doThrow(new IllegalStateException("ING_ACK_LEASE_MISMATCH")).doNothing()
        .when(replay).acknowledge(eq(newId),anyString(),eq("udp:ack"));
    var dispatcher = new OutboxDispatcher(replay,receiver,metrics,true);
    assertThat(dispatcher.dispatchOne("worker")).isTrue();
    assertThatThrownBy(() -> dispatcher.dispatchOne("worker")).hasMessage("ING_ACK_LEASE_MISMATCH");
    assertThat(dispatcher.dispatchOne("worker")).isTrue();
    assertThat(dispatcher.dispatchOne("worker")).isFalse();
    verify(receiver).deliver(oldId,original.payload(),original.idempotencyKey());
    verify(receiver,times(2)).deliver(newId,corrected.payload(),corrected.idempotencyKey());
  }

  private Map<String,ObjectNode> validBodies() {
    try {
      return Map.of(ENVELOPE,(ObjectNode)json.readTree(lakeBodies.get(RuntimePorts.DataLakePort.Zone.NORMALIZED)),
          HANDOFF,json.valueToTree(staged.payload()));
    } catch (java.io.IOException e) {
      throw new AssertionError(e);
    }
  }

  private DurablePipelineRepository.StageCommand run(String version,String url,String date) {
    assertThat(process(version,url,date).succeeded()).isTrue();
    return staged;
  }

  private CanonicalRecordPipeline.Result process(String version,String url,String date) {
    byte[] csv = csv(url,date);
    var bundle = PublishedExecutionMapper.map(snapshot(version,csv,true));
    try (var cursor = adapter(csv).open(bundle,new AdapterSpi.Checkpoint(Map.of()))) {
      var row = cursor.next().orElseThrow();
      return new CanonicalRecordPipeline(json,validator,durable,quarantine,lake,clock).process(
          new CanonicalRecordPipeline.Command(UUID.randomUUID(),"tabella",1,1,"managed-tabular-v1",bundle,
              row,"correlazione",cursor.checkpoint().value(),Map.of("ordinal",1)));
    }
  }

  private static byte[] csv(String url,String date) {
    return ("id;nome;tipo;"+URL_FIELD+";"+DATE_FIELD+"\n1;Biblioteca;Cultura;"+url+";"+date+"\n")
        .getBytes(StandardCharsets.UTF_8);
  }

  private static ManagedTabularAdapter adapter(byte[] content) {
    return new ManagedTabularAdapter((ref,size,hash) -> content);
  }

  private static ExecutionBundle snapshot(String version,byte[] bytes,boolean withProvenance) {
    var execution = new LinkedHashMap<>(limits(bytes));
    execution.putAll(Map.of("acquisitionMode","INTERNAL_MANAGED_CSV","adapterId","managed-tabular-v1",
        "adapterRuntimeVersion","1.0.0","sourceSchemaRef","schema:1","sourceSchemaId","file",
        "sourceSchemaVersion","1","semanticPublicationSetRef","semantic:1","adapterProfileRef","adapter:1",
        "observationPolicy","ACQUISITION_TIME"));
    var published = new LinkedHashMap<String,Object>();
    published.put("extractionProfile",Map.of("runtime",Map.of("execution",execution,"stagingRef","object:asset",
        "contentHash",ExecutionGatewayClient.hash(bytes),"csvDelimiter",";"),
        "projection",Map.of("FILE",List.of("id","nome","tipo",URL_FIELD,DATE_FIELD))));
    published.put("semanticMapping",Map.of("sourceType",Map.of("sourceId","source","typeCode","FILE"),
        "propertyMappings",List.of(Map.of("sourceField","nome","targetPropertyIri",NAME_IRI),
            Map.of("sourceField","tipo","targetPropertyIri",TYPE_IRI))));
    published.put("sourceObjectIdentityPolicy",Map.of("sourceFields",List.of("id")));
    published.put("changeRepresentationProfile",Map.of("mode","FULL_SNAPSHOT"));
    published.put("dataAccessPolicies",List.of(Map.of("label","OPEN")));
    if (withProvenance) published.put("provenanceMappings",RULES);
    return new ExecutionBundle("bundle",version,ExecutionGatewayClient.hash(bytes),"source","MANAGED",
        null,Map.of("publishedBundle",published));
  }

  private static ExecutionBundle copy(ExecutionBundle snapshot,Map<String,Object> configuration) {
    return new ExecutionBundle(snapshot.bundleId(),snapshot.bundleVersion(),snapshot.checksum(),
        snapshot.sourceId(),snapshot.acquisitionMode(),snapshot.bindingRef(),configuration);
  }

  private static Map<String,Object> limits(byte[] bytes) {
    return Map.of("expectedSize",bytes.length,"expectedHash",ExecutionGatewayClient.hash(bytes),
        "maxRows",10,"maxColumns",10,"maxCellChars",4096);
  }

  private static Map<String,String> rule(String field,String type,String target) {
    return Map.of("type",type,"sourceField",field,"target",target);
  }

  private static Map<String,String> evidence(String value,String field) {
    return Map.of("value",value,"sourceField",field);
  }

  private static final Map<String,Object> MAPPING=Map.of("version",1,"mappings",List.of(
    Map.of("sourceField","consultation","target","ROW","type","CONSULTED_ON")));

  @Test void onlyTheApprovedColumnSuppliesTheCivilDate(){
    var bundle=bundle(Map.of("publishedBundle",Map.of("provenanceMappings",MAPPING)));
    assertThat(RowProvenance.render(bundle,Map.of("consultation","2024-02-29","observedAt","2026-11-30T10:00:00Z")))
      .isEqualTo(Map.of("version",1,"row",Map.of("consultedOn",Map.of("value","2024-02-29","sourceField","consultation"))));
    assertThat(RowProvenance.render(bundle,Map.of("consultation"," "))).isEmpty();
    assertThat(RowProvenance.render(bundle(Map.of("provenanceMappings",MAPPING)),Map.of("consultation","2024-02-29"))).isEmpty();
  }

  @ParameterizedTest @ValueSource(strings={"2025-02-29","2026-11-30T10:00:00Z","2026-1-02"})
  void invalidDatesNeverProduceProvenance(String date){
    var bundle=bundle(Map.of("publishedBundle",Map.of("provenanceMappings",MAPPING)));
    assertThatThrownBy(()->RowProvenance.render(bundle,Map.of("consultation",date))).hasMessage("ING_PROPERTY_PROVENANCE_INVALID");
  }

  @Test void urlIsPreservedAsTextAndEncodedCredentialsAreRejected(){
    var mapping=Map.of("version",1,"mappings",List.of(Map.of("sourceField","citation","target","ROW","type","SOURCE_URL")));
    var bundle=bundle(Map.of("publishedBundle",Map.of("provenanceMappings",mapping)));
    String url="https://"+String.join(".","fixture","invalid")+"/catalogue?page=1";
    assertThat(RowProvenance.render(bundle,Map.of("citation",url))).isEqualTo(
      Map.of("version",1,"row",Map.of("sourceUrl",Map.of("value",url,"sourceField","citation"))));
    assertThatThrownBy(()->RowProvenance.render(bundle,Map.of("citation",url+"&%74oken=fixture")))
      .hasMessage("ING_PROPERTY_PROVENANCE_INVALID");
  }

  @ParameterizedTest @ValueSource(strings={"?passwd=fixture","?%70aSsWd=fixture","#passwd=fixture"})
  void passwordAliasesAreRejectedBeforeProvenanceIsRendered(String suffix){
    var mapping=Map.of("version",1,"mappings",List.of(Map.of("sourceField","citation","target","ROW","type","SOURCE_URL")));
    var bundle=bundle(Map.of("publishedBundle",Map.of("provenanceMappings",mapping)));
    assertThatThrownBy(()->RowProvenance.render(bundle,Map.of("citation","https://fixture.invalid/catalogue"+suffix)))
      .hasMessage("ING_PROPERTY_PROVENANCE_INVALID");
  }

  private static ExecutionBundle bundle(Map<String,Object> config){
    return new ExecutionBundle("bundle","1","fixture","source",VerticalSourceAdapter.MODE,null,config);
  }
}
