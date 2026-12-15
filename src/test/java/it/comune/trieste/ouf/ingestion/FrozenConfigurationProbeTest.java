package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.Test;

class FrozenConfigurationProbeTest {
  private final ObjectMapper json=new ObjectMapper();
  private final byte[] csv="\ufeffid;name\r\n1;Town Hall\r\n2;Library\r\n".getBytes(StandardCharsets.UTF_8);
  private int reads,semanticChecks;

  @Test void csv130IriAndEmptyBitemporalPropertiesReachTheManagedProbe(){
    var v=CsvLocalKeyTest.vector("V3");
    var published=v.withObject("/revision2/configuration");
    var frozen=LotJson.obj();
    frozen.set("bundle",published.deepCopy());
    for(String section:List.of("extractionProfile","semanticMapping","sourceObjectIdentityPolicy",
        "changeRepresentationProfile","dataAccessPolicies","semanticReferenceBindings"))
      frozen.set(section,published.required(section).deepCopy());
    // The pre-publication probe has its own managed identity envelope.
    frozen.withObject("/sourceObjectIdentityPolicy").put("strategy","MANAGED_DETERMINISTIC")
        .put("normalizationRuleRef","normalization://managed-file/asset-row-ordinal-v1");
    frozen.withObject("/extractionProfile/runtime").put("rowIdentityBasis","ASSET_AND_ROW_ORDINAL");
    var material=frozen.at("/extractionProfile/runtime/udp/materialization");
    assertThat(material.required("bitemporalProperties")).isEqualTo(LotJson.arr());
    assertThat(material.at("/properties/0/datatype").asText()).isEqualTo("http://www.w3.org/2001/XMLSchema#string");
    Map<String,Object> input=new LinkedHashMap<>();
    input.put("sourceId",v.required("sourceId").asText());
    input.put("onboardingVersionId",published.required("createdFromOnboardingVersion").asText());
    input.put("state","APPROVED");
    input.put("configuration",json.convertValue(frozen,Map.class));
    rehash(input);
    byte[] data=v.required("csv").asText().getBytes(StandardCharsets.UTF_8);
    var probe=new FrozenConfigurationProbe(json,(ref,size,hash)->data,new RuntimePorts.SemanticPort(){
      public void preflight(Collection<String> refs){assertThat(refs).hasSize(published.required("semanticRefs").size());}
    });
    assertThat(probe.probe(input)).containsEntry("validatedRows",2L);
  }

  @Test void frozenHashUsesUtf8ForActualCsvColumnNames(){
    byte[] data="id;name😀\r\n1;Town Hall\r\n".getBytes(StandardCharsets.UTF_8);
    var c=candidate();
    var cfg=configuration(c);
    cfg.put("extractionProfile",Map.of("runtime",runtime(c),"projection",Map.of("PLACE",List.of("id","name😀"))));
    PublishedActivation.map(cfg,"semanticMapping").put("propertyMappings",List.of(
        Map.of("sourceField","name😀","targetPropertyIri","https://example.test/name","transform","IDENTITY")));
    execution(c).put("expectedSize",data.length);
    runtime(c).put("contentHash",ExecutionGatewayClient.hash(data));
    String hash=LotJson.h(json.valueToTree(cfg));
    c.put("configurationHash",hash);
    var result=new FrozenConfigurationProbe(json,(ref,size,digest)->data,semantics()).probe(c);
    assertThat(result).containsEntry("configurationHash",hash).containsEntry("validatedRows",1L);
  }

  @Test void realCsvMapperAndFrozenOutputContractsValidateAllRowsWithoutPersistence(){
    var proof=probe().probe(candidate());
    assertThat(proof).containsEntry("status","PASS").containsEntry("validatedRows",2L).containsEntry("attestationSubmitted",false);
    assertThat(reads).isEqualTo(1);assertThat(semanticChecks).isEqualTo(1);
  }
  @Test void nativeSemanticReferencesBeyond32PassCompatibilityAttestation(){
    for(int count:List.of(21,32,33,1024)){
      reads=0;semanticChecks=0;var c=candidate();var refs=new ArrayList<String>();
      for(int i=0;i<count;i++)refs.add("urn:native:"+i+"@1");
      PublishedActivation.map(configuration(c),"semanticMapping").put("semanticRefs",refs);rehash(c);
      RuntimePorts.SemanticPort exact=new RuntimePorts.SemanticPort(){public void preflight(Collection<String> actual){semanticChecks++;assertThat(actual).containsExactlyElementsOf(refs);}};
      var candidateProbe=new FrozenConfigurationProbe(json,objects(),exact);
      assertThat(candidateProbe.probe(c)).containsEntry("semanticBindingCount",count).containsEntry("validatedRows",2L);assertThat(reads).isOne();assertThat(semanticChecks).isOne();
    }
  }
  @Test void tamperedFrozenConfigurationFailsBeforeNetwork(){
    var c=candidate();configuration(c).put("changed",true);
    assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_COMPAT_CONFIGURATION_HASH_MISMATCH");
    assertThat(reads+semanticChecks).isZero();
  }
  @Test void draftCannotGenerateACompatibilityProof(){
    var c=candidate();c.put("state","DRAFT");
    assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_COMPAT_VERSION_NOT_FROZEN");
    assertThat(reads+semanticChecks).isZero();
  }
  @Test void unsupportedAdapterVersionFailsBeforeNetwork(){
    var c=candidate();execution(c).put("adapterRuntimeVersion","99.0.0");rehash(c);
    assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_COMPAT_ADAPTER_VERSION_UNSUPPORTED");
    assertThat(reads+semanticChecks).isZero();
  }
  @Test void semanticFailureCannotBecomeCompatible(){
    RuntimePorts.SemanticPort deny=new RuntimePorts.SemanticPort(){public void preflight(Collection<String> refs){throw new IllegalArgumentException("ING_SEMANTIC_BINDING_MISMATCH");}};
    assertThatThrownBy(()->new FrozenConfigurationProbe(json,objects(),deny).probe(candidate())).hasMessage("ING_SEMANTIC_BINDING_MISMATCH");
    assertThat(reads).isZero();
  }
  @Test void missingMappingFieldFailsBeforeAnyOutputOrAttestation(){
    var c=candidate();var semantic=PublishedActivation.map(configuration(c),"semanticMapping");
    semantic.put("propertyMappings",List.of(Map.of("sourceField","missing","targetPropertyIri","https://example.test/name","transform","IDENTITY")));rehash(c);
    assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_MAPPING_SOURCE_FIELD_MISSING");
  }
  @Test void unsupportedTransformUsesTheProductionFailure(){
    var c=candidate();PublishedActivation.map(configuration(c),"semanticMapping").put("propertyMappings",List.of(Map.of("sourceField","name","targetPropertyIri","https://example.test/name","transform","UPPERCASE")));rehash(c);
    assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_TRANSFORM_UNSUPPORTED");
  }
  @Test void decimalDotInFrozenCsvPassesOnEveryRow(){
    var proof=decimalProbe(" +00045.6500 ","");
    assertThat(proof).containsEntry("status","PASS").containsEntry("validatedRows",2L)
        .containsEntry("attestationSubmitted",false);
  }
  @Test void compositionOnlyFrozenCsvUsesThePublishedDefinitionOnEveryRow(){
    var c=candidate();
    var configuration=configuration(c);
    var semantic=PublishedActivation.map(configuration,"semanticMapping");
    String set=UUID.randomUUID().toString();
    String id="urn:type:place";
    var component=Map.of("name","ids","type","integer","cardinality","MANY","required",true);
    var definition=Map.of("components",List.of(component));
    semantic.put("semanticRefs",List.of(id+"@1"));
    semantic.put("propertyMappings",List.of());
    semantic.put("compositions",List.of(Map.of("kind","STRUCTURED","typeRef",id+"@"+set,
        "targetPropertyIri","https://example.test/name","dataAccessLabel","OPEN","components",List.of(
        Map.of("component","ids","items",List.of(Map.of("fieldName","id","reader","INTEGER_V1")))))));
    configuration.put("semanticReferenceBindings",List.of(Map.of("semanticId",id,"publicationSetId",set,"semanticVersion","1",
        "revisionId",UUID.randomUUID().toString(),"definition",definition,"definitionSha256",ValuePins.digest(definition))));
    rehash(c);
    RuntimePorts.SemanticPort resolver=refs->assertThat(refs).containsExactly(id+"@1");
    assertThat(new FrozenConfigurationProbe(json,objects(),resolver).probe(c)).containsEntry("validatedRows",2L);
    byte[] invalid="id;name\r\n1;first\r\nprivate;second\r\n".getBytes(StandardCharsets.UTF_8);
    execution(c).put("expectedSize",invalid.length);
    runtime(c).put("contentHash",ExecutionGatewayClient.hash(invalid));rehash(c);
    var error=catchThrowableOfType(()->new FrozenConfigurationProbe(json,(ref,size,hash)->invalid,resolver).probe(c),
        ConfiguredValueTransform.InvalidValue.class);
    assertThat(error).hasMessage("ING_TRANSFORM_VALUE_INVALID").hasNoCause();
    assertThat(error.rowOrdinal()).isEqualTo(2);
  }
  @Test void invalidDecimalInFrozenCsvIdentifiesTheDataRow(){
    var error=catchThrowableOfType(()->decimalProbe("45.6500","private-cell"),ConfiguredValueTransform.InvalidValue.class);
    assertThat(error).hasMessage("ING_TRANSFORM_VALUE_INVALID").hasNoCause();
    assertThat(error.rowOrdinal()).isEqualTo(2);
  }
  @Test void valueMapPinWithoutPublishedContentsFailsBeforeReadingAsset(){
    var candidate=candidate();
    configureValueMap(candidate,false);
    var probe=new FrozenConfigurationProbe(json,objects(),refs->assertThat(refs).containsExactly("urn:map@1"));
    assertThatThrownBy(()->probe.probe(candidate)).hasMessage("ING_VALUE_MAP_CONTENT_REQUIRED").hasNoCause();
    assertThat(reads).isZero();
  }
  @Test void publishedValueMapInFrozenCsvRejectsLateUnmappedCodeWithOrdinal(){
    var candidate=candidate();
    configureValueMap(candidate,true);
    RuntimePorts.SemanticPort resolver=refs->assertThat(refs).containsExactly("urn:map@1");
    var probe=new FrozenConfigurationProbe(json,objects(),resolver);
    assertThat(probe.probe(candidate)).containsEntry("validatedRows",2L);
    byte[] invalid="id;name\r\n1;Town Hall\r\n2;private-unmapped\r\n".getBytes(StandardCharsets.UTF_8);
    execution(candidate).put("expectedSize",invalid.length);
    runtime(candidate).put("contentHash",ExecutionGatewayClient.hash(invalid));rehash(candidate);
    var error=catchThrowableOfType(()->new FrozenConfigurationProbe(json,(ref,size,hash)->invalid,resolver).probe(candidate),
        ConfiguredValueTransform.InvalidValue.class);
    assertThat(error).hasMessage("ING_TRANSFORM_VALUE_INVALID").hasNoCause();
    assertThat(error.rowOrdinal()).isEqualTo(2);
  }
  private void configureValueMap(Map<String,Object> candidate,boolean includeDefinition){
    var configuration=configuration(candidate);
    var semantic=PublishedActivation.map(configuration,"semanticMapping");
    String set=UUID.randomUUID().toString();
    String ref="urn:map@"+set;
    semantic.put("semanticRefs",List.of("urn:map@1"));
    semantic.put("propertyMappings",List.of(Map.of("sourceField","name","targetPropertyIri","https://example.test/name",
        "transform","VALUE_MAP_V1","transformParams",Map.of("valueMapRef",ref))));
    var pin=new LinkedHashMap<String,Object>(Map.of("semanticId","urn:map","publicationSetId",set,
        "semanticVersion","1","revisionId",UUID.randomUUID().toString(),"valueMapRef",ref));
    if(includeDefinition){
      String target="urn:vocab@"+UUID.randomUUID();
      var definition=Map.of("targetVocabulary",target,"entries",List.of(Map.of("code","Library","concept","urn:concept:library"),
          Map.of("code","Town Hall","concept","urn:concept:town-hall")));
      pin.put("targetVocabulary",target);pin.put("definition",definition);pin.put("definitionSha256",ValuePins.digest(definition));
    }else pin.put("vocabularyRef","urn:vocab");
    configuration.put("semanticReferenceBindings",List.of(pin));
    rehash(candidate);
  }
  private Map<String,Object> decimalProbe(String first,String second){
    byte[] asset=("id;name\r\n1;"+first+"\r\n2;"+second+"\r\n").getBytes(StandardCharsets.UTF_8);
    var c=candidate();
    PublishedActivation.map(configuration(c),"semanticMapping").put("propertyMappings",
        List.of(Map.of("sourceField","name","targetPropertyIri","https://example.test/name","transform","DECIMAL_DOT_V1")));
    execution(c).put("expectedSize",asset.length);
    runtime(c).put("contentHash",ExecutionGatewayClient.hash(asset));rehash(c);
    return new FrozenConfigurationProbe(json,(ref,size,hash)->asset,semantics()).probe(c);
  }
  @Test void assetIntegrityFailurePropagatesWithoutPositiveProof(){
    RuntimePorts.ManagedObjectPort broken=(ref,size,hash)->{throw new IllegalArgumentException("ING_MANAGED_INTEGRITY_MISMATCH");};
    assertThatThrownBy(()->new FrozenConfigurationProbe(json,broken,semantics()).probe(candidate())).hasMessage("ING_MANAGED_INTEGRITY_MISMATCH");
  }
  @Test void sourceIdentityStrategyIsCheckedIndependentlyOfSourceFields(){
    var c=candidate();PublishedActivation.map(configuration(c),"sourceObjectIdentityPolicy").put("strategy","GUESS_ADDRESS");rehash(c);
    assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_COMPAT_IDENTITY_POLICY_UNSUPPORTED");
  }
  @Test void rowOrdinalIdentityUsesTheProductionManagedIdentity(){
    var c=candidate();configuration(c).put("sourceObjectIdentityPolicy",Map.of("strategy","MANAGED_DETERMINISTIC","sourceFields",List.of("$managedRowOrdinal"),"normalizationRuleRef","normalization://managed-file/asset-row-ordinal-v1"));
    runtime(c).put("rowIdentityBasis","ASSET_AND_ROW_ORDINAL");rehash(c);
    assertThat(probe().probe(c)).containsEntry("validatedRows",2L);
  }
  @Test void rowIdentityBasisIsNotAnIdentityStrategy(){
    var c=candidate();configuration(c).put("sourceObjectIdentityPolicy",Map.of("strategy","ASSET_AND_ROW_ORDINAL","sourceFields",List.of("$managedRowOrdinal")));rehash(c);
    assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_COMPAT_IDENTITY_POLICY_UNSUPPORTED");
    assertThat(reads).isZero();
  }
  @Test void managedDeterministicIdentityRequiresItsApprovedNormalizationAndBasis(){
    for(String rule:List.of("normalization://managed-file/unknown-v1","normalization://managed-file/asset-row-ordinal-v1")){
      var c=candidate();configuration(c).put("sourceObjectIdentityPolicy",Map.of("strategy","MANAGED_DETERMINISTIC","sourceFields",List.of("$managedRowOrdinal"),"normalizationRuleRef",rule));
      runtime(c).put("rowIdentityBasis",rule.endsWith("unknown-v1")?"ASSET_AND_ROW_ORDINAL":"APPROVED_SOURCE_FIELDS");rehash(c);
      assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_COMPAT_IDENTITY_POLICY_UNSUPPORTED");
    }
    assertThat(reads).isZero();
  }
  @Test void compositeNativeKeysUseTheProductionManagedIdentity(){
    var c=candidate();configuration(c).put("sourceObjectIdentityPolicy",Map.of("strategy","COMPOSITE_NATIVE_KEY","sourceFields",List.of("id","name")));rehash(c);
    assertThat(probe().probe(c)).containsEntry("validatedRows",2L);
  }
  @Test void nativeStrategiesRejectWrongCardinalityAndSyntheticFields(){
    for(var policy:List.of(Map.of("strategy","NATIVE_KEY","sourceFields",List.of("id","name")),
        Map.of("strategy","COMPOSITE_NATIVE_KEY","sourceFields",List.of("id")),
        Map.of("strategy","NATIVE_KEY","sourceFields",List.of("$managedRowOrdinal")))){
      var c=candidate();configuration(c).put("sourceObjectIdentityPolicy",policy);rehash(c);
      assertThatThrownBy(()->probe().probe(c)).hasMessage("ING_COMPAT_IDENTITY_POLICY_UNSUPPORTED");
    }
    assertThat(reads).isZero();
  }
  @Test void lateInvalidRowFailsRatherThanSamplingTheFirstRow(){
    byte[] bad="id;name\r\n1;First\r\n1;Second\r\n".getBytes(StandardCharsets.UTF_8);
    var c=candidate();execution(c).put("expectedSize",bad.length);runtime(c).put("contentHash",ExecutionGatewayClient.hash(bad));rehash(c);
    assertThatThrownBy(()->new FrozenConfigurationProbe(json,(ref,size,hash)->bad,semantics()).probe(c)).hasMessage("ING_MANAGED_DUPLICATE_IDENTITY");
  }
  @Test void unresolvedTransportPlaceholderIsRejected(){
    var p=new Properties();p.setProperty("url","${MISSING}");
    assertThatThrownBy(()->FrozenConfigurationProbeMain.required(p,"url")).hasMessage("ING_COMPAT_TRANSPORT_CONFIG_REQUIRED");
  }

  private FrozenConfigurationProbe probe(){return new FrozenConfigurationProbe(json,objects(),semantics());}
  private RuntimePorts.ManagedObjectPort objects(){return (ref,size,hash)->{reads++;assertThat(size).isEqualTo(csv.length);assertThat(hash).isEqualTo(ExecutionGatewayClient.hash(csv));return csv;};}
  private RuntimePorts.SemanticPort semantics(){return new RuntimePorts.SemanticPort(){public void preflight(Collection<String> refs){semanticChecks++;assertThat(refs).containsExactly("places@1");}};}
  Map<String,Object> candidate(){
    var exec=new LinkedHashMap<String,Object>();
    exec.putAll(Map.of("acquisitionMode","INTERNAL_MANAGED_CSV","adapterId","managed-tabular-v1","adapterRuntimeVersion","1.0.0","sourceSchemaRef","schema:1","sourceSchemaId","places","sourceSchemaVersion","1","semanticPublicationSetRef","semantic:1","adapterProfileRef","adapter:1","observationPolicy","ACQUISITION_TIME"));
    exec.putAll(Map.of("expectedSize",csv.length,"maxRows",100,"maxColumns",20,"maxCellChars",1000));
    var runtime=new LinkedHashMap<String,Object>(Map.of("execution",exec,"stagingRef","object://files/approved.csv","contentHash",ExecutionGatewayClient.hash(csv),"csvDelimiter",";"));
    var semantic=new LinkedHashMap<String,Object>(Map.of("sourceType",Map.of("sourceId","source","typeCode","PLACE"),"semanticRefs",List.of("places@1"),"propertyMappings",List.of(Map.of("sourceField","name","targetPropertyIri","https://example.test/name","transform","IDENTITY"))));
    var config=new LinkedHashMap<String,Object>();
    config.put("bundle",Map.of("bundleId","bundle","bundleVersion","1","source",Map.of("sourceId","source","sourceKind","INTERNAL_MANAGED","acquisitionMode","MANAGED")));
    config.put("extractionProfile",Map.of("runtime",runtime,"projection",Map.of("PLACE",List.of("id","name"))));
    config.put("semanticMapping",semantic);config.put("semanticReferenceBindings",List.of(Map.of("semanticId","places","semanticVersion","1","revisionId",UUID.randomUUID().toString(),"publicationSetId",UUID.randomUUID().toString())));
    config.put("sourceObjectIdentityPolicy",new LinkedHashMap<>(Map.of("strategy","NATIVE_KEY","sourceFields",List.of("id"))));
    config.put("changeRepresentationProfile",Map.of("mode","FULL_SNAPSHOT"));config.put("dataAccessPolicies",List.of(Map.of("target","https://example.test/name","label","OPEN","scope","PROPERTY")));
    var out=new LinkedHashMap<String,Object>(Map.of("sourceId","source","onboardingVersionId",UUID.randomUUID().toString(),"version",1,"state","IN_REVIEW","configuration",config));rehash(out);return out;
  }
  private Map<String,Object> configuration(Map<String,Object> candidate){return PublishedActivation.map(candidate,"configuration");}
  private Map<String,Object> runtime(Map<String,Object> candidate){return PublishedActivation.map(PublishedActivation.map(configuration(candidate),"extractionProfile"),"runtime");}
  private Map<String,Object> execution(Map<String,Object> candidate){return PublishedActivation.map(runtime(candidate),"execution");}
  private void rehash(Map<String,Object> candidate){candidate.put("configurationHash",FrozenConfigurationProbe.configurationHash(json,configuration(candidate)));}
}
