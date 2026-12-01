package it.comune.trieste.ouf.ingestion;

import java.util.*;

/** Deterministic projection of approved publication data; never consults ACTIVE during execution. */
public final class PublishedExecutionMapper {
  private PublishedExecutionMapper(){}
  public static ExecutionBundle map(ExecutionBundle snapshot){
    if(!snapshot.configuration().containsKey("publishedBundle"))return snapshot;
    var published=PublishedActivation.map(snapshot.configuration(),"publishedBundle");
    var extraction=PublishedActivation.map(published,"extractionProfile");
    var runtime=PublishedActivation.map(extraction,"runtime");
    var execution=PublishedActivation.map(runtime,"execution");
    var semantic=PublishedActivation.map(published,"semanticMapping");
    var type=PublishedActivation.map(semantic,"sourceType");
    if(!snapshot.sourceId().equals(PublishedActivation.text(type,"sourceId")))throw invalid();
    String typeCode=PublishedActivation.text(type,"typeCode");
    var config=new LinkedHashMap<String,Object>(execution);
    config.putAll(snapshot.configuration());
    config.put("typeCode",typeCode);
    config.remove(RowProvenance.MAPPINGS);
    if(published.containsKey(RowProvenance.MAPPINGS)
        && !VerticalSourceAdapter.MODE.equals(execution.get("acquisitionMode")))
      config.put(RowProvenance.MAPPINGS,published.get(RowProvenance.MAPPINGS));
    config.put("propertyMappings",semantic.getOrDefault("propertyMappings",List.of()));
    Object compositions=semantic.getOrDefault("compositions",List.of());
    if(!(compositions instanceof List<?> builders))throw invalid();
    if(semantic.containsKey("compositions"))config.put("compositions",builders);
    else config.remove("compositions");
    if(!(published.get("dataAccessPolicies") instanceof List<?> policies)||policies.isEmpty())throw new IllegalArgumentException("ING_DATA_ACCESS_POLICY_REQUIRED");
    var labels=new LinkedHashSet<Map<String,Object>>();
    for(Object item:policies){if(!(item instanceof Map<?,?> policy)||!(policy.get("label") instanceof String label)||!Set.of("OPEN","ANONYMOUS","PERSONAL","SENSITIVE","RESTRICTED").contains(label))throw new IllegalArgumentException("ING_DATA_ACCESS_POLICY_INVALID");labels.add(Map.of("labelId",label));}
    for(Object raw : builders) {
      var comp = ValuePins.object(raw);
      String target = ValuePins.string(comp,"targetPropertyIri"), label = ValuePins.string(comp,"dataAccessLabel");
      if(policies.stream().map(ValuePins::object).noneMatch(policy -> "PROPERTY".equals(policy.get("scope"))
          && target.equals(policy.get("target")) && label.equals(policy.get("label")))) throw invalid();
    }
    config.put("dataAccessLabels",List.copyOf(labels));
    config.put("changeRepresentationProfile",published.get("changeRepresentationProfile"));
    var projection=PublishedActivation.map(extraction,"projection");
    config.put("expectedFieldNames",projection.get(typeCode));
    config.put("identityFields",PublishedActivation.map(published,"sourceObjectIdentityPolicy").get("sourceFields"));
    for(String key:List.of("adapterId","adapterRuntimeVersion","sourceSchemaRef","sourceSchemaId","sourceSchemaVersion","semanticPublicationSetRef","adapterProfileRef","observationPolicy"))PublishedActivation.text(config,key);
    if(!(config.get("propertyMappings") instanceof List<?> mappings)||(mappings.isEmpty() && builders.isEmpty()))throw new IllegalArgumentException("ING_PROPERTY_MAPPING_REQUIRED");
    if(!(config.get("expectedFieldNames") instanceof List<?> fields)||fields.isEmpty())throw new IllegalArgumentException("ING_EXPECTED_FIELDS_REQUIRED");
    if(!(config.get("identityFields") instanceof List<?> keys)||keys.isEmpty())throw new IllegalArgumentException("ING_IDENTITY_POLICY_REQUIRED");
    String mode=PublishedActivation.text(execution,"acquisitionMode");
    String binding=snapshot.bindingRef();
    if("MANAGED".equals(snapshot.acquisitionMode()) || PublishedActivation.MANAGED_ROW_V1.equals(snapshot.acquisitionMode())){
      if("INTERNAL_MANAGED_GEOPACKAGE".equals(mode)){
        if(!"managed-geopackage-v1".equals(config.get("adapterId"))||keys.equals(List.of("$managedRowOrdinal")))throw invalid();
        for(String key:List.of("layer","sourceCrs","geometryColumn")){String approved=PublishedActivation.text(runtime,key);if(!approved.equals(config.get(key)))throw invalid();}
      }else if(ManagedXlsxAdapter.ID.equals(execution.get("adapterId")) || ManagedXlsxAdapter.ID.equals(config.get("adapterId"))){
        if(!ManagedXlsxAdapter.MODE.equals(mode) || !ManagedXlsxAdapter.ID.equals(execution.get("adapterId"))
            || !ManagedXlsxAdapter.ID.equals(config.get("adapterId"))
            || !"adapter://managed-xlsx/1".equals(execution.get("adapterProfileRef"))
            || !"1.0.0".equals(execution.get("adapterRuntimeVersion")))throw invalid();
        Object approved=runtime.get("readParameters");
        if(!Objects.equals(approved,execution.get("readParameters")) || runtime.containsKey("sheet")
            || execution.containsKey("sheet"))throw invalid();
        try{ManagedXlsxAdapter.Parameters.parse(approved);}
        catch(AdapterSpi.AdapterException e){throw invalid();}
        var xlsx=(Map<?,?>)((Map<?,?>)approved).get("xlsx");
        config.put("readParameters",Map.of("xlsx",Map.copyOf(xlsx)));
        config.put("adapterProfileRef",execution.get("adapterProfileRef"));
        config.put("adapterRuntimeVersion",execution.get("adapterRuntimeVersion"));
      }else if(!Set.of("INTERNAL_MANAGED_CSV","INTERNAL_MANAGED_XLSX").contains(mode)||!"managed-tabular-v1".equals(config.get("adapterId")))throw invalid();
      binding=PublishedActivation.text(runtime,"stagingRef");
      config.put("expectedHash",PublishedActivation.text(runtime,"contentHash"));
      if("INTERNAL_MANAGED_CSV".equals(mode)){
        Object delimiter=runtime.getOrDefault("csvDelimiter",",");
        if(!(delimiter instanceof String value)||!Set.of(",",";").contains(value))throw invalid();
        config.put("csvDelimiter",delimiter);
      }
      if(keys.equals(List.of("$managedRowOrdinal")))config.put("identityFields",List.of());
    }else if(VerticalSourceAdapter.MODE.equals(mode)){
      // ouf.source-api.v1 §5: readParameters.api sits in runtime.execution; a copy in runtime must be identical.
      if(!"PULL".equals(snapshot.acquisitionMode()) || !(execution.get("readParameters") instanceof Map<?,?>)
          || runtime.containsKey("readParameters")
          && !Objects.equals(runtime.get("readParameters"),execution.get("readParameters")))throw invalid();
      config.put("readParameters",execution.get("readParameters"));
      VerticalSourceAdapter.profile(new ExecutionBundle(snapshot.bundleId(),snapshot.bundleVersion(),snapshot.checksum(),snapshot.sourceId(),mode,binding,config));
    }else if(!Set.of("REST_JSON","WFS").contains(mode))throw invalid();
    RowProvenance.compile(config);
    if(config.get("changeRepresentationProfile")==null)throw new IllegalArgumentException("ING_CHANGE_PROFILE_REQUIRED");
    return new ExecutionBundle(snapshot.bundleId(),snapshot.bundleVersion(),snapshot.checksum(),snapshot.sourceId(),mode,binding,config);
  }
  private static IllegalArgumentException invalid(){return new IllegalArgumentException("ING_EXECUTION_PROFILE_INVALID");}
}
