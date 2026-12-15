package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.regex.Pattern;

/** Verifies the publisher's immutable bytes/identity before adapting its runtime shape. */
public record PublishedActivation(UUID publicationId,long sequence,String sourceId,String tenantId,boolean enabled,boolean once,int intervalSeconds,ExecutionBundle execution,UUID timeZeroReceipt) {
  static final String MANAGED_ROW_V1 = "MANAGED_ROW_V1";
  private static final String PLAINTEXT_FORBIDDEN="ONB_API_PLAINTEXT_FORBIDDEN";
  private static final Set<String> SECRET_FIELDS=Set.of("credential","credentials","password","passwd","secret",
      "clientsecret","apikey","token","accesstoken","refreshtoken","bearertoken","authorization","cookie","credentialref");
  private static final Pattern CREDENTIAL_VALUE=Pattern.compile(
    "(?i)^(basic|bearer)\\s+|://[^/?#\\s]+@|[?&](password|secret|api[_-]?key|access[_-]?token|token)=");
  public PublishedActivation(UUID publicationId,long sequence,String sourceId,String tenantId,boolean enabled,boolean once,int intervalSeconds,ExecutionBundle execution){
    this(publicationId,sequence,sourceId,tenantId,enabled,once,intervalSeconds,execution,null);
  }
  String verticalCollection(){
    if(!execution.configuration().containsKey("extractionProfile"))return null;
    return verticalCollection(PublishedActivation.map(execution.configuration(),"extractionProfile"));
  }
  private static String verticalCollection(Map<String,Object> extraction){
    if(!(extraction.get("runtime") instanceof Map<?,?> runtime)
        || !(runtime.get("execution") instanceof Map<?,?> execution)
        || !VerticalSourceAdapter.MODE.equals(execution.get("acquisitionMode")))return null;
    var collection=map(map(map(map(extraction,"runtime"),"execution"),"readParameters"),"api").get("collection");
    if(!(collection instanceof String name)||!name.matches("[a-z][a-z0-9_-]{0,62}"))throw invalid();
    return name;
  }
  static String canonicalHash(ObjectMapper json,Object value) throws com.fasterxml.jackson.core.JsonProcessingException {
    // Jackson's byte generator escapes surrogate pairs. The publisher hashes the UTF-8 text.
    String text=json.writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsString(value);
    return ExecutionGatewayClient.hash(text.getBytes(StandardCharsets.UTF_8));
  }
  public static PublishedActivation decode(Map<String,Object> envelope,String tenant,ObjectMapper json){
    try{
      Map<String,Object> b=map(envelope,"bundle");String source=text(envelope,"sourceId");Map<String,Object> sourceConfig=map(b,"source");
      if(!tenant.equals(text(envelope,"tenantId"))||!source.equals(text(sourceConfig,"sourceId"))||!"ACTIVE".equals(text(b,"status"))||!text(envelope,"onboardingVersionId").equals(text(b,"createdFromOnboardingVersion")))throw invalid();
      String checksum=text(b,"checksum");var unsigned=new TreeMap<>(b);unsigned.remove("checksum");String actual=canonicalHash(json,unsigned);
      if(!checksum.equals(actual)||!checksum.equals(text(envelope,"checksum")))throw new IllegalArgumentException("ING_PUBLICATION_HASH_MISMATCH");
      String status=text(envelope,"sourceStatus");if(!Set.of("REGISTERED","ENABLED","DISABLED").contains(status))throw invalid();
      String acquisition=text(sourceConfig,"acquisitionMode");boolean once="MANAGED".equals(acquisition);if(!once&&!"PULL".equals(acquisition))throw invalid();
      Map<String,Object> sync=map(b,"syncProfile"),extraction=map(b,"extractionProfile");String runtimeMode=once?"MANAGED":"PULL";
      // Persist a mode the predecessor rejects before opening a ROW acquisition.
      if(once && b.containsKey(RowProvenance.MAPPINGS) && !List.of().equals(b.get(RowProvenance.MAPPINGS)))
        runtimeMode=MANAGED_ROW_V1;
      int interval=0;
      if(once){
        if(sync.containsKey("operationalPolicy")){
          Map<String,Object> policy=map(sync,"operationalPolicy");
          if(policy.containsKey("maxRetryAttempts"))bounded(policy,"maxRetryAttempts",0,127);
          if(policy.containsKey("maxRetryElapsedSeconds"))bounded(policy,"maxRetryElapsedSeconds",1,86400);
        }
        if(sync.containsKey("retryBackoffSeconds"))bounded(sync,"retryBackoffSeconds",1,86400);
        if(sync.get("pollInterval")!=null)throw new IllegalArgumentException("ING_MANAGED_POLLING_FORBIDDEN");}
      else{
        Duration cadence=Duration.parse(text(sync,"pollInterval"));if(cadence.getNano()!=0||cadence.getSeconds()<60||cadence.getSeconds()>2678400)throw new IllegalArgumentException("ING_PUBLICATION_CADENCE_INVALID");interval=Math.toIntExact(cadence.getSeconds());
        Map<String,Object> policy=map(sync,"operationalPolicy");ZoneId.of(text(policy,"timeZone"));bounded(policy,"misfireToleranceSeconds",1,86400);bounded(policy,"sourceTimeoutSeconds",1,300);bounded(policy,"maxRetryAttempts",0,100);bounded(sync,"retryBackoffSeconds",1,86400);bounded(policy,"maxRetryElapsedSeconds",1,86400);bounded(policy,"incidentDedupWindowSeconds",1,86400);bounded(policy,"operationalRetentionDays",30,3650);
        if(!Set.of("PUBLIC_OPERATIONAL","TENANT_OPERATIONAL","RESTRICTED_OPERATIONAL","SECURITY_SENSITIVE").contains(text(policy,"operationalVisibilityClass")))throw invalid();
      }
      List<String> refs=new ArrayList<>();Object raw=b.get("semanticRefs");if(!(raw instanceof List<?> list)||list.isEmpty())throw new IllegalArgumentException("ING_PREFLIGHT_REFS_REQUIRED");for(Object ref:list){if(!(ref instanceof String s)||!s.matches("[^@\\s]+@[^@\\s]+"))throw new IllegalArgumentException("ING_PREFLIGHT_EXACT_REF_REQUIRED");refs.add(s);}
      var config=new LinkedHashMap<String,Object>();config.put("publishedBundle",b);config.put("publicationId",text(envelope,"publicationId"));config.put("publicationSequence",number(envelope,"publicationSequence"));config.put("pinnedReferences",refs);config.put("syncProfile",sync);config.put("extractionProfile",extraction);
      String binding=once?null:text(b,"bindingRef");
      String collection=verticalCollection(extraction);
      if(collection!=null){
        rejectPlaintext(envelope);
        if(binding==null||!binding.matches("gateway://sources/[a-z0-9][a-z0-9-]{0,62}"))throw plaintext();
      }
      long sequence=number(envelope,"publicationSequence");if(sequence<1)throw invalid();
      var bundle=new ExecutionBundle(text(b,"bundleId"),text(b,"bundleVersion"),checksum,source,runtimeMode,binding,config);
      UUID receipt=null;
      if(envelope.containsKey("timeZeroConfirmation")){
        var proof=map(envelope,"timeZeroConfirmation");
        if(!proof.keySet().equals(Set.of("receiptId","tenantId","collection","publicationRef"))
            || !tenant.equals(proof.get("tenantId")) || collection==null
            || !collection.equals(proof.get("collection"))
            || !CanonicalRecordPipeline.bundleRef(bundle).equals(proof.get("publicationRef")))throw invalid();
        String id=text(proof,"receiptId");
        receipt=UUID.fromString(id);
        if(!receipt.toString().equals(id)||receipt.equals(new UUID(0,0)))throw invalid();
      }
      return new PublishedActivation(UUID.fromString(text(envelope,"publicationId")),sequence,source,tenant,!status.equals("DISABLED"),once,interval,bundle,receipt);
    }catch(IllegalArgumentException e){if(e.getMessage()!=null&&(e.getMessage().startsWith("ING_")||PLAINTEXT_FORBIDDEN.equals(e.getMessage())))throw e;throw invalid();}catch(Exception e){throw invalid();}
  }
  private static void rejectPlaintext(Object value){
    if(value instanceof Map<?,?> map){
      for(var entry:map.entrySet()){
        if(entry.getKey() instanceof String name &&
            SECRET_FIELDS.contains(name.toLowerCase(Locale.ROOT).replace("-","").replace("_","")))throw plaintext();
        rejectPlaintext(entry.getValue());
      }
    }else if(value instanceof List<?> list){
      list.forEach(PublishedActivation::rejectPlaintext);
    }else if(value instanceof String text && CREDENTIAL_VALUE.matcher(text).find())throw plaintext();
  }
  private static IllegalArgumentException plaintext(){return new IllegalArgumentException(PLAINTEXT_FORBIDDEN);}
  @SuppressWarnings("unchecked") static Map<String,Object> map(Map<String,Object> p,String k){if(!(p.get(k) instanceof Map<?,?> m))throw invalid();return (Map<String,Object>)m;}
  static String text(Map<String,Object> p,String k){if(!(p.get(k) instanceof String s)||s.isBlank())throw invalid();return s;}
  static long number(Map<String,Object> p,String k){if(!(p.get(k) instanceof Number n)||n.doubleValue()!=n.longValue())throw invalid();return n.longValue();}
  private static void bounded(Map<String,Object> p,String k,long min,long max){long n=number(p,k);if(n<min||n>max)throw invalid();}
  private static IllegalArgumentException invalid(){return new IllegalArgumentException("ING_PUBLICATION_INVALID");}
}
