package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.regex.Pattern;

record PeriodicPreflight(JsonNode body, JsonNode scope, String checksum, String hash, Instant expiresAt) {
  static final int MAX_BYTES = 64 * 1024;
  private static final Pattern NATIVE_REF = Pattern.compile("(.+):([^:]+):(sha256:[0-9a-f]{64})");
  private static final Pattern UTC = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,6})?Z");

  static boolean basePrecision(JsonNode body){return UTC.matcher(str(body,"expiresAt")).matches();}

  static PeriodicPreflight parseWire(byte[] bytes) {
    return parseWire(bytes,ExchangeScope.active());
  }

  static PeriodicPreflight parseWire(byte[] bytes,boolean exchange) {
    return of(parseObject(bytes),exchange);
  }

  static JsonNode parseObject(byte[] bytes) {
    try {
      StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes));
    } catch (CharacterCodingException error) {
      throw invalid();
    }
    // Jackson detects alternate encodings and accepts a UTF-8 BOM on byte input.
    require(bytes.length > 0 && (bytes[0] == '{' || bytes[0] == ' ' || bytes[0] == '\t'
        || bytes[0] == '\n' || bytes[0] == '\r'));
    for (byte value : bytes) require(value != 0);
    var document = parse(bytes);
    require(document.isObject());
    return document;
  }

  static PeriodicPreflight of(JsonNode body) {
    return of(body,ExchangeScope.active());
  }

  static PeriodicPreflight of(JsonNode body,boolean exchange) {
    require(body.isObject() && (body.has("extensions")
        ?body.size()==15 && (body.path("extensions").equals(arr().add(CodelistResolver.PROFILE)) || exchange && CodelistV2Exchange.selected(body)):body.size()==14));
    var scope = body.required("scope");
    require(scope.isObject() && scope.size() == 5);
    String tenant = str(scope, "tenant");
    require(tenant.length()<=256 && tenant.codePoints().noneMatch(c->Character.isWhitespace(c) || Character.isSpaceChar(c)));
    str(scope, "sourceId");
    str(scope, "typeCode");
    String checksum = checksum(scope);
    LotFeed.position(body.required("withdrawalSequence"));
    var until = str(body, "expiresAt");
    if(exchange && body.has("extensions"))require(until.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,9})?Z"));
    else require(basePrecision(body));
    require(until.equals(str(body, "attestationExpiresAt")));
    var expiry = LocalDateTime.parse(until.substring(0,until.length()-1)).toInstant(ZoneOffset.UTC);
    for (String field : List.of("reserved", "policyVerified", "historyVerified", "newPractice")) {
      require(body.path(field).isBoolean() && body.path(field).booleanValue());
    }
    for (String field : List.of("bundleHash", "candidateHash", "evidenceHash", "gatewayCertificateSha256")) {
      require(str(body, field).matches("sha256:[0-9a-f]{64}"));
    }
    str(body, "generation");
    str(body, "onboardingClient");
    return new PeriodicPreflight(body, scope, checksum, h(body), expiry);
  }

  static String checksum(JsonNode scope) {
    String checksum = nativeChecksum(scope);
    require(checksum!=null);
    return checksum;
  }

  static String nativeChecksum(JsonNode scope) {
    var ref = NATIVE_REF.matcher(str(scope, "bundleRef"));
    return ref.matches() && ref.group(2).equals(str(scope, "bundleVersion")) ? ref.group(3) : null;
  }

  static String name(JsonNode scope) { return h(scope).substring(7) + ".preflight"; }

  /** The same mandate, with the validity of a later proof. */
  PeriodicPreflight until(String expiry) {
    var renewed = without(body, "expiresAt").put("expiresAt", expiry).put("attestationExpiresAt", expiry);
    return of(renewed);
  }

  String certificate(){return str(body,"gatewayCertificateSha256");}

  boolean sameMandate(PeriodicPreflight other) {
    return without(identity(body),"gatewayCertificateSha256")
        .equals(without(identity(other.body),"gatewayCertificateSha256"));
  }

  enum Change { REPEAT, RENEW, ROTATE, CONFLICT }

  Change changeTo(PeriodicPreflight next) {
    if(hash.equals(next.hash))return Change.REPEAT;
    if(!sameMandate(next))return Change.CONFLICT;
    if(!certificate().equals(next.certificate()))return Change.ROTATE;
    return next.expiresAt.isAfter(expiresAt)?Change.RENEW:Change.CONFLICT;
  }

  // CSV renewals can carry a different producer. Keep both original documents and their hashes.
  boolean sameCsvMandate(PeriodicPreflight other) {
    return without(identity(body),"onboardingClient").equals(without(identity(other.body),"onboardingClient"));
  }

  void checkCsvGrant(JsonNode grant){
    str(grant,"onboardingClient");
    for(var field:body.properties())
      if(!java.util.Set.of("expiresAt","attestationExpiresAt","onboardingClient").contains(field.getKey()))
        require(field.getValue().equals(grant.required(field.getKey())));
  }

  private static JsonNode identity(JsonNode body) {
    return without(without(body,"expiresAt"),"attestationExpiresAt");
  }
}
