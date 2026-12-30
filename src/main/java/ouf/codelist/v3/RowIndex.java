package ouf.codelist.v3;

import java.time.*;
import java.util.*;
import static ouf.codelist.v3.G14.*;

/** Compiled v2 projection. Reuse across rows in the same interval between consecutive boundaries. */
public final class RowIndex {
  public enum Criterion { NOTATION, IDENTIFIER, LABEL }
  public record Route(String field,Criterion criterion,List<String> placeholders) {}
  public record Period(LocalDate from,LocalDate until) {
    boolean contains(LocalDate date) {
      return (from==null || !date.isBefore(from)) && (until==null || date.isBefore(until));
    }
  }
  /** keys maps route ordinal to values after type, branch, level, language and RDF filters.
   * null period means invalid. Unbounded valid entries have Period(null,null). */
  public record Concept(String iri,Period period,List<String> parents,Map<Integer,List<String>> keys) {}
  public record Proof(String field,int route,Criterion criterion) {}
  public record Outcome(Result result,List<Proof> routesUsed) {}

  private final class Lookup {
    final int number;
    final Criterion criterion;
    final Set<String> placeholders=new HashSet<>();
    final Map<String,Set<String>> exact=new HashMap<>();
    final Map<String,Reason> unavailable=new HashMap<>();
    final G14 matcher;

    Lookup(int ordinal,Route spec,List<Concept> entries,LocalDate date) {
      number=ordinal;
      criterion=spec.criterion;
      for (String p:spec.placeholders) placeholders.add(key(p));
      var active=new ArrayList<Entry>();
      var retired=new ArrayList<Entry>();
      for (var c:entries) {
        var labels=new ArrayList<String>();
        boolean valid=c.period!=null && c.period.contains(date);
        for (String raw:c.keys.getOrDefault(number,List.of())) {
          String k=key(raw);
          if (k.isEmpty() || placeholders.contains(k)) continue;
          if (valid) exact.computeIfAbsent(k,x->new TreeSet<>()).add(c.iri);
          else unavailable.merge(k,c.period==null?Reason.INVALID_INTERVAL:Reason.OUT_OF_PERIOD,RowIndex::priority);
          if (criterion==Criterion.LABEL && !numeric(raw)) labels.add(raw);
        }
        if (criterion==Criterion.LABEL && c.period!=null && (valid || c.period.until!=null && !date.isBefore(c.period.until)))
          (valid?active:retired).add(new Entry(c.iri,c.iri,labels.toArray(String[]::new),c.parents.toArray(String[]::new)));
      }
      matcher=criterion==Criterion.LABEL?new G14(active,retired,tables):null;
    }

    String key(String raw) {
      return criterion==Criterion.LABEL && !numeric(raw)?tables.normalize(raw):raw;
    }
  }

  private final Tables tables;
  private final Period validity;
  private final String primary;
  private final Set<String> optional;
  private final Map<String,List<Lookup>> columns=new LinkedHashMap<>();
  private final LocalDate lower,upper;

  public RowIndex(Tables tables,String primary,List<Route> routes,Set<String> optional,
                  Period validity,List<Concept> entries,LocalDate date) {
    this.tables=tables;
    this.primary=primary;
    this.optional=Set.copyOf(optional);
    this.validity=validity;
    limit(!routes.isEmpty() && routes.size()<=32 && entries.size()<=100000);
    var cuts=new TreeSet<LocalDate>();
    for (Concept c:entries) if (c.period!=null) {
      if (c.period.from!=null) cuts.add(c.period.from);
      if (c.period.until!=null) cuts.add(c.period.until);
    }
    lower=cuts.floor(date);
    upper=cuts.higher(date);
    for (int i=0;i<routes.size();i++) {
      var spec=routes.get(i);
      columns.computeIfAbsent(spec.field,k->new ArrayList<>()).add(new Lookup(i,spec,entries,date));
    }
    if (!columns.containsKey(primary) || !columns.keySet().containsAll(optional) || optional.contains(primary))
      throw new IllegalArgumentException("INPUT_DEPENDENCY");
    columns.values().forEach(list->list.sort(Comparator.comparing(l->l.criterion)));
  }

  public boolean covers(LocalDate date) {
    return (lower==null || !date.isBefore(lower)) && (upper==null || date.isBefore(upper));
  }

  private static boolean numeric(String raw) {
    return raw.codePoints().anyMatch(Character::isDigit) && raw.codePoints().noneMatch(Character::isLetter);
  }
  private static Reason priority(Reason a,Reason b) {
    return a==Reason.OUT_OF_PERIOD || b==Reason.OUT_OF_PERIOD?Reason.OUT_OF_PERIOD:
        a==Reason.INVALID_INTERVAL || b==Reason.INVALID_INTERVAL?Reason.INVALID_INTERVAL:
        a==Reason.PLACEHOLDER || b==Reason.PLACEHOLDER?Reason.PLACEHOLDER:b;
  }

  private static final class Hits {
    final Map<String,Proof> proofs=new TreeMap<>();
    final Map<String,Reason> reasons=new TreeMap<>();
    final Map<String,Offer> doubts=new HashMap<>();
    Reason uncertain,miss=Reason.FIELD_MISSING;
    void add(String iri,Proof proof,Reason reason) {
      proofs.putIfAbsent(iri,proof);
      reasons.putIfAbsent(iri,reason);
    }
    Result doubt(Reason reason,Set<String> certain) {
      for (String iri:certain) Offer.add(doubts,iri,Offer.EXACT);
      return Result.doubt(reason,doubts);
    }
  }

  private Hits union(String field,String raw,Set<String> context) {
    var hits=new Hits();
    if (raw==null || raw.isEmpty()) return hits;
    limit(raw.length()<=8192 && raw.codePointCount(0,raw.length())<=4096);
    for (Lookup via:columns.get(field)) {
      String key=via.key(raw);
      if (via.placeholders.contains(key)) {
        hits.miss=priority(hits.miss,Reason.PLACEHOLDER);
        continue;
      }
      if (key.isEmpty()) { hits.miss=priority(hits.miss,Reason.EMPTY); continue; }
      Proof proof=new Proof(field,via.number,via.criterion);
      var exact=via.exact.getOrDefault(key,Set.of());
      var problem=via.unavailable.get(key);
      hits.miss=priority(hits.miss,problem==null?Reason.NONE:problem);
      if (via.matcher==null || numeric(raw)) {
        for (String id:exact) hits.add(id,proof,Reason.EXACT);
        continue;
      }
      if (problem!=null && exact.isEmpty()) continue;
      Result result=via.matcher.constrained(raw,context,hits.doubts);
      switch (result.reason()) {
        case EXACT_RETIRED, UNIQUE_RETIRED -> hits.miss=Reason.OUT_OF_PERIOD;
        case EXACT, UNIQUE -> hits.add(result.iri(),proof,result.reason());
        case HOMONYM -> {
          for (String id:exact) if (context==null || context.contains(id)) hits.add(id,proof,Reason.EXACT);
        }
        default -> {
          if (result.kind()==Kind.DOUBT) hits.uncertain=result.reason();
        }
      }
    }
    return hits;
  }

  /** Each column shares one vote among the entries it indicates. */
  private static Map<String,Offer> votes(Collection<Hits> columns) {
    var votes=new HashMap<String,Offer>();
    for (Hits hits:columns) for (String iri:hits.proofs.keySet())
      votes.merge(iri,new Offer(0,true,1.0/hits.proofs.size()),(a,b)->new Offer(0,true,a.share()+b.share()));
    return votes;
  }

  private static Outcome unresolved(Result result) { return new Outcome(result,List.of()); }

  public Outcome resolve(Map<String,String> originals,LocalDate date) {
    if (date==null) return unresolved(Result.no(Reason.REFERENCE_DATE_MISSING));
    if (!validity.contains(date)) return unresolved(Result.no(Reason.RULE_OUT_OF_PERIOD));
    if (!covers(date)) throw new IllegalArgumentException("G14_PERIOD");
    var evidence=new LinkedHashMap<String,Hits>();
    var order=new ArrayList<>(columns.keySet());
    order.remove(primary);
    order.add(primary);
    Set<String> intersection=null;
    for (String field:order) {
      Hits hits=union(field,originals.get(field),primary.equals(field)?intersection:null);
      if (hits.uncertain!=null) return unresolved(hits.doubt(hits.uncertain,hits.proofs.keySet()));
      if (hits.proofs.isEmpty()) {
        if (optional.contains(field) && hits.miss==Reason.FIELD_MISSING) continue;
        return unresolved(Result.no(hits.miss));
      }
      evidence.put(field,hits);
      if (intersection==null) intersection=new TreeSet<>(hits.proofs.keySet());
      else intersection.retainAll(hits.proofs.keySet());
      if (intersection.isEmpty()) return unresolved(Result.doubt(Reason.CONFLICTING_EVIDENCE,votes(evidence.values())));
    }
    if (intersection.size()!=1) return unresolved(evidence.get(primary).doubt(Reason.HOMONYM,intersection));
    String id=intersection.iterator().next();
    var proofs=new ArrayList<Proof>();
    Reason reason=Reason.EXACT;
    for (String field:columns.keySet()) if (evidence.containsKey(field)) {
      var hit=evidence.get(field);
      proofs.add(hit.proofs.get(id));
      if (hit.reasons.get(id)==Reason.UNIQUE) reason=Reason.UNIQUE;
    }
    return new Outcome(Result.yes(id,reason),List.copyOf(proofs));
  }
}
