package ouf.codelist.bounds;

import java.time.LocalDate;
import java.util.*;
import ouf.codelist.v3.G14;
import ouf.codelist.v3.RowIndex;
import ouf.codelist.v3.RowIndex.*;

/** One rule against one vocabulary: the frozen engine, or CellBounds for a cell where it stops with G14_LIMIT.
 * Rows arrive in any order of date, so a few recent intervals stay ready. Callers serialize access.
 * Keep this file identical in every module that resolves cells. */
public final class CellIndex {
  /** The concepts held by all the retained intervals stay below this number, or belong to one interval. */
  static final int INTERVALS=16, CONCEPTS=12000;

  private final G14.Tables tables;
  private final byte[] lists;
  private final String primary;
  private final List<Route> routes;
  private final Set<String> optional;
  private final Period validity;
  private final List<Concept> concepts;
  private final TreeSet<LocalDate> cuts=new TreeSet<>();
  // Empty when the vocabulary itself exceeds the limits of the engine in that interval.
  private final Map<LocalDate,Optional<RowIndex>> recent=new LinkedHashMap<>(16,.75f,true);
  private final int retained;
  private CellBounds bounds;
  private int builds;

  public CellIndex(G14.Tables tables,byte[] lists,String primary,List<Route> routes,Set<String> optional,
                   Period validity,List<Concept> concepts) {
    this.tables=tables;
    this.lists=lists;
    this.primary=primary;
    this.routes=routes;
    this.optional=optional;
    this.validity=validity;
    this.concepts=concepts;
    cuts.add(LocalDate.MIN);
    for (var c:concepts) if (c.period()!=null) {
      if (c.period().from()!=null) cuts.add(c.period().from());
      if (c.period().until()!=null) cuts.add(c.period().until());
    }
    retained=Math.clamp(CONCEPTS/Math.max(1,concepts.size()),1,INTERVALS);
  }

  /** How many times an index was built, and how many intervals are ready now. */
  public int builds() { return builds; }
  int ready() { return recent.size(); }

  private Optional<RowIndex> build(LocalDate date) {
    builds++;
    try { return Optional.of(new RowIndex(tables,primary,routes,optional,validity,concepts,date)); }
    catch (IllegalArgumentException stop) {
      if (!CellBounds.limit(stop)) throw stop;
      return Optional.empty();
    }
  }

  private Optional<RowIndex> at(LocalDate date) {
    var interval=cuts.floor(date);
    var index=recent.get(interval);
    if (index!=null) return index;
    // Make room first: the old and the new index never coexist beyond the bound.
    if (recent.size()>=retained) recent.remove(recent.keySet().iterator().next());
    index=build(date);
    recent.put(interval,index);
    return index;
  }

  public Outcome resolve(Map<String,String> originals,LocalDate date) {
    var index=at(date);
    if (index.isPresent()) try { return index.get().resolve(originals,date); }
    catch (IllegalArgumentException stop) { if (!CellBounds.limit(stop)) throw stop; }
    if (bounds==null) bounds=new CellBounds(tables,lists,primary,routes,validity,concepts);
    return bounds.resolve(originals,date);
  }
}
