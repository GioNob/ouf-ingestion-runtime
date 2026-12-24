package ouf.codelist.bounds;

import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.time.LocalDate;
import java.util.*;
import java.util.regex.Pattern;
import ouf.codelist.v3.G14;
import ouf.codelist.v3.G14.*;
import ouf.codelist.v3.RowIndex;
import ouf.codelist.v3.RowIndex.*;

/** Outcome of one cell when the frozen engine stops with G14_LIMIT. Never a positive.
 * NEGATIVE is a proof: some column has no entry satisfying the conditions every G14 candidate satisfies.
 * Otherwise DOUBT, whose alternatives are the entries that the proof leaves open, those in force first.
 * Keep this file identical in Ingestion and UDP. */
public final class CellBounds {
  /** Scalars of an original that the v3 contract can carry. */
  public static final int ORIGINAL=4096;
  private static final Pattern TOKEN=Pattern.compile("([\\p{L}\\p{N}]+)(\\.?)");

  public static boolean limit(IllegalArgumentException error) { return "G14_LIMIT".equals(error.getMessage()); }
  public static boolean oversize(String original) {
    return original!=null && original.codePointCount(0,original.length())>ORIGINAL;
  }

  private record Word(String text,boolean dot,boolean fixed,int[] letters,int[] scanned) {}
  private record Text(String key,int[] letters,List<Word> words) {}
  private record Named(Concept concept,Text text) {}
  private static final class Column {
    final List<Named> labels=new ArrayList<>();
    final Map<String,List<Concept>> codes=new HashMap<>();
  }

  private final Tables tables;
  private final Set<String> function,negation;
  private final Map<Integer,Integer> ocr=new HashMap<>();
  private final Map<Integer,String> fold=new HashMap<>();
  private final Map<String,Column> columns=new TreeMap<>();
  private final String primary;
  private final Period validity;

  public CellBounds(Tables tables,byte[] lists,String primary,List<Route> routes,Period validity,List<Concept> concepts) {
    this.tables=tables;
    this.primary=primary;
    this.validity=validity;
    var lines=new String(lists,StandardCharsets.UTF_8).lines().toList();
    function=Set.of(lines.get(0).split(" "));
    negation=Set.of(lines.get(1).split(" "));
    for (String pair:lines.get(4).split(" ")) ocr.put(pair.codePointAt(0),pair.codePointAt(1));
    for (String line:lines.subList(5,lines.size())) {
      int i=line.indexOf(' ');
      if (i>0) fold.put(Integer.parseInt(line.substring(0,i)),line.substring(i+1));
    }
    for (int i=0;i<routes.size();i++) {
      var route=routes.get(i);
      var column=columns.computeIfAbsent(route.field(),k->new Column());
      for (var concept:concepts) if (concept.period()!=null)
        for (String raw:concept.keys().getOrDefault(i,List.of())) {
          if (route.criterion()!=Criterion.LABEL || numeric(raw))
            column.codes.computeIfAbsent(raw,k->new ArrayList<>()).add(concept);
          else {
            var text=text(raw);
            if (!text.words.isEmpty()) column.labels.add(new Named(concept,text));
          }
        }
    }
  }

  // The same reading as the engine, without its bounds.
  private Text text(String raw) {
    var folded=new StringBuilder();
    raw.codePoints().forEach(cp->{
      String special=fold.get(cp);
      if (special==null) folded.appendCodePoint(Character.toLowerCase(cp));
      else folded.append(special);
    });
    var base=new StringBuilder();
    Normalizer.normalize(folded,Normalizer.Form.NFD).codePoints()
        .filter(c->Character.getType(c)!=Character.NON_SPACING_MARK).forEach(base::appendCodePoint);
    var all=new ArrayList<Word>();
    var matcher=TOKEN.matcher(base);
    while (matcher.find()) all.add(word(matcher.group(1),!matcher.group(2).isEmpty()));
    var content=new ArrayList<Word>();
    for (int i=0;i<all.size();i++) {
      var w=all.get(i);
      if (!function.contains(w.text) || w.letters.length==1 && (w.dot || i==all.size()-1)) content.add(w);
    }
    var key=String.join(" ",all.stream().map(Word::text).toList());
    return new Text(key,key.codePoints().sorted().toArray(),content.isEmpty()?all:content);
  }
  String key(String raw) { return text(raw).key; }

  private Word word(String s,boolean dot) {
    int[] letters=s.codePoints().sorted().toArray();
    boolean digits=s.codePoints().allMatch(Character::isDigit);
    return new Word(s,dot,letters.length==1 || digits || negation.contains(s),letters,
        digits?letters:s.codePoints().map(c->ocr.getOrDefault(c,c)).sorted().toArray());
  }

  private static boolean numeric(String raw) {
    return raw.codePoints().anyMatch(Character::isDigit) && raw.codePoints().noneMatch(Character::isLetter);
  }
  private static int anchored(int n) { return n<4?0:n<7?1:n<10?2:3; }

  // Each edit changes at most one element of the multiset, a transposition none.
  private static boolean within(int[] a,int[] b,int errors) {
    int need=Math.max(a.length,b.length)-errors;
    for (int i=0,j=0;need>0;) {
      if (a.length-i<need || b.length-j<need) return false;
      if (a[i]<b[j]) i++;
      else if (a[i]>b[j]) j++;
      else { i++; j++; need--; }
    }
    return true;
  }

  private static boolean close(Word w,Word label) {
    if (w.text.equals(label.text)) return true;
    if (w.dot && w.letters.length<=5 && label.text.startsWith(w.text)) return true;
    return (!w.fixed || w.dot) && !label.fixed && within(w.scanned,label.letters,anchored(w.scanned.length));
  }

  /** Every G14 candidate is near as a whole, or explains min(m,n) content words of the text one by one.
   * A partial match also covers half of the information, impossible when m is more than twice n. */
  private static boolean open(Text text,Text label) {
    if (within(text.letters,label.letters,Math.min(text.letters.length/5,3))) return true;
    int m=text.words.size(), n=label.words.size(), need=Math.min(m,n);
    if (m>2*n) return false;
    for (int i=0;m-i>=need;i++) {
      var word=text.words.get(i);
      if (label.words.stream().anyMatch(z->close(word,z)) && --need==0) return true;
    }
    return false;
  }

  private static boolean started(Period p,LocalDate date) { return p.from()==null || !date.isBefore(p.from()); }
  private static boolean contains(Period p,LocalDate date) {
    return started(p,date) && (p.until()==null || date.isBefore(p.until()));
  }

  // Ceased entries compete in the search, future ones do not.
  private Set<String> entries(Column column,String raw,LocalDate date,Set<String> current) {
    var ids=new TreeSet<String>();
    for (var c:column.codes.getOrDefault(raw,List.of())) if (contains(c.period(),date)) ids.add(c.iri());
    current.addAll(ids);
    if (numeric(raw)) return ids;
    var text=text(raw);
    if (!text.words.isEmpty()) for (var label:column.labels)
      if (started(label.concept.period(),date) && !ids.contains(label.concept.iri()) && open(text,label.text)) {
        ids.add(label.concept.iri());
        if (contains(label.concept.period(),date)) current.add(label.concept.iri());
      }
    return ids;
  }

  private boolean excessive(String raw) {
    if (oversize(raw)) return true;
    try { tables.normalize(raw); return false; }
    catch (IllegalArgumentException stop) {
      if (!limit(stop)) throw stop;
      return true;
    }
  }

  private static Outcome negative(Reason reason) {
    return new Outcome(new Result(Kind.NEGATIVE,null,reason,List.of()),List.of());
  }
  private static Outcome doubt(Reason reason,Set<String> ids,Set<String> current) {
    var order=Comparator.comparing((String iri)->!current.contains(iri)).thenComparing(Comparator.naturalOrder());
    return new Outcome(new Result(Kind.DOUBT,null,reason,ids.stream().sorted(order).limit(5).toList()),List.of());
  }

  public Outcome resolve(Map<String,String> originals,LocalDate date) {
    if (!contains(validity,date)) return negative(Reason.RULE_OUT_OF_PERIOD);
    if (originals.get(primary)==null || originals.get(primary).isEmpty())
      return negative(Reason.FIELD_MISSING);
    var present=columns.keySet().stream().filter(f->originals.get(f)!=null && !originals.get(f).isEmpty()).toList();
    var suspects=present.stream().filter(f->excessive(originals.get(f))).toList();
    Set<String> common=null;
    var all=new TreeSet<String>();
    var current=new HashSet<String>();
    // The search itself can also stop on a short text: then no column is known to be innocent.
    for (String field:suspects.isEmpty()?present:suspects) {
      var ids=entries(columns.get(field),originals.get(field),date,current);
      if (ids.isEmpty()) return negative(Reason.NONE);
      all.addAll(ids);
      if (common==null) common=ids;
      else common.retainAll(ids);
    }
    if (common.isEmpty()) return doubt(Reason.CONFLICTING_EVIDENCE,all,current);
    return doubt(common.size()==1?Reason.WEAK:Reason.MULTIPLE,common,current);
  }
}
