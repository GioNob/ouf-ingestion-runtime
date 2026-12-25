package ouf.codelist.v3;

import java.nio.charset.StandardCharsets;
import java.security.*;
import java.text.Normalizer;
import java.util.*;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/** G14. An immutable index, with all query state local to one invocation. */
public final class G14 {
  public enum Kind { POSITIVE, NEGATIVE, DOUBT }
  public enum Reason {
    EMPTY, OUTSIDE_CONTEXT, EXACT, HOMONYM, DAMAGED_NEGATION, CLOSE_RIVAL,
    UNIQUE, WEAK, MULTIPLE, PARTIAL, NONE, EXACT_RETIRED, UNIQUE_RETIRED,
    FIELD_MISSING, PLACEHOLDER, INVALID_INTERVAL, OUT_OF_PERIOD, CONFLICTING_EVIDENCE,
    REFERENCE_DATE_MISSING, REFERENCE_DATE_INVALID, RULE_OUT_OF_PERIOD
  }
  public record Entry(String iri,String stable,String[] labels,String[] parents) {}
  public record Result(Kind kind,String iri,Reason reason,List<String> alternatives) {
    static Result no(Reason reason) { return new Result(Kind.NEGATIVE,null,reason,List.of()); }
    static Result yes(String iri,Reason reason) { return new Result(Kind.POSITIVE,iri,reason,List.of()); }
    static Result doubt(Reason reason,Map<String,Offer> offers) {
      return new Result(Kind.DOUBT,null,reason,offers.entrySet().stream()
          .sorted(Map.Entry.<String,Offer>comparingByValue().thenComparing(Map.Entry.comparingByKey()))
          .limit(5).map(Map.Entry::getKey).toList());
    }
  }
  /** How plausible an entry is, for the person who solves a doubt. The first ones have fewer errors, then are in force,
   * then share more of their information with the text. The IRI only makes the order the same everywhere. */
  record Offer(int errors,boolean current,double share) implements Comparable<Offer> {
    static final Offer EXACT=new Offer(0,true,1);
    private static final Comparator<Offer> ORDER=Comparator.comparingInt(Offer::errors)
        .thenComparing(Offer::current,Comparator.reverseOrder()).thenComparing(Offer::share,Comparator.reverseOrder());
    @Override public int compareTo(Offer other) { return ORDER.compare(this,other); }
    static void add(Map<String,Offer> offers,String iri,Offer offer) {
      offers.merge(iri,offer,(a,b)->a.compareTo(b)<=0?a:b);
    }
  }

  private static final String DATA="7bb5a0dba81adbe6824fdd27f7e723c0d2e530abf9024e5425cc8962090127b4";
  private static String digest(byte[] bytes) {
    try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
    catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
  }
  public static Tables tables(byte[] bytes) {
    if (!DATA.equals(digest(bytes))) throw new IllegalArgumentException("G14_DATA");
    return new Tables(new String(bytes,StandardCharsets.UTF_8).lines().toList());
  }

  public static final class Tables {
    private final Set<String> function,negation,keys,optical,attested=new HashSet<>();
    private final Map<Integer,Integer> ocr=new HashMap<>();
    private final Map<Integer,String> fold=new HashMap<>();
    private Tables(List<String> lines) {
      function=Set.of(lines.get(0).split(" "));
      negation=Set.of(lines.get(1).split(" "));
      keys=Set.of(lines.get(2).split(" "));
      optical=Set.of(lines.get(3).split(" "));
      for (String pair:lines.get(4).split(" ")) ocr.put(pair.codePointAt(0),pair.codePointAt(1));
      for (String line:lines.subList(5,lines.size())) {
        int i=line.indexOf(' ');
        if (i<0) attested.add(line);
        else fold.put(Integer.parseInt(line.substring(0,i)),line.substring(i+1));
      }
    }
    private static final Pattern TOKEN=Pattern.compile("([\\p{L}\\p{N}]+)(\\.?)");
    private List<Token> tokens(String text) {
      limit(text.length()<=8192 && length(text)<=4096);
      limit(text.codePoints().noneMatch(cp->cp>=0xd800 && cp<=0xdfff));
      var folded=new StringBuilder();
      text.codePoints().forEach(cp->{
        String special=fold.get(cp);
        if (special==null) folded.appendCodePoint(Character.toLowerCase(cp));
        else folded.append(special);
      });
      var base=new StringBuilder();
      Normalizer.normalize(folded,Normalizer.Form.NFD).codePoints()
          .filter(c->Character.getType(c)!=Character.NON_SPACING_MARK).forEach(base::appendCodePoint);
      var matcher=TOKEN.matcher(base);
      var result=new ArrayList<Token>();
      while (matcher.find()) {
        limit(result.size()<64);
        result.add(new Token(matcher.group(1),!matcher.group(2).isEmpty()));
      }
      limit(length(key(result))<=512);
      return result;
    }
    public String normalize(String text) { return key(tokens(text)); }
    private String translate(String word) {
      var out=new StringBuilder();
      word.codePoints().forEach(c->out.appendCodePoint(ocr.getOrDefault(c,c)));
      return out.toString();
    }
    private boolean mechanical(String x,String z) {
      int[] a=x.codePoints().toArray(),b=z.codePoints().toArray();
      if (a.length<b.length) return true;
      int i=0;
      while (i<b.length && a[i]==b[i]) i++;
      if (a.length==b.length) {
        for (int j=i+1;j<a.length;j++) if (a[j]!=b[j]) return true;
        return keys.contains(pair(a[i],b[i])) || optical.contains(pair(Math.min(a[i],b[i]),Math.max(a[i],b[i])));
      }
      return i>0 && adjacent(a[i-1],a[i]) || i+1<a.length && adjacent(a[i+1],a[i]);
    }
    private static String pair(int a,int b) { return new String(new int[]{a,b},0,2); }
    private boolean adjacent(int a,int b) { return a==b || keys.contains(pair(a,b)); }
  }

  static void limit(boolean ok) { if (!ok) throw new IllegalArgumentException("G14_LIMIT"); }
  private record Token(String word,boolean dot) {}
  private static int length(String s) { return s.codePointCount(0,s.length()); }
  private static String key(List<Token> tokens) {
    var join=new StringJoiner(" ");
    for (var t:tokens) join.add(t.word);
    return join.toString();
  }
  private List<Token> full(List<Token> tokens) {
    var out=new ArrayList<Token>();
    for (int i=0;i<tokens.size();i++) {
      var t=tokens.get(i);
      if (!data.function.contains(t.word) || length(t.word)==1 && (t.dot || i==tokens.size()-1)) out.add(t);
    }
    return out.isEmpty()?tokens:out;
  }
  private static boolean digits(String s) { return s.codePoints().allMatch(Character::isDigit); }
  private boolean protectedWord(String s) { return length(s)==1 || digits(s) || data.negation.contains(s); }
  private boolean known(String s) {
    return per.containsKey(s) || data.attested.contains(digest(s.getBytes(StandardCharsets.UTF_8)));
  }
  private static List<String> select(List<String> words,Predicate<String> predicate) {
    return words.stream().filter(predicate).sorted().toList();
  }

  private final class Label {
    final String key;
    final Map<String,Set<String>> parents=new TreeMap<>();
    final List<String> words,protectedWords,rest,neg;
    final int count;
    Label(String key,List<Token> tokens) {
      this.key=key;
      count=tokens.size();
      words=full(tokens).stream().map(Token::word).toList();
      protectedWords=select(words,G14.this::protectedWord);
      neg=select(words,data.negation::contains);
      rest=select(words,w->!data.negation.contains(w));
    }
  }
  private final Tables data;
  private final Map<String,String> current=new HashMap<>();
  private final Map<String,Label> index=new TreeMap<>();
  private final NavigableMap<String,List<Label>> per=new TreeMap<>();
  private final Map<List<String>,List<Label>> twins=new HashMap<>();
  private final Map<String,Double> info=new HashMap<>();
  private final Neighbors labels,words;

  public G14(List<Entry> active,List<Entry> retired,Tables tables) {
    data=tables;
    var ancestors=new HashMap<String,Set<String>>();
    var today=new HashSet<String>();
    int total=0;
    long size=0;
    for (var group:List.of(active,retired)) {
      var entries=new ArrayList<>(group);
      entries.sort(Comparator.comparing(Entry::iri).thenComparing(Entry::stable));
      for (var entry:entries) {
        total+=1+entry.parents.length+entry.labels.length;
        limit(total<=500000);
        if (group==active && current.putIfAbsent(entry.stable,entry.iri)!=null
            && !current.get(entry.stable).equals(entry.iri)) throw new IllegalArgumentException("G14_IDENTITY");
        ancestors.computeIfAbsent(entry.stable,k->new HashSet<>()).addAll(Arrays.asList(entry.parents));
        for (String raw:entry.labels) {
          size+=raw.length();
          limit(size<=4000000);
          var tokens=data.tokens(raw);
          String k=key(tokens);
          if (k.isEmpty() || group!=active && today.contains(k)) continue;
          if (group==active) today.add(k);
          var label=index.computeIfAbsent(k,x->new Label(x,tokens));
          label.parents.computeIfAbsent(entry.stable,x->new HashSet<>()).addAll(Arrays.asList(entry.parents));
        }
      }
    }
    for (Label label:index.values()) {
      if (label.parents.size()>1) {
        var roots=new HashSet<>(label.parents.keySet());
        for (String id:label.parents.keySet()) {
          var seen=new HashSet<String>();
          var queue=new ArrayDeque<String>();
          queue.add(id);
          while (!queue.isEmpty()) {
            String x=queue.remove();
            if (seen.add(x)) queue.addAll(ancestors.getOrDefault(x,Set.of()));
            limit(seen.size()<=4096);
          }
          roots.retainAll(seen);
          if (roots.isEmpty()) break;
        }
        if (roots.size()==1) {
          var contexts=new HashSet<String>();
          label.parents.values().forEach(contexts::addAll);
          label.parents.clear();
          label.parents.put(roots.iterator().next(),contexts);
        }
      }
      for (String w:new HashSet<>(label.words)) per.computeIfAbsent(w,k->new ArrayList<>()).add(label);
      twins.computeIfAbsent(label.rest,k->new ArrayList<>()).add(label);
    }
    per.forEach((w,list)->info.put(w,StrictMath.log((index.size()+1.0)/list.size())));
    labels=new Neighbors(index.keySet());
    words=per.keySet().equals(index.keySet())?labels:new Neighbors(per.keySet());
  }

  private record Option(int errors,int level) {}
  private static int broad(int n) { return n<5?0:n<10?1:2; }
  private static int anchored(int n) { return n<4?0:n<7?1:n<10?2:3; }

  private Map<String,Option> options(Token token,Query owner) {
    String w=token.word;
    var out=new LinkedHashMap<String,Option>();
    if (per.containsKey(w)) out.put(w,new Option(0,3));
    if (protectedWord(w) && !token.dot) return out;
    String q=digits(w)?w:data.translate(w);
    boolean fixed=known(w);
    int wide=broad(length(q));
    var near=owner.near(words,q,anchored(length(q)));
    var ordered=new ArrayList<>(near.keySet());
    ordered.sort(Comparator.comparingInt(G14::length).thenComparing(Comparator.naturalOrder()));
    for (String z:ordered) {
      if (z.equals(w) || protectedWord(z)) continue;
      int n=Math.min(length(q),length(z)), d=near.get(z);
      int level;
      if (fixed) level=d<=wide?0:-1;
      else if (d<=broad(n)) level=d!=1 || data.mechanical(q,z)?3:2;
      else if (d<=wide) level=d<=anchored(n)?2:0;
      else level=d<=anchored(n)?1:-1;
      if (level>=0) out.put(z,new Option(d,level));
    }
    if (token.dot && length(w)<=5) for (String z:per.tailMap(w,false).keySet()) {
      if (!z.startsWith(w)) break;
      out.put(z,new Option(0,1));
    }
    return out;
  }

  private record Match(int count,int errors,int level,boolean anchor,double weight) {
    boolean better(Match other) {
      if (count!=other.count) return count>other.count;
      if (errors!=other.errors) return errors<other.errors;
      return level>other.level;
    }
  }
  private record State(int position,long mask) {}
  private record Choice(int index,Option option) {}

  /** One slot per occurrence. Maximize cardinality, minimize cost, then maximize the weakest level. */
  private final class Assignment {
    final List<List<Choice>> choices=new ArrayList<>();
    final Map<State,Match> cache=new HashMap<>();
    final List<String> target,query;
    Assignment(List<Map<String,Option>> options,List<String> target,List<String> query) {
      this.target=target;
      this.query=query;
      var distinct=new LinkedHashSet<>(target);
      for (var map:options) {
        var list=new ArrayList<Choice>();
        for (String word:map.size()<distinct.size()?map.keySet():distinct) {
          var option=map.get(word);
          if (option==null || !distinct.contains(word)) continue;
          for (int i=0;i<target.size();i++) if (target.get(i).equals(word)) list.add(new Choice(i,option));
        }
        if (!list.isEmpty()) choices.add(list);
      }
      choices.sort(Comparator.comparingInt(List::size));
    }
    Match best(int position,long used,int skips) {
      if (position==choices.size()) return new Match(0,0,3,false,0);
      var state=new State(position,used);
      if (cache.containsKey(state)) return cache.get(state);
      limit(cache.size()<65536);
      Match result=skips>0?best(position+1,used,skips-1):null;
      var tried=new HashSet<String>();
      for (Choice choice:choices.get(position)) {
        long bit=1L<<choice.index;
        String word=target.get(choice.index);
        if ((used&bit)!=0 || !tried.add(word)) continue;
        Match tail=best(position+1,used|bit,skips);
        if (tail==null) continue;
        var opt=choice.option;
        Match trial=new Match(tail.count+1,tail.errors+opt.errors,Math.min(tail.level,opt.level),
            tail.anchor || opt.level==3 && length(word)>2 && query.contains(word),tail.weight+info.get(word));
        if (result==null || trial.better(result)) result=trial;
      }
      cache.put(state,result);
      return result;
    }
    Match solve() {
      int skips=choices.size()-Math.min(target.size(),query.size());
      return skips<0?null:best(0,0,skips);
    }
  }

  private static final Pattern NUMBERS=Pattern.compile("\\p{Nd}+");
  private static List<String> numbers(String s) {
    return NUMBERS.matcher(s).results().map(r->r.group()).toList();
  }

  public Result classify(String raw,String context) {
    return new Query(raw,context,null).run();
  }

  /** offers receives the entries of a doubt: several searches can then be put in one order. */
  Result constrained(String raw,Set<String> allowed,Map<String,Offer> offers) {
    var query=new Query(raw,null,allowed);
    var result=query.run();
    if (result.kind==Kind.DOUBT) query.offers.forEach((iri,offer)->Offer.add(offers,iri,offer));
    return result;
  }

  private final class Query {
    final List<Token> tokens,content;
    final String key;
    final List<String> query,protectedWords;
    // When keys and words have the same dictionary the three searches often coincide.
    private Map<String,Integer> shared;
    private int radius;
    private Map<String,Integer> near(Neighbors dictionary,String text,int e) {
      if (words!=labels || !text.equals(key)) return dictionary.within(text,e);
      if (shared==null || radius<e) {
        radius=Math.max(anchored(length(key)),e);
        shared=dictionary.within(text,radius);
      }
      if (radius==e) return shared;
      var subset=new LinkedHashMap<String,Integer>();
      shared.forEach((s,d)->{ if (d<=e) subset.put(s,d); });
      return subset;
    }
    final String context;
    final Set<String> allowed;
    final Map<Label,Integer> wide=new LinkedHashMap<>();
    final Set<Label> strict=new HashSet<>(),altered=new HashSet<>();
    // The partial matches weighed so far, and those that the decision does not need.
    final Map<String,Offer> offers=new HashMap<>();
    final List<Label> skipped=new ArrayList<>();
    final List<Map<String,Option>> opts=new ArrayList<>();

    Query(String raw,String context,Set<String> allowed) {
      this.context=context;
      this.allowed=allowed;
      tokens=data.tokens(raw);
      content=full(tokens);
      key=key(tokens);
      query=content.stream().map(Token::word).toList();
      protectedWords=select(query,G14.this::protectedWord);
    }

    boolean admits(Label label) {
      if (allowed!=null) return label.parents.keySet().stream().anyMatch(allowed::contains);
      return context==null || label.parents.values().stream().anyMatch(c->c.contains(context));
    }

    Set<String> entities(Label label) {
      if (context==null && allowed==null) return label.parents.keySet();
      var ids=new TreeSet<String>();
      label.parents.forEach((id,c)->{
        if (allowed!=null?allowed.contains(id):c.contains(context)) ids.add(id);
      });
      return ids.isEmpty()?label.parents.keySet():ids;
    }

    void offer(Label label,int errors,double share) {
      for (String id:entities(label))
        Offer.add(offers,current.getOrDefault(id,id),new Offer(errors,current.containsKey(id),share));
    }

    /** The outcome is decided: only now look for every other plausible entry, exact being the one written as the text.
     * This search never changes the outcome. If it exceeds a limit, the entries found so far are offered. */
    Result doubt(Reason reason,Label exact) {
      try {
        if (exact!=null) {
          offer(exact,0,1);
          whole();
          combinations();
        }
        skipped.forEach(this::weigh);
      } catch (IllegalArgumentException limit) { }
      wide.forEach((label,errors)->offer(label,errors,1));
      return Result.doubt(reason,offers);
    }

    Result positive(String id,boolean exact) {
      if (current.containsKey(id)) return Result.yes(current.get(id),exact?Reason.EXACT:Reason.UNIQUE);
      return Result.yes(id,exact?Reason.EXACT_RETIRED:Reason.UNIQUE_RETIRED);
    }

    void whole() {
      near(labels,key,Math.min(length(key)/5,3)).forEach((other,d)->{
        Label label=index.get(other);
        if (!admits(label)) return;
        boolean split=label.count!=tokens.size();
        String x=key.replace(" ",""),z=other.replace(" ","");
        if (!label.protectedWords.equals(protectedWords)) {
          if (!split) return;
          if (x.equals(z) && numbers(key).equals(numbers(other))) strict.add(label);
        } else if (split && Neighbors.distance(x,z,d-1)<=d-1) strict.add(label);
        wide.put(label,d);
      });
    }

    void weigh(Label l) {
      int n=l.words.size(), m=query.size();
      Match best=new Assignment(opts,l.words,query).solve();
      if (best==null) return;
      boolean anchor=context!=null || allowed!=null || best.anchor;
      if (best.level==1 && !anchor) return;
      if (m==n && best.errors<=3) {
        wide.merge(l,best.errors,Math::min);
        if (best.level==0) altered.add(l);
        if (best.level>=(anchor?1:3)) strict.add(l);
      } else if (m!=n) {
        double total=0;
        for (String word:l.words) total+=info.get(word);
        total+=StrictMath.log(index.size()+1.0)*(m-best.count);
        if (best.weight>=0.5*total) offer(l,best.errors+m-best.count,best.weight/total);
      }
    }

    void combinations() {
      int size=0;
      for (var token:content) {
        var choices=options(token,this);
        size+=choices.size();
        limit(size<=200000);
        opts.add(choices);
      }
      var hits=new LinkedHashMap<Label,Integer>();
      for (var opt:opts) {
        var seen=new HashSet<Label>();
        for (String w:opt.keySet()) for (Label l:per.get(w))
          if (seen.add(l)) hits.merge(l,1,Integer::sum);
      }
      for (var hit:hits.entrySet()) {
        Label l=hit.getKey();
        int n=l.words.size(), m=query.size();
        if (hit.getValue()<Math.min(m,n) || strict.contains(l) || !admits(l)) continue;
        if (m!=n && !wide.isEmpty()) skipped.add(l);
        else weigh(l);
      }
      var single=tokens.stream().filter(t->length(t.word)==1 || content.contains(t)).map(Token::word).sorted().toList();
      if (single.size()>query.size()) {
        for (Label l:per.getOrDefault(single.getFirst(),List.of()))
          if (admits(l) && l.words.stream().sorted().toList().equals(single)) {
            wide.put(l,0);
            strict.add(l);
          }
      }
      if (!strict.isEmpty()) for (Label l:altered) if (!strict.contains(l)) wide.remove(l);
    }

    boolean damaged() {
      for (String w:query)
        if (length(w)<=6 && !digits(w) && !known(w) && !data.function.contains(w)
            && data.negation.stream().anyMatch(z->Neighbors.distance(w,z,1)<=1)
            && wide.keySet().stream().anyMatch(l->l.neg.isEmpty())) return true;
      for (Label l:wide.keySet()) for (Label twin:twins.get(l.rest)) {
        if (l.neg.equals(twin.neg)) continue;
        int d=Neighbors.distance(key,l.key,512);
        if (Neighbors.distance(key,twin.key,d)<=d) return true;
      }
      return false;
    }

    /** Whether another entry is almost as near. Those found join the candidates. */
    boolean rivals(String chosen) {
      if (query.size()>1 && query.stream().anyMatch(w->per.containsKey(w) && length(w)>2)) return false;
      int e=Collections.min(wide.values())+1;
      for (String w:query) if (!digits(w)) e+=(int)w.codePoints().filter(data.ocr::containsKey).count();
      limit(e<=16);
      var fixed=query.stream().filter(G14.this::known).toList();
      var candidates=new HashMap<Label,Integer>();
      near(labels,key,e).forEach((x,d)->candidates.put(index.get(x),d));
      var opts=new ArrayList<Map<String,Option>>();
      Set<Label> common=null;
      for (String w:query) {
        var near=new HashMap<String,Option>();
        var possible=new HashSet<Label>();
        near(words,w,e).forEach((z,d)->{
          near.put(z,new Option(d,3));
          possible.addAll(per.get(z));
        });
        opts.add(near);
        limit(opts.stream().mapToInt(Map::size).sum()<=200000);
        if (common==null) common=possible;
        else common.retainAll(possible);
        if (common.isEmpty()) break;
      }
      if (common!=null) for (Label l:common) {
        if (candidates.containsKey(l) || l.words.size()!=query.size() || !admits(l)) continue;
        Match best=new Assignment(opts,l.words,query).solve();
        if (best!=null && best.errors<=e) candidates.put(l,best.errors);
      }
      boolean found=false;
      for (var candidate:candidates.entrySet()) {
        Label l=candidate.getKey();
        if (!admits(l)) continue;
        if (l.words.size()==query.size()) {
          if (!l.protectedWords.equals(protectedWords)) continue;
          var free=new ArrayList<>(l.words);
          if (!fixed.stream().allMatch(free::remove)) continue;
        }
        if (entities(l).equals(Set.of(chosen))) continue;
        wide.merge(l,candidate.getValue(),Math::min);
        found=true;
      }
      return found;
    }

    Result run() {
      if (key.isEmpty()) return Result.no(Reason.EMPTY);
      Label exact=index.get(key);
      if (exact!=null) {
        if (!admits(exact)) return doubt(Reason.OUTSIDE_CONTEXT,exact);
        var ids=entities(exact);
        return ids.size()==1?positive(ids.iterator().next(),true):doubt(Reason.HOMONYM,exact);
      }
      whole();
      combinations();
      if (wide.isEmpty()) return offers.isEmpty()?Result.no(Reason.NONE):doubt(Reason.PARTIAL,null);
      var ids=new TreeSet<String>();
      for (Label l:wide.keySet()) ids.addAll(entities(l));
      if (ids.size()!=1) return doubt(Reason.MULTIPLE,null);
      if (strict.isEmpty()) return doubt(Reason.WEAK,null);
      if (damaged()) return doubt(Reason.DAMAGED_NEGATION,null);
      return rivals(ids.first())?doubt(Reason.CLOSE_RIVAL,null):positive(ids.first(),false);
    }
  }
}
