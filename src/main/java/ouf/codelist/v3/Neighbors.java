package ouf.codelist.v3;

import java.util.*;

/** Inverted character and bigram postings. A transposition destroys at most three bigrams.
 * Counts are upper bounds until the exact multiset and banded OSA checks. */
final class Neighbors {
  private record Key(String text,int[] points,int[] sorted,long signature) {}

  // Each edit can introduce at most one previously absent scalar. Collisions only admit extra work.
  private static long signature(int[] points) {
    long mask=0;
    for (int c:points) mask|=1L<<(c&63);
    return mask;
  }
  private final List<Key> keys=new ArrayList<>();
  private final Map<Long,int[]> postings=new HashMap<>();
  private final Map<Integer,List<Integer>> byLength=new HashMap<>();
  private static final int[] EMPTY={};

  Neighbors(Collection<String> texts) {
    var lists=new HashMap<Long,List<Integer>>();
    for (String text:texts) {
      int id=keys.size();
      int[] points=text.codePoints().toArray(), sorted=points.clone();
      Arrays.sort(sorted);
      keys.add(new Key(text,points,sorted,signature(points)));
      byLength.computeIfAbsent(points.length,k->new ArrayList<>()).add(id);
      for (int i=0;i<points.length;i++) {
        lists.computeIfAbsent((long)points[i],k->new ArrayList<>()).add(id);
        if (i>0) lists.computeIfAbsent(pair(points,i),k->new ArrayList<>()).add(id);
      }
    }
    lists.forEach((g,ids)->postings.put(g,ids.stream().mapToInt(Integer::intValue).toArray()));
  }

  private static long pair(int[] q,int i) { return ((q[i-1]+1L)<<21) | q[i]; }

  Map<String,Integer> within(String query,int e) {
    var out=new LinkedHashMap<String,Integer>();
    int[] q=query.codePoints().toArray(), sorted=q.clone();
    Arrays.sort(sorted);
    long mask=signature(q);
    boolean pairs=q.length-1>3*e;
    int lower=pairs?q.length-1-3*e:q.length-e;
    var seen=new HashSet<Long>();
    var hits=new short[keys.size()];
    var candidates=new ArrayList<Integer>();
    if (lower<=0) {
      for (int n=1;n<=q.length+e;n++) candidates.addAll(byLength.getOrDefault(n,List.of()));
    } else {
      for (int i=pairs?1:0;i<q.length;i++) {
        long gram=pairs?pair(q,i):q[i];
        if (seen.add(gram)) for (int id:postings.getOrDefault(gram,EMPTY))
          if (++hits[id]==lower) candidates.add(id);
      }
    }
    long work=0;
    var buf=new int[3][q.length+1];
    for (int id:candidates) {
      Key k=keys.get(id);
      if (Math.abs(k.points.length-q.length)>e || Long.bitCount(mask&~k.signature)>e
          || Long.bitCount(k.signature&~mask)>e || !compatible(sorted,k.sorted,e)) continue;
      work+=(long)q.length*(2*e+1);
      G14.limit(work<=16000000);
      int d=distance(k.points,q,e,buf);
      if (d<=e) out.put(k.text,d);
    }
    return out;
  }

  private static boolean compatible(int[] a,int[] b,int e) {
    int need=Math.max(a.length,b.length)-e;
    for (int i=0,j=0;need>0;) {
      if (a.length-i<need || b.length-j<need) return false;
      if (a[i]<b[j]) i++;
      else if (a[i]>b[j]) j++;
      else { i++; j++; need--; }
    }
    return true;
  }

  static int distance(String x,String y,int e) {
    int[] b=y.codePoints().toArray();
    return distance(x.codePoints().toArray(),b,e,new int[3][b.length+1]);
  }

  private static int distance(int[] a,int[] b,int e,int[][] buf) {
    if (Math.abs(a.length-b.length)>e) return e+1;
    int[] old=buf[0],prev=buf[1],row=buf[2];
    for (int j=0;j<=b.length;j++) prev[j]=j;
    for (int i=1;i<=a.length;i++) {
      int start=Math.max(1,i-e),end=Math.min(b.length,i+e);
      row[start-1]=start==1?i:e+1;
      if (end<b.length) row[end+1]=e+1;
      int min=row[start-1];
      for (int j=start;j<=end;j++) {
        int d=Math.min(Math.min(row[j-1],prev[j])+1,prev[j-1]+(a[i-1]==b[j-1]?0:1));
        if (i>=2 && j>=2 && a[i-1]==b[j-2] && a[i-2]==b[j-1]) d=Math.min(d,old[j-2]+1);
        row[j]=d;
        min=Math.min(min,d);
      }
      if (min>e) return e+1;
      int[] temp=old; old=prev; prev=row; row=temp;
    }
    return prev[b.length];
  }
}
