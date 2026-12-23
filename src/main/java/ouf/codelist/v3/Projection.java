package ouf.codelist.v3;

import java.net.URI;
import java.util.*;
import static ouf.codelist.v3.RowIndex.*;

/** Typed projection of the authenticated v2 index. Null language denotes an untagged label. */
public final class Projection {
  private Projection() {}
  public record Label(String kind,String language,String value) {}
  public record IdentifierType(String predicate,String value,String language,String datatype) {}
  public record Identifier(IdentifierType type,String value) {}
  public record Identity(String predicate,String source,String iri) {}
  public record Target(String range,String branch,String level) {}
  public record Filter(Route route,IdentifierType type,List<String> languages,List<String> kinds) {}
  public record Item(String iri,List<String> types,List<String> branches,List<String> levels,
                     List<String> notations,List<Identifier> identifiers,List<Label> labels,
                     List<String> parents,Period period) {}

  public static List<Concept> project(Target target,List<Filter> routes,List<Item> items) {
    G14.limit(!routes.isEmpty() && routes.size()<=32 && items.size()<=100000);
    var out=new ArrayList<Concept>();
    int total=0;
    for (Item item:items) {
      if (!item.types.contains(target.range) || target.branch!=null && !item.branches.contains(target.branch)
          || target.level!=null && !item.levels.contains(target.level)) continue;
      var keys=new HashMap<Integer,List<String>>();
      for (int i=0;i<routes.size();i++) {
        Filter f=routes.get(i);
        var values=switch (f.route.criterion()) {
          case NOTATION -> item.notations;
          case IDENTIFIER -> item.identifiers.stream().filter(id->id.type.equals(f.type)).map(Identifier::value).toList();
          case LABEL -> item.labels.stream().filter(l->f.kinds.contains(l.kind)
              && f.languages.stream().anyMatch(language->Objects.equals(language,l.language))).map(Label::value).toList();
        };
        total+=values.size();
        G14.limit(total<=500000);
        if (!values.isEmpty()) keys.put(i,values);
      }
      out.add(new Concept(item.iri,item.period,item.parents,keys));
    }
    return out;
  }

  private static String origin(String value) {
    try {
      URI uri=URI.create(value);
      if (uri.getHost()!=null && uri.getRawUserInfo()==null) return uri.getScheme()+"://"+uri.getRawAuthority();
    } catch (IllegalArgumentException invalid) { return null; }
    return null;
  }

  /** Only call after verifying the governed DIRECT_UNIQUE decision. */
  public static Optional<Identity> stable(List<Identity> links,String predicate,String source,String authority) {
    if (!authority.equals(origin(authority))) throw new IllegalArgumentException("CODELIST_AUTHORITY");
    var direct=links.stream().filter(x->x.predicate.equals(predicate) && x.source.equals(source)).distinct().toList();
    return direct.size()==1 && authority.equals(origin(direct.getFirst().iri))?Optional.of(direct.getFirst()):Optional.empty();
  }
}
