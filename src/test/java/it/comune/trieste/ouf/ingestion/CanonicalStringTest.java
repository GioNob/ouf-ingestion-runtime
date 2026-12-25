package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Every hash of the contracts depends on these bytes. */
class CanonicalStringTest {
  private static String written(String value){
    var out=new StringBuilder();
    VerticalCanonicalJson.string(value,out);
    return out.toString();
  }
  @Test void everyCharacterOfTheBasicPlaneIsWrittenAsRfc8785Asks(){
    var names=Map.of('"',"\\\"",'\\',"\\\\",'\n',"\\n",'\r',"\\r",'\t',"\\t",'\b',"\\b",'\f',"\\f");
    for(int i=0;i<=0xffff;i++){
      char c=(char)i;
      if(Character.isSurrogate(c))continue;
      String expected=names.containsKey(c)?names.get(c):c<32?String.format("\\u%04x",i):""+c;
      assertEquals('"'+expected+'"',written(""+c));
      assertEquals("\"à"+expected+expected+"z\"",written("à"+c+c+"z"));
    }
  }
  @Test void pairsStayWholeAndTheTextIsReadBackEqual()throws Exception{
    var random=new Random(445);
    var pieces=List.of("a","è","\"","\\","\n","\u0001","\uD83D\uDE00","\u20ac","\u007f","via Roma 1");
    for(int n=0;n<5000;n++){
      var text=new StringBuilder();
      for(int i=random.nextInt(12);i>0;i--)text.append(pieces.get(random.nextInt(pieces.size())));
      assertEquals(text.toString(),LotJson.JSON.readTree(written(text.toString()).getBytes(StandardCharsets.UTF_8)).textValue());
    }
  }
  @ParameterizedTest @ValueSource(strings={"high","highEnd","low","swapped"})
  void halfAPairIsRefused(String kind){
    String text=switch(kind){case "high" -> "a\uD83Db";case "highEnd" -> "a\uD83D";case "low" -> "\uDE00";default -> "\uDE00\uD83D";};
    assertThrows(RuntimeException.class,()->written(text));
  }

  /** The bytes as they were written before: names in a sorted set, one text for the whole value, then UTF-8. */
  private static void before(JsonNode n,StringBuilder out){
    if(n.isObject()){
      var keys=new TreeSet<String>();
      n.fieldNames().forEachRemaining(keys::add);
      out.append('{');
      boolean first=true;
      for(String key:keys){
        if(!first)out.append(',');
        first=false;
        VerticalCanonicalJson.string(key,out);
        out.append(':');
        before(n.get(key),out);
      }
      out.append('}');
    }else if(n.isArray()){
      out.append('[');
      for(int i=0;i<n.size();i++){if(i>0)out.append(',');before(n.get(i),out);}
      out.append(']');
    }else if(n.isTextual())VerticalCanonicalJson.string(n.textValue(),out);
    else if(n.isIntegralNumber() && n.bigIntegerValue().abs().bitLength()<=53)out.append(n.asText());
    else if(n.isNull() || n.isBoolean())out.append(n.asText());
    else throw LotJson.invalid();
  }
  private static String answer(java.util.concurrent.Callable<byte[]> call){
    try{return HexFormat.of().formatHex(call.call());}
    catch(Exception refused){return refused.getClass().getName()+" "+refused.getMessage();}
  }
  private static String text(Random random){
    var text=new StringBuilder();
    for(int i=random.nextInt(8);i>0;i--)switch(random.nextInt(9)){
      case 0 -> text.append((char)random.nextInt(0x80));
      case 1 -> text.append((char)random.nextInt(0x800));
      case 2 -> text.append((char)random.nextInt(random.nextInt(8)==0?0x10000:0xd800));
      case 3 -> text.appendCodePoint(0x10000+random.nextInt(0x100000));
      case 4 -> text.append("x".repeat(random.nextInt(1500)));
      default -> text.append(List.of("a","B","\"","\\","\n","\u007f","\u0080","\u07ff","\uffff","via Roma 1").get(random.nextInt(10)));
    }
    return text.toString();
  }
  private static JsonNode value(Random random,int depth){
    var nodes=JsonNodeFactory.instance;
    int kind=random.nextInt(depth>4?7:11);
    return switch(kind){
      case 0 -> nodes.numberNode(random.nextInt());
      case 1 -> nodes.numberNode(random.nextBoolean()?random.nextLong()>>random.nextInt(64)
          :List.of(1L<<53,(1L<<53)-1,-(1L<<53),1-(1L<<53),Long.MIN_VALUE,Long.MAX_VALUE).get(random.nextInt(6)));
      case 2 -> random.nextInt(8)>0?nodes.booleanNode(random.nextBoolean()):random.nextBoolean()?nodes.numberNode(1.0)
          :nodes.numberNode(java.math.BigInteger.ONE.shiftLeft(52+random.nextInt(3)));
      case 3 -> nodes.nullNode();
      case 4,5,6 -> nodes.textNode(text(random));
      case 7,8 -> {
        var array=nodes.arrayNode();
        for(int i=random.nextInt(5);i>0;i--)array.add(value(random,depth+1));
        yield array;
      }
      default -> {
        var object=nodes.objectNode();
        for(int i=random.nextInt(9);i>0;i--)object.set(text(random),value(random,depth+1));
        yield object;
      }
    };
  }
  @Test void wholeValuesHaveTheSameBytesAndTheSameRefusalsAsBefore(){
    var random=new Random(480);
    int written=0,refused=0;
    for(int n=0;n<60_000;n++){
      var value=value(random,0);
      String expected=answer(()->{
        var out=new StringBuilder();
        before(value,out);
        return out.toString().getBytes(StandardCharsets.UTF_8);
      });
      assertEquals(expected,answer(()->LotJson.canonical(value)),value::toString);
      if(expected.startsWith("java")){
        refused++;
        assertThrows(IllegalArgumentException.class,()->LotJson.h(value));
      }else{
        written++;
        assertEquals(LotJson.digest(HexFormat.of().parseHex(expected)),LotJson.h(value));
      }
    }
    assertTrue(written>20_000 && refused>1000,written+" "+refused);
  }
  @Test void theHashIsThatOfTheBytes()throws Exception{
    assertEquals("sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",LotJson.h(LotJson.obj()));
    assertEquals(LotJson.h(LotJson.obj()),LotJson.digest("{}".getBytes(StandardCharsets.UTF_8)));
  }
}
