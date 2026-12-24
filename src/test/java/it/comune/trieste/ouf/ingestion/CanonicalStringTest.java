package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;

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
}
