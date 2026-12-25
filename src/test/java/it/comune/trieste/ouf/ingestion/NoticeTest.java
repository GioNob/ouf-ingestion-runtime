package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class NoticeTest {
  @Test void noticesMatch() throws IOException {
    assertEquals(-1L, Files.mismatch(Path.of("NOTICE"), Path.of("src/main/resources/META-INF/NOTICE")));
  }
}
