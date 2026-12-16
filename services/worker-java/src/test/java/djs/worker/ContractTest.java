package djs.worker;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The same files are checked by the Python worker in tests/unit/test_contract.py. */
class ContractTest {
  private static final Path CONTRACTS = Path.of("../../contracts");

  static List<Path> valid() throws IOException {
    return samples("valid");
  }

  static List<Path> invalid() throws IOException {
    return samples("invalid");
  }

  private static List<Path> samples(String kind) throws IOException {
    try (var files = Files.list(CONTRACTS.resolve("samples").resolve(kind))) {
      List<Path> found = files.sorted().toList();
      assertTrue(found.size() > 0);
      return found;
    }
  }

  @ParameterizedTest
  @MethodSource
  void valid(Path file) throws Exception {
    JobMessage message = JobMessage.parse(Files.readAllBytes(file));
    assertEquals("0198c1f2-0000-7000-8000-000000000002", message.jobId().toString());
  }

  @ParameterizedTest
  @MethodSource
  void invalid(Path file) throws IOException {
    byte[] value = Files.readAllBytes(file);
    assertThrows(JobMessage.UnreadableMessage.class, () -> JobMessage.parse(value));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "null", "[]", "7", "{", "{} {}"})
  void notAMessage(String value) {
    assertThrows(
        JobMessage.UnreadableMessage.class,
        () -> JobMessage.parse(value.getBytes(StandardCharsets.UTF_8)));
    assertThrows(JobMessage.UnreadableMessage.class, () -> JobMessage.parse(null));
  }

  @Test
  void shortUuidIsRejected() throws IOException {
    String sample = Files.readString(CONTRACTS.resolve("samples/valid/submit.json"));
    String broken = sample.replace("0198c1f2-0000-7000-8000-000000000002", "1-1-1-1-1");
    assertDoesNotThrow(() -> JobMessage.parse(sample.getBytes(StandardCharsets.UTF_8)));
    assertThrows(
        JobMessage.UnreadableMessage.class,
        () -> JobMessage.parse(broken.getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  void everyJavaJobTypeHasAHandler() throws IOException {
    Set<String> expected = new HashSet<>();
    Json.MAPPER
        .readTree(CONTRACTS.resolve("job-types.json").toFile())
        .properties()
        .forEach(
            e -> {
              if (e.getValue().asText().equals("java")) {
                expected.add(e.getKey());
              }
            });
    assertEquals(expected, Handlers.BY_TYPE.keySet());
  }
}
