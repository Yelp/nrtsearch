/*
 * Copyright 2026 Yelp Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.yelp.nrtsearch.tools.cli;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.Version;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.Test;
import picocli.CommandLine;

public class NrtsearchClientCommandTest {

  private static Map<String, String> metadata(String... args) {
    NrtsearchClientCommand command = new NrtsearchClientCommand();
    new CommandLine(command).parseArgs(args);
    return command.getMetadata();
  }

  @Test
  public void testApiKeyAddsAuthorizationHeader() {
    assertEquals(Map.of("authorization", "Bearer my-key"), metadata("--apiKey", "my-key"));
  }

  @Test
  public void testApiKeyKeepsOtherHeaders() {
    assertEquals(
        Map.of("authorization", "Bearer my-key", "nrtsearch-trace", "abc"),
        metadata("--apiKey", "my-key", "-M", "nrtsearch-trace=abc"));
  }

  @Test
  public void testNoApiKeyNoHeader() {
    // Assumes NRTSEARCH_API_KEY isn't set in the test environment.
    assertEquals(Map.of("nrtsearch-trace", "abc"), metadata("-M", "nrtsearch-trace=abc"));
  }

  /** Run the base command and return what it printed to stdout. */
  private static String runAndCaptureStdout(String... args) {
    PrintStream originalOut = System.out;
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (PrintStream capture = new PrintStream(out, true, StandardCharsets.UTF_8)) {
      System.setOut(capture);
      assertEquals(0, new CommandLine(new NrtsearchClientCommand()).execute(args));
    } finally {
      System.setOut(originalOut);
    }
    return out.toString(StandardCharsets.UTF_8);
  }

  @Test
  public void testPrintVersion() {
    assertEquals(Version.CURRENT.toString(), runAndCaptureStdout("--version").strip());
  }

  @Test
  public void testNoCommandPrintsUsage() {
    String output = runAndCaptureStdout();
    assertTrue(output, output.contains("Usage: nrtsearch_client"));
    assertTrue(output, output.contains("liveSettingsV2"));
  }

  @Test
  public void testVersionProvider() {
    assertArrayEquals(
        new String[] {Version.CURRENT.toString()}, new VersionProvider().getVersion());
  }
}
