/*
 * Copyright 2023 Yelp Inc.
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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.protobuf.BoolValue;
import com.google.protobuf.DoubleValue;
import com.google.protobuf.Int32Value;
import com.google.protobuf.UInt64Value;
import com.yelp.nrtsearch.server.config.IndexStartConfig.IndexDataLocationType;
import com.yelp.nrtsearch.server.grpc.IndexLiveSettings;
import com.yelp.nrtsearch.server.grpc.Mode;
import com.yelp.nrtsearch.server.grpc.StartIndexV2Request;
import com.yelp.nrtsearch.server.grpc.TestServer;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.index.IndexStateManager;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import picocli.CommandLine;
import picocli.CommandLine.Model.OptionSpec;

public class LiveSettingsV2CommandTest {
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  @After
  public void cleanup() {
    TestServer.cleanupServers();
  }

  @AfterClass
  public static void cleanupClass() {
    TestServer.cleanupAll();
  }

  private TestServer getTestServer() throws IOException {
    return TestServer.builder(folder)
        .withAutoStartConfig(true, Mode.PRIMARY, 0, IndexDataLocationType.LOCAL)
        .withLocalStateBackend()
        .build();
  }

  @Test
  public void testVerboseMetrics() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex("test_index");
    server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName("test_index").build());

    assertFalse(server.getGlobalState().getIndexOrThrow("test_index").getVerboseMetrics());

    CommandLine cmd = new CommandLine(new NrtsearchClientCommand());
    int exitCode =
        cmd.execute(
            "--hostname=localhost",
            "--port=" + server.getPort(),
            "liveSettingsV2",
            "--indexName=test_index");
    assertEquals(0, exitCode);
    assertFalse(server.getGlobalState().getIndexOrThrow("test_index").getVerboseMetrics());

    exitCode =
        cmd.execute(
            "--hostname=localhost",
            "--port=" + server.getPort(),
            "liveSettingsV2",
            "--indexName=test_index",
            "--verboseMetrics=true");
    assertEquals(0, exitCode);
    assertTrue(server.getGlobalState().getIndexOrThrow("test_index").getVerboseMetrics());

    exitCode =
        cmd.execute(
            "--hostname=localhost",
            "--port=" + server.getPort(),
            "liveSettingsV2",
            "--indexName=test_index");
    assertEquals(0, exitCode);
    assertTrue(server.getGlobalState().getIndexOrThrow("test_index").getVerboseMetrics());

    exitCode =
        cmd.execute(
            "--hostname=localhost",
            "--port=" + server.getPort(),
            "liveSettingsV2",
            "--indexName=test_index",
            "--verboseMetrics=false");
    assertEquals(0, exitCode);
    assertFalse(server.getGlobalState().getIndexOrThrow("test_index").getVerboseMetrics());
  }

  @Test
  public void testVerboseMetrics_invalid() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex("test_index");
    server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName("test_index").build());

    CommandLine cmd = new CommandLine(new NrtsearchClientCommand());
    int exitCode =
        cmd.execute(
            "--hostname=localhost",
            "--port=" + server.getPort(),
            "liveSettingsV2",
            "--indexName=test_index",
            "--verboseMetrics=invalid");
    assertEquals(1, exitCode);
  }

  @Test
  public void testUseCompoundFile() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex("test_index");
    server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName("test_index").build());

    IndexState indexState = server.getGlobalState().getIndexOrThrow("test_index");
    assertTrue(indexState.getShard(0).writer.getConfig().getUseCompoundFile());

    CommandLine cmd = new CommandLine(new NrtsearchClientCommand());
    int exitCode =
        cmd.execute(
            "--hostname=localhost",
            "--port=" + server.getPort(),
            "liveSettingsV2",
            "--indexName=test_index",
            "--useCompoundFile=false");
    assertEquals(0, exitCode);
    assertFalse(server.getGlobalState().getIndexOrThrow("test_index").getUseCompoundFile());
    assertFalse(indexState.getShard(0).writer.getConfig().getUseCompoundFile());
  }

  @Test
  public void testSetsSettings() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex("test_index");
    server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName("test_index").build());

    assertEquals(
        0.0, server.getGlobalState().getIndexOrThrow("test_index").getDefaultSearchTimeoutSec(), 0);

    CommandLine cmd = new CommandLine(new NrtsearchClientCommand());
    int exitCode =
        cmd.execute(
            "--hostname=localhost",
            "--port=" + server.getPort(),
            "liveSettingsV2",
            "--indexName=test_index",
            "--defaultSearchTimeoutSec=1.0");
    assertEquals(0, exitCode);
    assertEquals(
        1.0, server.getGlobalState().getIndexOrThrow("test_index").getDefaultSearchTimeoutSec(), 0);

    server.restart();

    assertEquals(
        1.0, server.getGlobalState().getIndexOrThrow("test_index").getDefaultSearchTimeoutSec(), 0);
  }

  @Test
  public void testSetsLocalSettings() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex("test_index");
    server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName("test_index").build());

    assertEquals(
        0.0, server.getGlobalState().getIndexOrThrow("test_index").getDefaultSearchTimeoutSec(), 0);

    CommandLine cmd = new CommandLine(new NrtsearchClientCommand());
    int exitCode =
        cmd.execute(
            "--hostname=localhost",
            "--port=" + server.getPort(),
            "liveSettingsV2",
            "--indexName=test_index",
            "--defaultSearchTimeoutSec=1.0",
            "--local");
    assertEquals(0, exitCode);
    assertEquals(
        1.0, server.getGlobalState().getIndexOrThrow("test_index").getDefaultSearchTimeoutSec(), 0);

    server.restart();

    assertEquals(
        0.0, server.getGlobalState().getIndexOrThrow("test_index").getDefaultSearchTimeoutSec(), 0);
  }

  /** One CLI option, the value to pass, and how that value should appear in the live settings. */
  private record OptionCase(
      String option, String value, Consumer<IndexLiveSettings.Builder> expectedChange) {}

  // Values differ from the defaults, and are valid when applied in this order.
  private static final List<OptionCase> OPTION_CASES =
      List.of(
          new OptionCase("--maxRefreshSec", "2.5", b -> b.setMaxRefreshSec(dbl(2.5))),
          new OptionCase("--minRefreshSec", "0.25", b -> b.setMinRefreshSec(dbl(0.25))),
          new OptionCase("--maxSearcherAgeSec", "120.0", b -> b.setMaxSearcherAgeSec(dbl(120.0))),
          new OptionCase(
              "--indexRamBufferSizeMB", "32.0", b -> b.setIndexRamBufferSizeMB(dbl(32.0))),
          new OptionCase(
              "--addDocumentsMaxBufferLen", "250", b -> b.setAddDocumentsMaxBufferLen(int32(250))),
          new OptionCase("--sliceMaxDocs", "100000", b -> b.setSliceMaxDocs(int32(100000))),
          new OptionCase("--sliceMaxSegments", "7", b -> b.setSliceMaxSegments(int32(7))),
          new OptionCase("--virtualShards", "3", b -> b.setVirtualShards(int32(3))),
          new OptionCase("--maxMergedSegmentMB", "1024", b -> b.setMaxMergedSegmentMB(int32(1024))),
          new OptionCase("--segmentsPerTier", "4", b -> b.setSegmentsPerTier(int32(4))),
          new OptionCase("--deletePctAllowed", "30.0", b -> b.setDeletePctAllowed(dbl(30.0))),
          new OptionCase("--noCFSRatio", "0.5", b -> b.setNoCFSRatio(dbl(0.5))),
          new OptionCase("--maxCFSSegmentSizeMB", "64.0", b -> b.setMaxCFSSegmentSizeMB(dbl(64.0))),
          new OptionCase("--useCompoundFile", "false", b -> b.setUseCompoundFile(bool(false))),
          new OptionCase(
              "--defaultSearchTimeoutSec", "1.5", b -> b.setDefaultSearchTimeoutSec(dbl(1.5))),
          new OptionCase(
              "--defaultSearchTimeoutCheckEvery",
              "11",
              b -> b.setDefaultSearchTimeoutCheckEvery(int32(11))),
          new OptionCase(
              "--defaultTerminateAfter", "1000", b -> b.setDefaultTerminateAfter(int32(1000))),
          new OptionCase(
              "--defaultTerminateAfterMaxRecallCount",
              "2000",
              b -> b.setDefaultTerminateAfterMaxRecallCount(int32(2000))),
          new OptionCase(
              "--maxMergePreCopyDurationSec",
              "30",
              b -> b.setMaxMergePreCopyDurationSec(UInt64Value.of(30))),
          new OptionCase("--verboseMetrics", "true", b -> b.setVerboseMetrics(bool(true))),
          new OptionCase(
              "--parallelFetchByField", "true", b -> b.setParallelFetchByField(bool(true))),
          new OptionCase(
              "--parallelFetchChunkSize", "25", b -> b.setParallelFetchChunkSize(int32(25))));

  private static DoubleValue dbl(double value) {
    return DoubleValue.of(value);
  }

  private static Int32Value int32(int value) {
    return Int32Value.of(value);
  }

  private static BoolValue bool(boolean value) {
    return BoolValue.of(value);
  }

  private static TestServer startedServer(TestServer server) {
    server.createSimpleIndex("test_index");
    server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName("test_index").build());
    return server;
  }

  private static IndexStateManager stateManager(TestServer server) throws IOException {
    return server.getGlobalState().getIndexStateManagerOrThrow("test_index");
  }

  private static int runLiveSettings(TestServer server, String... args) {
    String[] fullArgs = new String[args.length + 4];
    fullArgs[0] = "--hostname=localhost";
    fullArgs[1] = "--port=" + server.getPort();
    fullArgs[2] = "liveSettingsV2";
    fullArgs[3] = "--indexName=test_index";
    System.arraycopy(args, 0, fullArgs, 4, args.length);
    return new CommandLine(new NrtsearchClientCommand()).execute(fullArgs);
  }

  @Test
  public void testEachOptionChangesOnlyItsSetting() throws IOException {
    TestServer server = startedServer(getTestServer());
    // every settings option of the command must have a case in the table
    Set<String> commandOptions =
        new CommandLine(new LiveSettingsV2Command())
            .getCommandSpec().options().stream()
                .map(OptionSpec::longestName)
                .filter(name -> !name.equals("--indexName") && !name.equals("--local"))
                .collect(Collectors.toSet());
    assertEquals(
        commandOptions, OPTION_CASES.stream().map(OptionCase::option).collect(Collectors.toSet()));

    for (OptionCase optionCase : OPTION_CASES) {
      IndexLiveSettings before = stateManager(server).getLiveSettings(false);
      IndexLiveSettings.Builder expected = before.toBuilder();
      optionCase.expectedChange().accept(expected);
      assertFalse(
          optionCase.option() + " value must differ from current", expected.build().equals(before));

      int exitCode = runLiveSettings(server, optionCase.option() + "=" + optionCase.value());
      assertEquals(optionCase.option(), 0, exitCode);
      assertEquals(
          optionCase.option(), expected.build(), stateManager(server).getLiveSettings(false));
      assertEquals(
          optionCase.option(), expected.build(), stateManager(server).getLiveSettings(true));
    }

    // non-local changes are persisted
    IndexLiveSettings finalSettings = stateManager(server).getLiveSettings(false);
    server.restart();
    assertEquals(finalSettings, stateManager(server).getLiveSettings(false));
  }

  @Test
  public void testEachOptionLocal() throws IOException {
    TestServer server = startedServer(getTestServer());
    IndexLiveSettings persisted = stateManager(server).getLiveSettings(false);

    for (OptionCase optionCase : OPTION_CASES) {
      IndexLiveSettings before = stateManager(server).getLiveSettings(true);
      IndexLiveSettings.Builder expected = before.toBuilder();
      optionCase.expectedChange().accept(expected);

      int exitCode =
          runLiveSettings(server, optionCase.option() + "=" + optionCase.value(), "--local");
      assertEquals(optionCase.option(), 0, exitCode);
      assertEquals(
          optionCase.option(), expected.build(), stateManager(server).getLiveSettings(true));
      assertEquals(optionCase.option(), persisted, stateManager(server).getLiveSettings(false));
    }

    // local changes are not persisted
    server.restart();
    assertEquals(persisted, stateManager(server).getLiveSettings(true));
  }

  @Test
  public void testMultipleOptions() throws IOException {
    TestServer server = startedServer(getTestServer());
    IndexLiveSettings before = stateManager(server).getLiveSettings(false);

    int exitCode =
        runLiveSettings(
            server, "--maxRefreshSec=3.0", "--sliceMaxSegments=9", "--parallelFetchByField=true");
    assertEquals(0, exitCode);
    IndexLiveSettings expected =
        before.toBuilder()
            .setMaxRefreshSec(dbl(3.0))
            .setSliceMaxSegments(int32(9))
            .setParallelFetchByField(bool(true))
            .build();
    assertEquals(expected, stateManager(server).getLiveSettings(false));
  }

  @Test
  public void testNoOptions() throws IOException {
    TestServer server = startedServer(getTestServer());
    IndexLiveSettings before = stateManager(server).getLiveSettings(false);

    try (LogCapture logs = new LogCapture(com.yelp.nrtsearch.server.grpc.NrtsearchClient.class)) {
      assertEquals(0, runLiveSettings(server));
      // the current settings are returned
      String message = logs.getMessageStartingWith("Server returned : ");
      assertTrue(message, message.contains("\"maxRefreshSec\": 1.0"));
    }
    assertEquals(before, stateManager(server).getLiveSettings(false));
    assertEquals(before, stateManager(server).getLiveSettings(true));
  }

  @Test
  public void testNoOptionsLocal() throws IOException {
    TestServer server = startedServer(getTestServer());
    assertEquals(0, runLiveSettings(server, "--sliceMaxSegments=9", "--local"));
    IndexLiveSettings persisted = stateManager(server).getLiveSettings(false);
    IndexLiveSettings withLocal = stateManager(server).getLiveSettings(true);

    try (LogCapture logs = new LogCapture(com.yelp.nrtsearch.server.grpc.NrtsearchClient.class)) {
      assertEquals(0, runLiveSettings(server, "--local"));
      // the local settings are returned
      String message = logs.getMessageStartingWith("Server returned : ");
      assertTrue(message, message.contains("\"sliceMaxSegments\": 9"));
    }
    assertEquals(persisted, stateManager(server).getLiveSettings(false));
    assertEquals(withLocal, stateManager(server).getLiveSettings(true));
  }

  @Test
  public void testInvalidValueRejected() throws IOException {
    TestServer server = startedServer(getTestServer());
    IndexLiveSettings before = stateManager(server).getLiveSettings(false);
    assertEquals(1, runLiveSettings(server, "--segmentsPerTier=1"));
    assertEquals(1, runLiveSettings(server, "--parallelFetchByField=yes"));
    assertEquals(before, stateManager(server).getLiveSettings(false));
  }

  @Test
  public void testUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    int exitCode =
        new CommandLine(new NrtsearchClientCommand())
            .execute(
                "--hostname=localhost",
                "--port=" + server.getPort(),
                "liveSettingsV2",
                "--indexName=missing_index",
                "--maxRefreshSec=2.0");
    assertEquals(1, exitCode);
  }
}
