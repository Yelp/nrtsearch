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

import static com.yelp.nrtsearch.tools.cli.IndexCommandsTest.run;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.google.protobuf.util.JsonFormat;
import com.yelp.nrtsearch.server.config.IndexStartConfig.IndexDataLocationType;
import com.yelp.nrtsearch.server.grpc.Mode;
import com.yelp.nrtsearch.server.grpc.NrtsearchClient;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.ReplicationServerClient;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.TermQuery;
import com.yelp.nrtsearch.server.grpc.TestServer;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import picocli.CommandLine;

/** Tests for the CLI commands that need a primary and replica. */
public class ReplicationCommandsTest {
  private static final String INDEX = "test_index";

  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  @After
  public void cleanup() {
    TestServer.cleanupServers();
  }

  @AfterClass
  public static void cleanupClass() {
    TestServer.cleanupAll();
  }

  private TestServer startPrimary() throws IOException {
    TestServer server =
        TestServer.builder(folder)
            .withAutoStartConfig(true, Mode.PRIMARY, 0, IndexDataLocationType.LOCAL)
            .build();
    server.createSimpleIndex(INDEX);
    server.startPrimaryIndex(INDEX, -1, null);
    server.addSimpleDocs(INDEX, 1, 2, 3);
    server.refresh(INDEX);
    server.commit(INDEX);
    return server;
  }

  private TestServer startReplica(TestServer primary) throws IOException {
    return TestServer.builder(folder)
        .withAutoStartConfig(
            true, Mode.REPLICA, primary.getReplicationPort(), IndexDataLocationType.LOCAL)
        .withWarming(10, 1, false)
        .build();
  }

  private static long primaryVersion(TestServer primary) throws IOException {
    return primary
        .getGlobalState()
        .getIndexOrThrow(INDEX)
        .getShard(0)
        .nrtPrimaryNode
        .getCurrentSearchingVersion();
  }

  private static SearchRequest termSearchRequest() {
    return SearchRequest.newBuilder()
        .setIndexName(INDEX)
        .setTopHits(10)
        .setQuery(
            Query.newBuilder()
                .setTermQuery(TermQuery.newBuilder().setField("id").setTextValue("2").build())
                .build())
        .addRetrieveFields("id")
        .build();
  }

  @Test
  public void testWriteNrtPointAndCurrentSearcherVersion() throws IOException {
    TestServer primary = startPrimary();
    TestServer replica = startReplica(primary);
    long versionBefore = primaryVersion(primary);
    primary.addSimpleDocs(INDEX, 4, 5);

    try (LogCapture logs = new LogCapture(NrtsearchClientCommand.class)) {
      assertEquals(
          0,
          run(
              primary,
              "writeNRT",
              "--indexName=" + INDEX,
              "--port=" + primary.getReplicationPort()));
      assertEquals("didRefresh: true", logs.getMessageStartingWith("didRefresh: "));
      long version =
          Long.parseLong(
              logs.getMessageStartingWith("searcherVersion: ")
                  .substring("searcherVersion: ".length()));
      assertTrue(version > versionBefore);
      assertEquals(primaryVersion(primary), version);
    }

    replica.waitForReplication(INDEX, primary);
    replica.verifySimpleDocIds(INDEX, 1, 2, 3, 4, 5);
    try (LogCapture logs = new LogCapture(NrtsearchClientCommand.class)) {
      assertEquals(
          0,
          run(
              replica,
              "currSearcherVer",
              "--indexName=" + INDEX,
              "--port=" + replica.getReplicationPort()));
      assertEquals(
          "searcherVersion: " + primaryVersion(primary),
          logs.getMessageStartingWith("searcherVersion: "));
    }
  }

  @Test
  public void testBackupWarmingQueries() throws IOException {
    TestServer primary = startPrimary();
    TestServer replica = startReplica(primary);
    SearchRequest request = termSearchRequest();
    replica.getClient().getBlockingStub().search(request);

    assertEquals(
        0,
        run(
            replica,
            "backupWarmingQueries",
            "--index=" + INDEX,
            "--serviceName=" + TestServer.SERVICE_NAME,
            "--numQueriesThreshold=0",
            "--uptimeMinutesThreshold=0"));

    InputStream queriesStream =
        replica
            .getRemoteBackend()
            .downloadWarmingQueries(
                TestServer.SERVICE_NAME, primary.getGlobalState().getDataResourceForIndex(INDEX));
    List<String> lines;
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(queriesStream, StandardCharsets.UTF_8))) {
      lines = reader.lines().toList();
    }
    assertEquals(
        List.of(JsonFormat.printer().omittingInsignificantWhitespace().print(request)), lines);
  }

  @Test
  public void testBackupWarmingQueriesBelowThreshold() throws IOException {
    TestServer primary = startPrimary();
    TestServer replica = startReplica(primary);
    replica.getClient().getBlockingStub().search(termSearchRequest());

    assertEquals(
        1,
        run(
            replica,
            "backupWarmingQueries",
            "--index=" + INDEX,
            "--serviceName=" + TestServer.SERVICE_NAME,
            "--numQueriesThreshold=100",
            "--uptimeMinutesThreshold=0"));
  }

  /** Records the clients a command creates, as Mockito spies, so tests can check they close. */
  static class RecordingClientCommand extends NrtsearchClientCommand {
    final List<NrtsearchClient> clients = new ArrayList<>();
    final List<ReplicationServerClient> replicationClients = new ArrayList<>();

    @Override
    public NrtsearchClient getClient() {
      NrtsearchClient client = spy(super.getClient());
      clients.add(client);
      return client;
    }

    @Override
    public ReplicationServerClient getReplicationClient(String host, int port, boolean useTls) {
      ReplicationServerClient client = spy(super.getReplicationClient(host, port, useTls));
      replicationClients.add(client);
      return client;
    }
  }

  private static RecordingClientCommand runRecording(TestServer server, String... args) {
    RecordingClientCommand command = new RecordingClientCommand();
    List<String> fullArgs = new ArrayList<>(List.of("--port=" + server.getPort()));
    fullArgs.addAll(List.of(args));
    assertEquals(0, new CommandLine(command).execute(fullArgs.toArray(new String[0])));
    return command;
  }

  @Test
  public void testWriteNrtPointClosesClient() throws IOException {
    TestServer primary = startPrimary();
    RecordingClientCommand command =
        runRecording(
            primary, "writeNRT", "--indexName=" + INDEX, "--port=" + primary.getReplicationPort());

    assertEquals(1, command.replicationClients.size());
    verify(command.replicationClients.getFirst()).close();
    // The command only needs the replication client
    assertEquals(List.of(), command.clients);
  }

  @Test
  public void testCurrentSearcherVersionClosesClient() throws IOException {
    TestServer primary = startPrimary();
    TestServer replica = startReplica(primary);
    RecordingClientCommand command =
        runRecording(
            replica,
            "currSearcherVer",
            "--indexName=" + INDEX,
            "--port=" + replica.getReplicationPort());

    assertEquals(1, command.replicationClients.size());
    verify(command.replicationClients.getFirst()).close();
    // The command only needs the replication client
    assertEquals(List.of(), command.clients);
  }
}
