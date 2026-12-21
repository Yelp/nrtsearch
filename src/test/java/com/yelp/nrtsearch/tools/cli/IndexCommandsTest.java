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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.protobuf.Int32Value;
import com.google.protobuf.Message;
import com.google.protobuf.TextFormat;
import com.yelp.nrtsearch.server.config.IndexStartConfig.IndexDataLocationType;
import com.yelp.nrtsearch.server.grpc.IndexLiveSettings;
import com.yelp.nrtsearch.server.grpc.IndexSettings;
import com.yelp.nrtsearch.server.grpc.LiveSettingsV2Request;
import com.yelp.nrtsearch.server.grpc.Mode;
import com.yelp.nrtsearch.server.grpc.NrtsearchClient;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.StartIndexV2Request;
import com.yelp.nrtsearch.server.grpc.StatsResponse;
import com.yelp.nrtsearch.server.grpc.TestServer;
import com.yelp.nrtsearch.server.index.ImmutableIndexState;
import com.yelp.nrtsearch.server.index.ShardState;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.index.IndexReader;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import picocli.CommandLine;

/** Tests for the CLI commands that operate on a single index. */
public class IndexCommandsTest {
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

  private TestServer getTestServer() throws IOException {
    return TestServer.builder(folder)
        .withAutoStartConfig(true, Mode.PRIMARY, 0, IndexDataLocationType.LOCAL)
        .withLocalStateBackend()
        .build();
  }

  private TestServer getServerWithStartedIndex() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex(INDEX);
    server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName(INDEX).build());
    return server;
  }

  static int run(TestServer server, String... args) {
    List<String> fullArgs = new ArrayList<>();
    fullArgs.add("--hostname=localhost");
    fullArgs.add("--port=" + server.getPort());
    fullArgs.addAll(Arrays.asList(args));
    return new CommandLine(new NrtsearchClientCommand()).execute(fullArgs.toArray(new String[0]));
  }

  private Path writeFile(String name, String contents) throws IOException {
    Path path = folder.getRoot().toPath().resolve(name);
    Files.writeString(path, contents);
    return path;
  }

  /** Parse a proto text format message logged after the given prefix. */
  @SuppressWarnings("unchecked")
  static <T extends Message> T parseLogged(
      LogCapture logs, String prefix, Message.Builder builder) {
    String text = logs.getMessageStartingWith(prefix).substring(prefix.length());
    try {
      TextFormat.merge(text, builder);
    } catch (TextFormat.ParseException e) {
      throw new AssertionError("Unable to parse logged message: " + text, e);
    }
    return (T) builder.build();
  }

  @Test
  public void testCommit() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.addSimpleDocs(INDEX, 1, 2, 3);

    assertEquals(0, run(server, "commit", "--indexName=" + INDEX));

    // committed docs survive a restart
    server.restart();
    server.verifySimpleDocIds(INDEX, 1, 2, 3);
  }

  @Test
  public void testCommitUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    assertEquals(1, run(server, "commit", "--indexName=missing"));
  }

  @Test
  public void testRefresh() throws IOException {
    TestServer server = getServerWithStartedIndex();
    // prevent the background reopen from making docs visible
    server
        .getClient()
        .getBlockingStub()
        .liveSettingsV2(
            LiveSettingsV2Request.newBuilder()
                .setIndexName(INDEX)
                .setLiveSettings(
                    IndexLiveSettings.newBuilder()
                        .setMaxRefreshSec(com.google.protobuf.DoubleValue.of(1000.0))
                        .setMinRefreshSec(com.google.protobuf.DoubleValue.of(1000.0)))
                .build());
    server.refresh(INDEX);
    server.addSimpleDocs(INDEX, 1, 2);
    server.verifySimpleDocs(INDEX, 0);

    assertEquals(0, run(server, "refresh", "--indexName=" + INDEX));
    server.verifySimpleDocIds(INDEX, 1, 2);
  }

  @Test
  public void testRefreshUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    assertEquals(1, run(server, "refresh", "--indexName=missing"));
  }

  @Test
  public void testStats() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.addSimpleDocs(INDEX, 1, 2, 3);
    server.refresh(INDEX);

    try (LogCapture logs = new LogCapture(NrtsearchClient.class)) {
      assertEquals(0, run(server, "stats", "--indexName=" + INDEX));
      StatsResponse stats =
          parseLogged(logs, "Server returned sequence id: ", StatsResponse.newBuilder());
      assertEquals(3, stats.getNumDocs());
      assertEquals("started", stats.getState());
    }
  }

  @Test
  public void testStatsUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    assertEquals(1, run(server, "stats", "--indexName=missing"));
  }

  @Test
  public void testDeleteIndex() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.createSimpleIndex("other_index");

    assertEquals(0, run(server, "deleteIndex", "--indexName=" + INDEX));
    assertFalse(server.indices().contains(INDEX));
    assertTrue(server.indices().contains("other_index"));
  }

  @Test
  public void testDeleteIndexUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    assertEquals(1, run(server, "deleteIndex", "--indexName=missing"));
  }

  @Test
  public void testDeleteAllDocuments() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.addSimpleDocs(INDEX, 1, 2, 3);
    server.refresh(INDEX);
    server.verifySimpleDocs(INDEX, 3);

    assertEquals(0, run(server, "deleteAllDocs", "--indexName=" + INDEX));
    server.refresh(INDEX);
    server.verifySimpleDocs(INDEX, 0);
  }

  @Test
  public void testDeleteAllDocumentsUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    assertEquals(1, run(server, "deleteAllDocs", "--indexName=missing"));
  }

  @Test
  public void testStartIndex() throws IOException {
    TestServer server = TestServer.builder(folder).build();
    server.createSimpleIndex(INDEX);
    assertFalse(server.isStarted(INDEX));
    Path file = writeFile("start.json", "{\"indexName\": \"test_index\", \"mode\": \"PRIMARY\"}");

    assertEquals(0, run(server, "startIndex", "--fileName=" + file));
    assertTrue(server.isStarted(INDEX));
    assertTrue(server.getGlobalState().getIndexOrThrow(INDEX).getShard(0).isPrimary());
  }

  @Test
  public void testStartIndexInvalidFile() throws IOException {
    TestServer server = TestServer.builder(folder).build();
    server.createSimpleIndex(INDEX);
    Path file = writeFile("start.json", "{\"notAField\": 1}");

    assertEquals(1, run(server, "startIndex", "--fileName=" + file));
    assertFalse(server.isStarted(INDEX));
  }

  @Test
  public void testStopIndex() throws IOException {
    TestServer server = getServerWithStartedIndex();
    assertTrue(server.isStarted(INDEX));

    assertEquals(0, run(server, "stopIndex", "--indexName=" + INDEX));
    assertFalse(server.isStarted(INDEX));
    assertTrue(server.indices().contains(INDEX));
  }

  @Test
  public void testStopIndexNotStarted() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex(INDEX);
    assertEquals(1, run(server, "stopIndex", "--indexName=" + INDEX));
  }

  @Test
  public void testSearch() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.addSimpleDocs(INDEX, 1, 2, 3);
    server.refresh(INDEX);
    Path file =
        writeFile(
            "search.json",
            """
            {
              "indexName": "test_index",
              "topHits": 10,
              "retrieveFields": ["id"],
              "query": {"termQuery": {"field": "field2", "textValue": "10"}}
            }
            """);

    try (LogCapture logs = new LogCapture(NrtsearchClient.class)) {
      assertEquals(0, run(server, "search", "--fileName=" + file));
      SearchResponse response =
          parseLogged(logs, "Server returned : ", SearchResponse.newBuilder());
      assertEquals(1, response.getTotalHits().getValue());
      assertEquals("2", response.getHits(0).getFieldsOrThrow("id").getFieldValue(0).getTextValue());
    }
  }

  @Test
  public void testSearchUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    Path file = writeFile("search.json", "{\"indexName\": \"missing\", \"topHits\": 10}");
    assertEquals(1, run(server, "search", "--fileName=" + file));
  }

  @Test
  public void testRegisterFields() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex(INDEX);
    Path file =
        writeFile(
            "fields.json",
            """
            {
              "indexName": "test_index",
              "field": [
                {"name": "new_field", "type": "LONG", "storeDocValues": true}
              ]
            }
            """);

    assertEquals(0, run(server, "registerFields", "--fileName=" + file));
    server.verifyFieldName(INDEX, "new_field");
    assertTrue(
        server.getGlobalState().getIndexOrThrow(INDEX).getAllFields().containsKey("new_field"));
  }

  @Test
  public void testRegisterFieldsInvalidFile() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex(INDEX);
    Path file = writeFile("fields.json", "{\"indexName\": \"test_index\", \"bad\": []}");
    assertEquals(1, run(server, "registerFields", "--fileName=" + file));
  }

  @Test
  public void testSettingsV2FromFile() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex(INDEX);
    // the index name comes from the command option, not the file
    Path file =
        writeFile(
            "settings.json",
            """
            {
              "concurrentMergeSchedulerMaxThreadCount": 3,
              "concurrentMergeSchedulerMaxMergeCount": 7
            }
            """);

    assertEquals(0, run(server, "settingsV2", "--indexName=" + INDEX, "--fileName=" + file));
    IndexSettings expected =
        ImmutableIndexState.DEFAULT_INDEX_SETTINGS.toBuilder()
            .setConcurrentMergeSchedulerMaxThreadCount(Int32Value.of(3))
            .setConcurrentMergeSchedulerMaxMergeCount(Int32Value.of(7))
            .build();
    assertEquals(
        expected, server.getGlobalState().getIndexStateManagerOrThrow(INDEX).getSettings());
  }

  @Test
  public void testSettingsV2NoFile() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex(INDEX);
    IndexSettings before = server.getGlobalState().getIndexStateManagerOrThrow(INDEX).getSettings();

    try (LogCapture logs = new LogCapture(NrtsearchClient.class)) {
      assertEquals(0, run(server, "settingsV2", "--indexName=" + INDEX));
      String message = logs.getMessageStartingWith("Server returned : ");
      assertTrue(message, message.contains("\"directory\": \"FSDirectory\""));
    }
    assertEquals(before, server.getGlobalState().getIndexStateManagerOrThrow(INDEX).getSettings());
  }

  @Test
  public void testSettingsV2StartedIndex() throws IOException {
    TestServer server = getServerWithStartedIndex();
    IndexSettings before = server.getGlobalState().getIndexStateManagerOrThrow(INDEX).getSettings();
    Path file = writeFile("settings.json", "{\"concurrentMergeSchedulerMaxThreadCount\": 3}");

    // settings cannot be changed once the index is started
    assertEquals(1, run(server, "settingsV2", "--indexName=" + INDEX, "--fileName=" + file));
    assertEquals(before, server.getGlobalState().getIndexStateManagerOrThrow(INDEX).getSettings());
  }

  @Test
  public void testDeleteDocuments() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.addSimpleDocs(INDEX, 1, 2, 3);
    Path file =
        writeFile(
            "delete.json",
            """
            {
              "indexName": "test_index",
              "fields": {"id": {"value": ["1", "3"]}}
            }
            """);

    assertEquals(0, run(server, "delete", "--indexName=" + INDEX, "--fileName=" + file));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, 2);
  }

  @Test
  public void testDeleteDocumentsUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    Path file =
        writeFile(
            "delete.json",
            "{\"indexName\": \"missing\", \"fields\": {\"id\": {\"value\": [\"1\"]}}}");
    assertEquals(1, run(server, "delete", "--indexName=missing", "--fileName=" + file));
  }

  @Test
  public void testDeleteByQuery() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.addSimpleDocs(INDEX, 1, 2, 3);

    assertEquals(
        0,
        run(
            server,
            "deleteByQuery",
            "--indexName=" + INDEX,
            "--query={\"termQuery\": {\"field\": \"field2\", \"textValue\": \"10\"}}"));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, 1, 3);
  }

  @Test
  public void testDeleteByQueryFromFile() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.addSimpleDocs(INDEX, 1, 2, 3);
    Path file =
        writeFile("query.json", "{\"termQuery\": {\"field\": \"field2\", \"textValue\": \"5\"}}");

    assertEquals(0, run(server, "deleteByQuery", "--indexName=" + INDEX, "--query=@" + file));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, 2, 3);
  }

  @Test
  public void testDeleteByQueryInvalidQuery() throws IOException {
    TestServer server = getServerWithStartedIndex();
    server.addSimpleDocs(INDEX, 1, 2, 3);

    assertEquals(
        1, run(server, "deleteByQuery", "--indexName=" + INDEX, "--query={\"notAQuery\": {}}"));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, 1, 2, 3);
  }

  private static IndexReaderStats readerStats(TestServer server) throws IOException {
    ShardState shardState = server.getGlobalState().getIndexOrThrow(INDEX).getShard(0);
    SearcherTaxonomyManager.SearcherAndTaxonomy searcher = shardState.acquire();
    try {
      IndexReader reader = searcher.searcher().getIndexReader();
      return new IndexReaderStats(reader.leaves().size(), reader.numDeletedDocs());
    } finally {
      shardState.release(searcher);
    }
  }

  private record IndexReaderStats(int segments, int deletedDocs) {}

  /** Index docs 1..9 in three segments. */
  private static void addThreeSegments(TestServer server) {
    server.addSimpleDocs(INDEX, 1, 2, 3);
    server.refresh(INDEX);
    server.addSimpleDocs(INDEX, 4, 5, 6);
    server.refresh(INDEX);
    server.addSimpleDocs(INDEX, 7, 8, 9);
    server.refresh(INDEX);
  }

  @Test
  public void testForceMerge() throws IOException {
    TestServer server = getServerWithStartedIndex();
    addThreeSegments(server);
    assertEquals(3, readerStats(server).segments());

    try (LogCapture logs = new LogCapture(ForceMergeCommand.class)) {
      assertEquals(
          0, run(server, "forceMerge", "--indexName=" + INDEX, "--maxNumSegments=1", "--doWait"));
      assertEquals(
          "Force merge response: FORCE_MERGE_COMPLETED",
          logs.getMessageStartingWith("Force merge response: "));
    }
    server.refresh(INDEX);
    assertEquals(1, readerStats(server).segments());
    server.verifySimpleDocIds(INDEX, 1, 2, 3, 4, 5, 6, 7, 8, 9);
  }

  @Test
  public void testForceMergeUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    assertEquals(
        1, run(server, "forceMerge", "--indexName=missing", "--maxNumSegments=1", "--doWait"));
  }

  /** Index docs 1..9 in three segments, then delete doc 2. */
  private static void addThreeSegmentsWithDelete(TestServer server) throws IOException {
    addThreeSegments(server);
    server
        .getClient()
        .getBlockingStub()
        .deleteByQuery(
            com.yelp.nrtsearch.server.grpc.DeleteByQueryRequest.newBuilder()
                .setIndexName(INDEX)
                .addQuery(
                    com.yelp.nrtsearch.server.grpc.Query.newBuilder()
                        .setTermQuery(
                            com.yelp.nrtsearch.server.grpc.TermQuery.newBuilder()
                                .setField("field2")
                                .setTextValue("10")))
                .build());
    server.refresh(INDEX);
    assertEquals(1, readerStats(server).deletedDocs());
  }

  @Test
  public void testForceMergeDeletes() throws IOException {
    TestServer server = getServerWithStartedIndex();
    addThreeSegmentsWithDelete(server);

    try (LogCapture logs = new LogCapture(ForceMergeDeletesCommand.class)) {
      assertEquals(0, run(server, "forceMergeDeletes", "--indexName=" + INDEX, "--doWait"));
      assertEquals(
          "Force merge deletes response: FORCE_MERGE_DELETES_COMPLETED",
          logs.getMessageStartingWith("Force merge deletes response: "));
    }
    server.refresh(INDEX);
    assertEquals(0, readerStats(server).deletedDocs());
    server.verifySimpleDocIds(INDEX, 1, 3, 4, 5, 6, 7, 8, 9);
  }

  private String forceMergeStatus(String... doWaitArgs) throws IOException {
    TestServer server = getServerWithStartedIndex();
    addThreeSegments(server);
    List<String> args =
        new ArrayList<>(List.of("forceMerge", "--indexName=" + INDEX, "--maxNumSegments=1"));
    args.addAll(List.of(doWaitArgs));
    try (LogCapture logs = new LogCapture(ForceMergeCommand.class)) {
      assertEquals(0, run(server, args.toArray(new String[0])));
      return logs.getMessageStartingWith("Force merge response: ")
          .substring("Force merge response: ".length());
    }
  }

  @Test
  public void testForceMergeDoWaitFlag() throws IOException {
    assertEquals("FORCE_MERGE_COMPLETED", forceMergeStatus("-d"));
  }

  @Test
  public void testForceMergeDoWaitFlagBeforeOtherOptions() throws IOException {
    TestServer server = getServerWithStartedIndex();
    addThreeSegments(server);
    try (LogCapture logs = new LogCapture(ForceMergeCommand.class)) {
      assertEquals(
          0, run(server, "forceMerge", "-d", "--indexName=" + INDEX, "--maxNumSegments=1"));
      assertEquals(
          "Force merge response: FORCE_MERGE_COMPLETED",
          logs.getMessageStartingWith("Force merge response: "));
    }
  }

  @Test
  public void testForceMergeDoWaitTrue() throws IOException {
    assertEquals("FORCE_MERGE_COMPLETED", forceMergeStatus("-d", "true"));
  }

  @Test
  public void testForceMergeDoWaitFalse() throws IOException {
    assertEquals("FORCE_MERGE_SUBMITTED", forceMergeStatus("-d", "false"));
  }

  @Test
  public void testForceMergeDoWaitFalseLongOption() throws IOException {
    assertEquals("FORCE_MERGE_SUBMITTED", forceMergeStatus("--doWait=false"));
  }

  @Test
  public void testForceMergeDoWaitRequired() throws IOException {
    TestServer server = getTestServer();
    assertEquals(2, run(server, "forceMerge", "--indexName=" + INDEX, "--maxNumSegments=1"));
  }

  private String forceMergeDeletesStatus(String... doWaitArgs) throws IOException {
    TestServer server = getServerWithStartedIndex();
    addThreeSegmentsWithDelete(server);
    List<String> args = new ArrayList<>(List.of("forceMergeDeletes", "--indexName=" + INDEX));
    args.addAll(List.of(doWaitArgs));
    try (LogCapture logs = new LogCapture(ForceMergeDeletesCommand.class)) {
      assertEquals(0, run(server, args.toArray(new String[0])));
      return logs.getMessageStartingWith("Force merge deletes response: ")
          .substring("Force merge deletes response: ".length());
    }
  }

  @Test
  public void testForceMergeDeletesDoWaitTrue() throws IOException {
    assertEquals("FORCE_MERGE_DELETES_COMPLETED", forceMergeDeletesStatus("-d", "true"));
  }

  @Test
  public void testForceMergeDeletesDoWaitFalse() throws IOException {
    assertEquals("FORCE_MERGE_DELETES_SUBMITTED", forceMergeDeletesStatus("-d", "false"));
  }

  @Test
  public void testForceMergeDeletesDoWaitFalseLongOption() throws IOException {
    assertEquals("FORCE_MERGE_DELETES_SUBMITTED", forceMergeDeletesStatus("--doWait=false"));
  }

  @Test
  public void testForceMergeDeletesDoWaitRequired() throws IOException {
    TestServer server = getTestServer();
    assertEquals(2, run(server, "forceMergeDeletes", "--indexName=" + INDEX));
  }
}
