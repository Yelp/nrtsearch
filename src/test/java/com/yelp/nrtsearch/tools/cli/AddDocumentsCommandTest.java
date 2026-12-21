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

import com.yelp.nrtsearch.server.config.IndexStartConfig.IndexDataLocationType;
import com.yelp.nrtsearch.server.grpc.Mode;
import com.yelp.nrtsearch.server.grpc.StartIndexV2Request;
import com.yelp.nrtsearch.server.grpc.TestServer;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class AddDocumentsCommandTest {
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

  private TestServer getServer(String... indices) throws IOException {
    TestServer server =
        TestServer.builder(folder)
            .withAutoStartConfig(true, Mode.PRIMARY, 0, IndexDataLocationType.LOCAL)
            .withLocalStateBackend()
            .build();
    for (String index : indices) {
      server.createSimpleIndex(index);
      server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName(index).build());
    }
    return server;
  }

  private Path writeFile(String name, String contents) throws IOException {
    Path path = folder.getRoot().toPath().resolve(name);
    Files.writeString(path, contents);
    return path;
  }

  /** Simple docs, one json object per line, with the values {@link TestServer} verifies. */
  private Path writeJsonDocs(int numDocs) throws IOException {
    String lines =
        IntStream.rangeClosed(1, numDocs)
            .mapToObj(
                id ->
                    String.format(
                        "{\"id\": \"%d\", \"field1\": %d, \"field2\": \"%d\"}", id, id * 3, id * 5))
            .collect(Collectors.joining("\n", "", "\n"));
    return writeFile("docs.json", lines);
  }

  private static int[] ids(int numDocs) {
    return IntStream.rangeClosed(1, numDocs).toArray();
  }

  @Test
  public void testCsv() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeFile("docs.csv", "id,field1,field2\n1,3,5\n2,6,10\n3,9,15\n");

    assertEquals(0, run(server, "addDocuments", "-i", INDEX, "-t", "csv", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, 1, 2, 3);
  }

  @Test
  public void testCsvFileTypeCaseInsensitive() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeFile("docs.csv", "id,field1,field2\n1,3,5\n");

    assertEquals(0, run(server, "addDocuments", "-i", INDEX, "-t", "CSV", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, 1);
  }

  @Test
  public void testCsvMultipleIndices() throws IOException {
    TestServer server = getServer(INDEX, "other_index");
    Path file = writeFile("docs.csv", "id,field1,field2\n1,3,5\n2,6,10\n");

    assertEquals(
        0,
        run(
            server,
            "addDocuments",
            "--indexName=" + INDEX + ",other_index",
            "--fileType=csv",
            "--fileName=" + file));
    server.refresh(INDEX);
    server.refresh("other_index");
    server.verifySimpleDocIds(INDEX, 1, 2);
    server.verifySimpleDocIds("other_index", 1, 2);
  }

  @Test
  public void testJsonSingleBatch() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeJsonDocs(5);

    assertEquals(0, run(server, "addDocuments", "-i", INDEX, "-t", "json", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, ids(5));
  }

  @Test
  public void testJsonMultipleBatches() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeJsonDocs(5);

    assertEquals(
        0,
        run(server, "addDocuments", "-i", INDEX, "-t", "json", "-l", "2", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, ids(5));
  }

  @Test
  public void testJsonDocCountMultipleOfBatchSize() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeJsonDocs(6);

    assertEquals(
        0,
        run(server, "addDocuments", "-i", INDEX, "-t", "json", "-l", "3", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, ids(6));
  }

  @Test
  public void testJsonBatchSizeOne() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeJsonDocs(3);

    assertEquals(
        0,
        run(server, "addDocuments", "-i", INDEX, "-t", "json", "-l", "1", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocIds(INDEX, ids(3));
  }

  @Test
  public void testJsonMultipleIndices() throws IOException {
    TestServer server = getServer(INDEX, "other_index");
    Path file = writeJsonDocs(4);

    assertEquals(
        0,
        run(
            server,
            "addDocuments",
            "-i",
            INDEX + ",other_index",
            "-t",
            "json",
            "-l",
            "3",
            "-f",
            file.toString()));
    server.refresh(INDEX);
    server.refresh("other_index");
    server.verifySimpleDocIds(INDEX, ids(4));
    server.verifySimpleDocIds("other_index", ids(4));
  }

  // A buffer length below 1 used to loop forever sending empty streams, so these tests have a
  // timeout to keep a regression from hanging the build.
  @Test(timeout = 60_000)
  public void testJsonZeroBufferLenRejected() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeJsonDocs(2);

    assertEquals(
        2,
        run(server, "addDocuments", "-i", INDEX, "-t", "json", "-l", "0", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocs(INDEX, 0);
  }

  @Test(timeout = 60_000)
  public void testJsonNegativeBufferLenRejected() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeJsonDocs(2);

    assertEquals(
        2,
        run(server, "addDocuments", "-i", INDEX, "-t", "json", "-l", "-1", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocs(INDEX, 0);
  }

  @Test(timeout = 60_000)
  public void testNonNumericBufferLenRejected() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeJsonDocs(2);

    assertEquals(
        2,
        run(server, "addDocuments", "-i", INDEX, "-t", "json", "-l", "ten", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocs(INDEX, 0);
  }

  @Test
  public void testInvalidFileType() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = writeJsonDocs(2);

    assertEquals(1, run(server, "addDocuments", "-i", INDEX, "-t", "xml", "-f", file.toString()));
    server.refresh(INDEX);
    server.verifySimpleDocs(INDEX, 0);
  }

  @Test
  public void testMissingFile() throws IOException {
    TestServer server = getServer(INDEX);
    Path file = folder.getRoot().toPath().resolve("missing.json");

    assertEquals(1, run(server, "addDocuments", "-i", INDEX, "-t", "json", "-f", file.toString()));
  }

  @Test
  public void testUnknownIndex() throws IOException {
    TestServer server = getServer();
    Path file = writeFile("docs.csv", "id,field1,field2\n1,3,5\n");

    assertEquals(
        1, run(server, "addDocuments", "-i", "missing", "-t", "csv", "-f", file.toString()));
  }
}
