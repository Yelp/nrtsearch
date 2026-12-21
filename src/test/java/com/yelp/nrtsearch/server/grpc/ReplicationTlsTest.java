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
package com.yelp.nrtsearch.server.grpc;

import static org.junit.Assert.assertEquals;

import com.google.inject.Guice;
import com.yelp.nrtsearch.module.TestNrtsearchModule;
import com.yelp.nrtsearch.server.concurrent.ExecutorFactory;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.test_utils.AmazonS3Provider;
import com.yelp.nrtsearch.test_utils.PortUtils;
import io.grpc.testing.TlsTesting;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.After;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Starts a real primary and replica with mTLS on the replication port. The replica auto-starts its
 * index and connects to the primary, and the primary connects back to push new NRT points, so a
 * search on the replica only sees new documents if both directions work.
 */
public class ReplicationTlsTest {
  private static final String BUCKET = "replication-tls-test";
  private static final String INDEX = "test_index";

  @ClassRule public static final AmazonS3Provider S3_PROVIDER = new AmazonS3Provider(BUCKET);
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private final List<NrtsearchServer> servers = new ArrayList<>();
  private final List<ExecutorFactory> executors = new ArrayList<>();
  private final List<NrtsearchClient> clients = new ArrayList<>();

  @After
  public void tearDown() throws IOException {
    clients.forEach(NrtsearchClient::close);
    servers.forEach(NrtsearchServer::stop);
    for (ExecutorFactory executor : executors) {
      executor.close();
    }
  }

  private String file(String testCert) throws IOException {
    File file = new File(folder.getRoot(), testCert);
    try (InputStream in = TlsTesting.loadCert(testCert)) {
      Files.copy(in, file.toPath(), StandardCopyOption.REPLACE_EXISTING);
    }
    Files.setPosixFilePermissions(file.toPath(), PosixFilePermissions.fromString("rw-------"));
    return file.getAbsolutePath();
  }

  /** A started server's plaintext client, and its replication port if it was chosen up front. */
  private record Started(NrtsearchClient client, int replicationPort) {}

  /**
   * Starts a server and returns a plaintext client for its client port. Ports in the config must be
   * chosen before startup, so startup is retried with fresh ports if one is taken before the server
   * binds it.
   *
   * @param pickReplicationPort choose the replication port up front, for a primary whose port goes
   *     in the replica's config; otherwise the OS picks it, and the replica reports the bound port
   *     to the primary
   */
  private Started start(String name, boolean pickReplicationPort, String... extra)
      throws IOException {
    return PortUtils.retryOnBindFailure(
        () -> {
          int port = PortUtils.findAvailablePort();
          int replicationPort = pickReplicationPort ? PortUtils.findAvailablePort() : 0;
          List<String> lines =
              new ArrayList<>(
                  List.of(
                      "nodeName: " + name,
                      "serviceName: replication-tls",
                      "bucketName: " + BUCKET,
                      // New folders on each attempt: a failed attempt may leave an index open.
                      "stateDir: " + folder.newFolder(),
                      "indexDir: " + folder.newFolder(),
                      "port: " + port,
                      "replicationPort: " + replicationPort,
                      "syncInitialNrtPoint: true",
                      "security:",
                      "  replicationTls:",
                      "    certFile: " + file("server1.pem"),
                      "    keyFile: " + file("server1.key"),
                      "    caFile: " + file("ca.pem")));
          lines.addAll(List.of(extra));
          NrtsearchConfig config =
              new NrtsearchConfig(new ByteArrayInputStream(String.join("\n", lines).getBytes()));
          ExecutorFactory executorFactory =
              new ExecutorFactory(config.getThreadPoolConfiguration());
          executors.add(executorFactory);
          NrtsearchServer server =
              Guice.createInjector(
                      new TestNrtsearchModule(
                          config,
                          S3_PROVIDER.getAmazonS3(),
                          S3_PROVIDER.getS3AsyncClient(),
                          executorFactory))
                  .getInstance(NrtsearchServer.class);
          try {
            server.start();
          } catch (IOException e) {
            server.stop();
            throw e;
          }
          servers.add(server);
          NrtsearchClient client = new NrtsearchClient("localhost", port);
          clients.add(client);
          return new Started(client, replicationPort);
        });
  }

  private static void addDocs(NrtsearchClient client, int from, int to) throws Exception {
    client.addDocuments(
        IntStream.range(from, to)
            .mapToObj(
                id ->
                    AddDocumentRequest.newBuilder()
                        .setIndexName(INDEX)
                        .putFields(
                            "id",
                            AddDocumentRequest.MultiValuedField.newBuilder()
                                .addValue(String.valueOf(id))
                                .build())
                        .build()));
  }

  private static int hits(NrtsearchClient client) {
    return client
        .getBlockingStub()
        .search(SearchRequest.newBuilder().setIndexName(INDEX).setTopHits(100).build())
        .getHitsCount();
  }

  private static void awaitHits(NrtsearchClient client, int expected) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 30_000;
    while (hits(client) != expected && System.currentTimeMillis() < deadline) {
      Thread.sleep(200);
    }
    assertEquals(expected, hits(client));
  }

  @Test
  public void testReplicationOverMtls() throws Exception {
    Started primaryServer =
        start(
            "primary",
            true,
            "stateConfig:",
            "  backendType: REMOTE",
            "  remote:",
            "    readOnly: false",
            "indexStartConfig:",
            "  autoStart: true",
            "  dataLocationType: REMOTE",
            "  mode: PRIMARY");
    NrtsearchClient primary = primaryServer.client();
    primary
        .getBlockingStub()
        .createIndex(CreateIndexRequest.newBuilder().setIndexName(INDEX).build());
    primary
        .getBlockingStub()
        .registerFields(
            FieldDefRequest.newBuilder()
                .setIndexName(INDEX)
                .addField(
                    Field.newBuilder()
                        .setName("id")
                        .setType(FieldType._ID)
                        .setStoreDocValues(true)
                        .setSearch(true))
                .build());
    primary.startIndexV2(INDEX);
    addDocs(primary, 0, 3);
    primary.commit(INDEX);

    // The replica's index auto-starts at startup, before any RPC, from the remote state.
    NrtsearchClient replica =
        start(
                "replica",
                false,
                "stateConfig:",
                "  backendType: REMOTE",
                "  remote:",
                "    readOnly: true",
                "indexStartConfig:",
                "  autoStart: true",
                "  dataLocationType: REMOTE",
                "  mode: REPLICA",
                "  primaryDiscovery:",
                "    host: localhost",
                "    port: " + primaryServer.replicationPort())
            .client();
    awaitHits(replica, 3);

    // New documents reach the replica only through the primary's mTLS call back to it.
    addDocs(primary, 3, 5);
    primary.refresh(INDEX);
    awaitHits(replica, 5);
  }
}
