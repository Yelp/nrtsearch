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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.inject.Guice;
import com.yelp.nrtsearch.module.TestNrtsearchModule;
import com.yelp.nrtsearch.server.auth.Authenticator;
import com.yelp.nrtsearch.server.auth.Callers;
import com.yelp.nrtsearch.server.concurrent.ExecutorFactory;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.test_utils.AmazonS3Provider;
import com.yelp.nrtsearch.test_utils.PortUtils;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.reflection.v1.ServerReflectionGrpc;
import io.grpc.reflection.v1.ServerReflectionRequest;
import io.grpc.reflection.v1.ServerReflectionResponse;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.After;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Starts NrtsearchServer with security.auth and checks which calls are allowed. */
public class AuthServerTest {
  private static final String BUCKET = "auth-server-test";
  private static final String KEY = "test-api-key";
  private static final String READER_KEY = "reader-api-key";

  @ClassRule public static final AmazonS3Provider S3_PROVIDER = new AmazonS3Provider(BUCKET);
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private NrtsearchServer server;
  private ExecutorFactory executorFactory;
  private final List<ManagedChannel> channels = new ArrayList<>();
  private int port;

  @After
  public void tearDown() throws IOException {
    channels.forEach(ManagedChannel::shutdownNow);
    if (server != null) {
      server.stop();
    }
    if (executorFactory != null) {
      executorFactory.close();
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

  private String callersFile() throws IOException {
    File file = new File(folder.getRoot(), "callers.yaml");
    Files.writeString(
        file.toPath(),
        String.join(
            "\n",
            "callers:",
            "  - name: app",
            "    apiKeySha256: \"" + Callers.sha256Hex(KEY) + "\"",
            "    grants: [{indices: ['*'], permissions: [ADMIN]}]",
            "  - name: reader",
            "    apiKeySha256: \"" + Callers.sha256Hex(READER_KEY) + "\"",
            "    grants: [{indices: [products], permissions: [SEARCH]}]",
            "  - name: client",
            "    certSubject: \"CN=testclient, O=Internet Widgits Pty Ltd, ST=Some-State, C=AU\"",
            "    grants: [{indices: ['*'], permissions: [ADMIN]}]"));
    Files.setPosixFilePermissions(file.toPath(), PosixFilePermissions.fromString("rw-------"));
    return file.getAbsolutePath();
  }

  private void start(String... securityLines) throws IOException {
    String stateDir = folder.newFolder("state").toString();
    String indexDir = folder.newFolder("index").toString();
    // The client port must be in the config before startup, so retry with a fresh port if it is
    // taken before the server binds it. The replication port is not used, so let the OS pick it.
    PortUtils.retryOnBindFailure(
        () -> {
          port = PortUtils.findAvailablePort();
          String config =
              String.join(
                  "\n",
                  "port: " + port,
                  "replicationPort: 0",
                  "bucketName: " + BUCKET,
                  "stateDir: " + stateDir,
                  "indexDir: " + indexDir,
                  String.join("\n", securityLines));
          NrtsearchConfig configuration =
              new NrtsearchConfig(new ByteArrayInputStream(config.getBytes()));
          executorFactory = new ExecutorFactory(configuration.getThreadPoolConfiguration());
          server =
              Guice.createInjector(
                      new TestNrtsearchModule(
                          configuration,
                          S3_PROVIDER.getAmazonS3(),
                          S3_PROVIDER.getS3AsyncClient(),
                          executorFactory))
                  .getInstance(NrtsearchServer.class);
          try {
            server.start();
          } catch (IOException e) {
            server.stop();
            executorFactory.close();
            server = null;
            executorFactory = null;
            throw e;
          }
          return null;
        });
  }

  private void startWithTlsAndAuth(String unauthenticatedMethods) throws IOException {
    start(
        "security:",
        "  allowPlaintextReplication: true",
        "  tls:",
        "    certFile: " + file("server1.pem"),
        "    keyFile: " + file("server1.key"),
        "    caFile: " + file("ca.pem"),
        "    clientAuth: OPTIONAL",
        "  auth:",
        "    enabled: true",
        "    callersFile: " + callersFile(),
        "    unauthenticatedMethods: " + unauthenticatedMethods);
  }

  private ChannelCredentials tls(boolean withClientCert) throws IOException {
    TlsChannelCredentials.Builder builder =
        TlsChannelCredentials.newBuilder().trustManager(new File(file("ca.pem")));
    if (withClientCert) {
      builder.keyManager(new File(file("client.pem")), new File(file("client.key")));
    }
    return builder.build();
  }

  private ManagedChannel channel(ChannelCredentials credentials) {
    ManagedChannel channel =
        Grpc.newChannelBuilderForAddress("localhost", port, credentials)
            .overrideAuthority("foo.test.google.fr")
            .build();
    channels.add(channel);
    return channel;
  }

  private static LuceneServerGrpc.LuceneServerBlockingStub stub(
      ManagedChannel channel, String apiKey) {
    LuceneServerGrpc.LuceneServerBlockingStub stub =
        LuceneServerGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);
    if (apiKey == null) {
      return stub;
    }
    Metadata headers = new Metadata();
    headers.put(Authenticator.AUTHORIZATION, "Bearer " + apiKey);
    return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
  }

  private static void indices(ManagedChannel channel, String apiKey) {
    stub(channel, apiKey).indices(IndicesRequest.getDefaultInstance());
  }

  private static void assertUnauthenticated(Runnable call) {
    StatusRuntimeException e = assertThrows(StatusRuntimeException.class, call::run);
    assertEquals(Status.Code.UNAUTHENTICATED, e.getStatus().getCode());
  }

  /** Runs one reflection call and returns its status code. */
  private static Status.Code reflection(ManagedChannel channel) throws Exception {
    CompletableFuture<Status.Code> result = new CompletableFuture<>();
    StreamObserver<ServerReflectionRequest> requests =
        ServerReflectionGrpc.newStub(channel)
            .serverReflectionInfo(
                new StreamObserver<>() {
                  @Override
                  public void onNext(ServerReflectionResponse response) {
                    result.complete(Status.Code.OK);
                  }

                  @Override
                  public void onError(Throwable t) {
                    result.complete(Status.fromThrowable(t).getCode());
                  }

                  @Override
                  public void onCompleted() {}
                });
    requests.onNext(ServerReflectionRequest.newBuilder().setListServices("").build());
    requests.onCompleted();
    return result.get(10, TimeUnit.SECONDS);
  }

  @Test
  public void testNoAuthConfigAllowsAll() throws IOException {
    start();
    indices(channel(InsecureChannelCredentials.create()), null);
  }

  @Test
  public void testApiKey() throws IOException {
    startWithTlsAndAuth("[status]");
    ManagedChannel channel = channel(tls(false));
    indices(channel, KEY);
    assertUnauthenticated(() -> indices(channel, null));
    assertUnauthenticated(() -> indices(channel, "wrong-key"));
  }

  @Test
  public void testClientCertificate() throws IOException {
    startWithTlsAndAuth("[status]");
    ManagedChannel channel = channel(tls(true));
    indices(channel, null);
    // A wrong API key fails even though the certificate is known.
    assertUnauthenticated(() -> indices(channel, "wrong-key"));
  }

  @Test
  public void testUnauthenticatedMethods() throws IOException {
    startWithTlsAndAuth("[status]");
    ManagedChannel channel = channel(tls(false));
    assertEquals(
        TransferStatusCode.Done,
        stub(channel, null).status(HealthCheckRequest.getDefaultInstance()).getHealth());
    assertUnauthenticated(() -> stub(channel, null).ready(ReadyCheckRequest.getDefaultInstance()));
  }

  @Test
  public void testReflectionNeedsCaller() throws Exception {
    startWithTlsAndAuth("[status]");
    assertEquals(Status.Code.UNAUTHENTICATED, reflection(channel(tls(false))));
    assertEquals(Status.Code.OK, reflection(channel(tls(true))));
  }

  @Test
  public void testAuthWithoutTls() throws IOException {
    start(
        "security:",
        "  allowPlaintextReplication: true",
        "  auth:",
        "    enabled: true",
        "    callersFile: " + callersFile());
    ManagedChannel channel = channel(InsecureChannelCredentials.create());
    indices(channel, KEY);
    assertUnauthenticated(() -> indices(channel, null));
  }

  @Test
  public void testUnknownUnauthenticatedMethodFailsStartup() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> startWithTlsAndAuth("[statuz]"));
    assertTrue(e.getMessage().contains("statuz"));
  }

  private static void assertDenied(Runnable call) {
    StatusRuntimeException e = assertThrows(StatusRuntimeException.class, call::run);
    assertEquals(Status.Code.PERMISSION_DENIED, e.getStatus().getCode());
  }

  /** The call got past authorization; it may still fail, e.g. for a missing index. */
  private static void assertAllowed(Runnable call) {
    try {
      call.run();
    } catch (StatusRuntimeException e) {
      Status.Code code = e.getStatus().getCode();
      assertTrue(
          e.getStatus().toString(),
          code != Status.Code.PERMISSION_DENIED && code != Status.Code.UNAUTHENTICATED);
    }
  }

  @Test
  public void testAuthorization() throws IOException {
    startWithTlsAndAuth("[status]");
    ManagedChannel channel = channel(tls(false));
    stub(channel, KEY)
        .createIndex(CreateIndexRequest.newBuilder().setIndexName("products").build());

    LuceneServerGrpc.LuceneServerBlockingStub reader = stub(channel, READER_KEY);
    assertAllowed(() -> reader.stats(StatsRequest.newBuilder().setIndexName("products").build()));
    assertDenied(() -> reader.stats(StatsRequest.newBuilder().setIndexName("users").build()));
    // SEARCH doesn't include ADMIN, and cluster-level RPCs need a grant on *.
    assertDenied(
        () -> reader.deleteIndex(DeleteIndexRequest.newBuilder().setIndexName("products").build()));
    assertDenied(() -> reader.indices(IndicesRequest.getDefaultInstance()));
    // Open methods and reflection need no grant.
    assertEquals(
        TransferStatusCode.Done,
        reader.status(HealthCheckRequest.getDefaultInstance()).getHealth());
  }

  @Test
  public void testStreamDeniedMidway() throws Exception {
    // A handler that responds to a call we already closed shows up only as a grpc SEVERE log.
    List<LogRecord> severe = new ArrayList<>();
    Logger grpcLogger = Logger.getLogger("io.grpc.internal.SerializingExecutor");
    Handler capture =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
              synchronized (severe) {
                severe.add(record);
              }
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    grpcLogger.addHandler(capture);
    try {
      denyStreamMidway();
    } finally {
      grpcLogger.removeHandler(capture);
    }
    synchronized (severe) {
      assertTrue(
          severe.stream().map(r -> String.valueOf(r.getThrown())).toList().toString(),
          severe.isEmpty());
    }
  }

  private void denyStreamMidway() throws Exception {
    startWithTlsAndAuth("[status]");
    ManagedChannel channel = channel(tls(false));
    stub(channel, KEY)
        .createIndex(CreateIndexRequest.newBuilder().setIndexName("products").build());
    Metadata headers = new Metadata();
    headers.put(Authenticator.AUTHORIZATION, "Bearer " + READER_KEY);
    CompletableFuture<Status> result = new CompletableFuture<>();
    StreamObserver<AddDocumentRequest> requests =
        LuceneServerGrpc.newStub(channel)
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
            .addDocuments(
                new StreamObserver<>() {
                  @Override
                  public void onNext(AddDocumentResponse response) {}

                  @Override
                  public void onError(Throwable t) {
                    result.complete(Status.fromThrowable(t));
                  }

                  @Override
                  public void onCompleted() {
                    result.complete(Status.OK);
                  }
                });
    // reader has SEARCH only, so the first write is denied and the stream ends.
    requests.onNext(AddDocumentRequest.newBuilder().setIndexName("products").build());
    requests.onNext(AddDocumentRequest.newBuilder().setIndexName("products").build());
    requests.onCompleted();
    Status status = result.get(10, TimeUnit.SECONDS);
    assertEquals(Status.Code.PERMISSION_DENIED, status.getCode());
    assertEquals("Caller reader lacks WRITE on index products", status.getDescription());
    // The server keeps working after a denied stream.
    stub(channel, KEY).indices(IndicesRequest.getDefaultInstance());
  }

  @Test
  public void testDenialMetric() throws IOException {
    startWithTlsAndAuth("[status]");
    ManagedChannel channel = channel(tls(false));
    assertDenied(() -> stub(channel, READER_KEY).indices(IndicesRequest.getDefaultInstance()));
    assertUnauthenticated(() -> indices(channel, null));
    String metrics =
        stub(channel, KEY)
            .metrics(com.google.protobuf.Empty.getDefaultInstance())
            .getData()
            .toStringUtf8();
    assertTrue(
        metrics,
        metrics.contains(
            "nrt_auth_denied_requests_total{method=\"indices\",reason=\"permission_denied\"}"));
    assertTrue(
        metrics,
        metrics.contains(
            "nrt_auth_denied_requests_total{method=\"indices\",reason=\"unauthenticated\"}"));
  }

  @Test
  public void testCrossIndexQueryNeedsGrantOnBothIndices() throws IOException {
    startWithTlsAndAuth("[status]");
    ManagedChannel channel = channel(tls(false));
    SearchRequest crossIndex =
        SearchRequest.newBuilder()
            .setIndexName("products")
            .setQuery(
                Query.newBuilder()
                    .setCrossIndexQuery(
                        CrossIndexQuery.newBuilder()
                            .setIndex("users")
                            .setPrimaryField("user_id")
                            .setSecondaryField("id")
                            .setQuery(Query.getDefaultInstance())))
            .build();
    // reader has SEARCH on products only, so reading users through the join is denied.
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class, () -> stub(channel, READER_KEY).search(crossIndex));
    assertEquals(Status.Code.PERMISSION_DENIED, e.getStatus().getCode());
    assertEquals("Caller reader lacks SEARCH on index users", e.getStatus().getDescription());
    // app has ADMIN on *, so it passes authorization (and then fails on the missing indices).
    assertAllowed(() -> stub(channel, KEY).search(crossIndex));
  }
}
