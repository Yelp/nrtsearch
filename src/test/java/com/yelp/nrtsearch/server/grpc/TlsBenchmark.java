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

import com.google.inject.Guice;
import com.google.protobuf.DoubleValue;
import com.yelp.nrtsearch.module.TestNrtsearchModule;
import com.yelp.nrtsearch.server.auth.Callers;
import com.yelp.nrtsearch.server.concurrent.ExecutorFactory;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.monitoring.NrtMetrics;
import com.yelp.nrtsearch.test_utils.AmazonS3Provider;
import com.yelp.nrtsearch.test_utils.PortUtils;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.TlsTesting;
import io.prometheus.metrics.model.snapshots.SummarySnapshot;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Compares search latency and replication time for plaintext, TLS (client TLS plus replication
 * mTLS) and TLS with API-key auth. Each mode runs a primary and a replica in this JVM over
 * loopback, so the overhead is an upper bound: real networks add latency that TLS doesn't. Rounds
 * alternate between modes to spread out noise, and the report shows medians. It reports only.
 *
 * <p>Run: ./gradlew :test -PincludePerfTests=* --tests '*.TlsBenchmark'. The report is also written
 * to build/reports/tls-benchmark.md.
 */
public class TlsBenchmark {
  private static final String BUCKET = "tls-benchmark";
  private static final String INDEX = "bench";
  private static final String KEY =
      "6f1c0b9a4e2d8c7b5a3f1e0d9c8b7a6f5e4d3c2b1a0f9e8d7c6b5a4f3e2d1c0b";
  private static final int ROUNDS = Integer.getInteger("tlsBenchmark.rounds", 7);
  private static final int DOCS_PER_ROUND = Integer.getInteger("tlsBenchmark.docs", 50_000);
  private static final int THREADS = 4;
  private static final int SEARCHES_PER_THREAD = 2_000;
  private static final int WORDS = 1_000;

  enum Mode {
    PLAINTEXT,
    TLS,
    TLS_AUTH
  }

  /** Stubs for a primary's and a replica's client ports. */
  private record Pair(
      LuceneServerGrpc.LuceneServerBlockingStub primary,
      LuceneServerGrpc.LuceneServerStub primaryAsync,
      LuceneServerGrpc.LuceneServerBlockingStub replica) {}

  @ClassRule public static final AmazonS3Provider S3_PROVIDER = new AmazonS3Provider(BUCKET);
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private final List<NrtsearchServer> servers = new ArrayList<>();
  private final List<ExecutorFactory> executors = new ArrayList<>();
  private final List<ManagedChannel> channels = new ArrayList<>();

  @After
  public void tearDown() throws IOException {
    channels.forEach(ManagedChannel::shutdownNow);
    servers.forEach(NrtsearchServer::stop);
    for (ExecutorFactory executor : executors) {
      executor.close();
    }
  }

  @Test
  public void benchmark() throws Exception {
    Map<Mode, Pair> pairs = new EnumMap<>(Mode.class);
    Map<Mode, double[][]> results = new EnumMap<>(Mode.class); // [metric][round]
    for (Mode mode : Mode.values()) {
      pairs.put(mode, startPair(mode));
      results.put(mode, new double[5][ROUNDS]);
    }
    // Round 0 warms up the JIT and the indexes and isn't recorded. Each round starts with a
    // different mode, so none always runs first.
    Mode[] modes = Mode.values();
    for (int round = 0; round <= ROUNDS; round++) {
      for (int i = 0; i < modes.length; i++) {
        Mode mode = modes[(round + i) % modes.length];
        Pair pair = pairs.get(mode);
        double[] replication =
            replicate(pair, round * DOCS_PER_ROUND, (round + 1) * DOCS_PER_ROUND);
        double[] search = search(pair.replica());
        if (round > 0) {
          double[][] r = results.get(mode);
          r[0][round - 1] = search[0];
          r[1][round - 1] = search[1];
          r[2][round - 1] = search[2];
          r[3][round - 1] = replication[0];
          r[4][round - 1] = replication[1];
        }
      }
    }
    String report = report(results);
    System.out.println(report);
    Path out = Path.of("build/reports/tls-benchmark.md");
    Files.createDirectories(out.getParent());
    Files.writeString(out, report);
  }

  private Pair startPair(Mode mode) throws Exception {
    String service = "bench-" + mode.name().toLowerCase();
    Started primaryServer = start(mode, service + "-primary", service, 0, "PRIMARY");
    ManagedChannel primaryChannel = primaryServer.channel();
    LuceneServerGrpc.LuceneServerBlockingStub primary = stub(mode, primaryChannel);
    primary.createIndex(CreateIndexRequest.newBuilder().setIndexName(INDEX).build());
    primary.registerFields(
        FieldDefRequest.newBuilder()
            .setIndexName(INDEX)
            .addField(
                Field.newBuilder()
                    .setName("id")
                    .setType(FieldType._ID)
                    .setStoreDocValues(true)
                    .setSearch(true))
            .addField(Field.newBuilder().setName("body").setType(FieldType.TEXT).setSearch(true))
            .build());
    // Only the benchmark's refresh publishes, so each round copies all of its documents at once.
    primary.liveSettingsV2(
        LiveSettingsV2Request.newBuilder()
            .setIndexName(INDEX)
            .setLiveSettings(
                IndexLiveSettings.newBuilder()
                    .setMaxRefreshSec(DoubleValue.of(3600))
                    .setIndexRamBufferSizeMB(DoubleValue.of(512)))
            .build());
    primary.startIndexV2(StartIndexV2Request.newBuilder().setIndexName(INDEX).build());
    primary.commit(CommitRequest.newBuilder().setIndexName(INDEX).build());

    ManagedChannel replicaChannel =
        start(mode, service + "-replica", service, primaryServer.replicationPort(), "REPLICA")
            .channel();
    LuceneServerGrpc.LuceneServerBlockingStub replica = stub(mode, replicaChannel);
    long deadline = System.currentTimeMillis() + 60_000;
    while (true) {
      try {
        totalHits(replica);
        break;
      } catch (RuntimeException e) {
        if (System.currentTimeMillis() > deadline) {
          throw e;
        }
        Thread.sleep(200);
      }
    }
    LuceneServerGrpc.LuceneServerStub primaryAsync = LuceneServerGrpc.newStub(primaryChannel);
    if (mode == Mode.TLS_AUTH) {
      primaryAsync = primaryAsync.withCallCredentials(new ApiKeyCredentials(KEY));
    }
    return new Pair(primary, primaryAsync, replica);
  }

  /** A started server's client channel, and the replication port chosen for a primary. */
  private record Started(ManagedChannel channel, int replicationPort) {}

  /**
   * Starts a server and returns a channel to its client port. The client port, and a primary's
   * replication port (which goes in the replica's config), must be chosen before startup, so
   * startup is retried with fresh ports if one is taken before the server binds it. A replica's
   * replication port is picked by the OS; the replica reports it to the primary.
   *
   * @param primaryReplicationPort the primary's replication port, used only for a replica
   */
  private Started start(
      Mode mode, String name, String service, int primaryReplicationPort, String role)
      throws IOException {
    return PortUtils.retryOnBindFailure(
        () -> startOnce(mode, name, service, primaryReplicationPort, role));
  }

  private Started startOnce(
      Mode mode, String name, String service, int primaryReplicationPort, String role)
      throws IOException {
    boolean primary = role.equals("PRIMARY");
    int port = PortUtils.findAvailablePort();
    int replicationPort = primary ? PortUtils.findAvailablePort() : 0;
    List<String> lines =
        new ArrayList<>(
            List.of(
                "nodeName: " + name,
                "serviceName: " + service,
                "bucketName: " + BUCKET,
                // New folders on each attempt: a failed attempt may leave an index open.
                "stateDir: " + folder.newFolder(),
                "indexDir: " + folder.newFolder(),
                "port: " + port,
                "replicationPort: " + replicationPort,
                "syncInitialNrtPoint: true",
                "stateConfig: {backendType: REMOTE, remote: {readOnly: " + !primary + "}}",
                "indexStartConfig:",
                "  autoStart: true",
                "  dataLocationType: REMOTE",
                "  mode: " + role));
    if (!primary) {
      lines.add("  primaryDiscovery: {host: localhost, port: " + primaryReplicationPort + "}");
    }
    if (mode != Mode.PLAINTEXT) {
      String tls =
          "{certFile: %s, keyFile: %s, caFile: %s}"
              .formatted(file("server1.pem"), file("server1.key"), file("ca.pem"));
      lines.addAll(List.of("security:", "  tls: " + tls, "  replicationTls: " + tls));
    }
    if (mode == Mode.TLS_AUTH) {
      lines.add("  auth: {enabled: true, callersFile: " + callersFile() + "}");
    }
    NrtsearchConfig config =
        new NrtsearchConfig(new ByteArrayInputStream(String.join("\n", lines).getBytes()));
    ExecutorFactory executorFactory = new ExecutorFactory(config.getThreadPoolConfiguration());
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
    ChannelCredentials credentials =
        mode == Mode.PLAINTEXT
            ? InsecureChannelCredentials.create()
            : ClientTlsCredentials.create(file("ca.pem"), null, null);
    // server1.pem is issued for *.test.google.fr
    ManagedChannel channel =
        Grpc.newChannelBuilderForAddress("localhost", port, credentials)
            .overrideAuthority("foo.test.google.fr")
            .build();
    channels.add(channel);
    return new Started(channel, replicationPort);
  }

  private static LuceneServerGrpc.LuceneServerBlockingStub stub(Mode mode, ManagedChannel channel) {
    LuceneServerGrpc.LuceneServerBlockingStub stub = LuceneServerGrpc.newBlockingStub(channel);
    return mode == Mode.TLS_AUTH ? stub.withCallCredentials(new ApiKeyCredentials(KEY)) : stub;
  }

  /**
   * Indexes documents on the primary; returns {ms after its refresh until the replica has them, MB
   * per second copied to the replica}.
   */
  private static double[] replicate(Pair pair, int from, int to) throws Exception {
    double copiedBefore = copiedBytes();
    CompletableFuture<Void> done = new CompletableFuture<>();
    StreamObserver<AddDocumentRequest> docs =
        pair.primaryAsync()
            .addDocuments(
                new StreamObserver<>() {
                  public void onNext(AddDocumentResponse response) {}

                  public void onError(Throwable t) {
                    done.completeExceptionally(t);
                  }

                  public void onCompleted() {
                    done.complete(null);
                  }
                });
    Random random = new Random(from);
    for (int id = from; id < to; id++) {
      StringBuilder body = new StringBuilder();
      for (int w = 0; w < 100; w++) {
        body.append('w').append(random.nextInt(WORDS)).append(' ');
      }
      docs.onNext(
          AddDocumentRequest.newBuilder()
              .setIndexName(INDEX)
              .putFields("id", value(String.valueOf(id)))
              .putFields("body", value(body.toString()))
              .build());
    }
    docs.onCompleted();
    done.get(5, TimeUnit.MINUTES);

    // The refresh flushes on the primary, the same work in every mode; the copy starts after it.
    pair.primary().refresh(RefreshRequest.newBuilder().setIndexName(INDEX).build());
    long start = System.nanoTime();
    while (totalHits(pair.replica()) < to) {
      if (System.nanoTime() - start > TimeUnit.MINUTES.toNanos(1)) {
        throw new IllegalStateException("replica did not reach " + to + " documents");
      }
      Thread.sleep(2);
    }
    double ms = (System.nanoTime() - start) / 1e6;
    double mb = (copiedBytes() - copiedBefore) / 1e6;
    return new double[] {ms, mb / (ms / 1000)};
  }

  /** Bytes copied for NRT points by all replicas in this JVM; modes replicate one at a time. */
  private static double copiedBytes() {
    return NrtMetrics.nrtPointSize.collect().getDataPoints().stream()
        .mapToDouble(SummarySnapshot.SummaryDataPointSnapshot::getSum)
        .sum();
  }

  /** Runs concurrent one-term searches; returns {p50 ms, p99 ms, searches per second}. */
  private static double[] search(LuceneServerGrpc.LuceneServerBlockingStub replica)
      throws Exception {
    long[] latencies = new long[THREADS * SEARCHES_PER_THREAD];
    ExecutorService pool = Executors.newFixedThreadPool(THREADS);
    long start = System.nanoTime();
    List<CompletableFuture<Void>> tasks = new ArrayList<>();
    for (int t = 0; t < THREADS; t++) {
      int offset = t * SEARCHES_PER_THREAD;
      tasks.add(
          CompletableFuture.runAsync(
              () -> {
                Random random = new Random(offset);
                for (int i = 0; i < SEARCHES_PER_THREAD; i++) {
                  long begin = System.nanoTime();
                  replica.search(
                      SearchRequest.newBuilder()
                          .setIndexName(INDEX)
                          .setTopHits(10)
                          .setQuery(
                              Query.newBuilder()
                                  .setMatchQuery(
                                      MatchQuery.newBuilder()
                                          .setField("body")
                                          .setQuery("w" + random.nextInt(WORDS))))
                          .build());
                  latencies[offset + i] = System.nanoTime() - begin;
                }
              },
              pool));
    }
    CompletableFuture.allOf(tasks.toArray(new CompletableFuture[0])).get(10, TimeUnit.MINUTES);
    double seconds = (System.nanoTime() - start) / 1e9;
    pool.shutdown();
    Arrays.sort(latencies);
    return new double[] {
      latencies[latencies.length / 2] / 1e6,
      latencies[(int) (latencies.length * 0.99)] / 1e6,
      latencies.length / seconds
    };
  }

  private static String report(Map<Mode, double[][]> results) {
    String[] metrics = {
      "search p50 ms", "search p99 ms", "searches/s", "replication ms", "replication MB/s"
    };
    StringBuilder out =
        new StringBuilder("## TLS benchmark\n\n")
            .append(
                "Medians of %d rounds; %d docs replicated per round; %d threads x %d searches. In parentheses: change from plaintext.\n\n"
                    .formatted(ROUNDS, DOCS_PER_ROUND, THREADS, SEARCHES_PER_THREAD))
            .append("| metric | plaintext | TLS | TLS + auth |\n|---|---|---|---|\n");
    for (int m = 0; m < metrics.length; m++) {
      double base = median(results.get(Mode.PLAINTEXT)[m]);
      out.append("| ").append(metrics[m]).append(" | %.2f".formatted(base));
      for (Mode mode : List.of(Mode.TLS, Mode.TLS_AUTH)) {
        double value = median(results.get(mode)[m]);
        out.append(" | %.2f (%+.1f%%)".formatted(value, 100 * (value - base) / base));
      }
      out.append(" |\n");
    }
    return out.toString();
  }

  private static double median(double[] values) {
    double[] sorted = values.clone();
    Arrays.sort(sorted);
    return sorted[sorted.length / 2];
  }

  private static long totalHits(LuceneServerGrpc.LuceneServerBlockingStub replica) {
    return replica
        .search(SearchRequest.newBuilder().setIndexName(INDEX).setTopHits(0).build())
        .getTotalHits()
        .getValue();
  }

  private static AddDocumentRequest.MultiValuedField value(String value) {
    return AddDocumentRequest.MultiValuedField.newBuilder().addValue(value).build();
  }

  private String file(String testCert) throws IOException {
    File file = new File(folder.getRoot(), testCert);
    if (!file.exists()) {
      try (InputStream in = TlsTesting.loadCert(testCert)) {
        Files.copy(in, file.toPath(), StandardCopyOption.REPLACE_EXISTING);
      }
      Files.setPosixFilePermissions(file.toPath(), PosixFilePermissions.fromString("rw-------"));
    }
    return file.getAbsolutePath();
  }

  private String callersFile() throws IOException {
    File file = new File(folder.getRoot(), "callers.yaml");
    if (!file.exists()) {
      Files.writeString(
          file.toPath(),
          "callers:\n  - {name: bench, apiKeySha256: \"%s\", grants: [{indices: [\"*\"], permissions: [ADMIN]}]}\n"
              .formatted(Callers.sha256Hex(KEY)));
      Files.setPosixFilePermissions(file.toPath(), PosixFilePermissions.fromString("rw-------"));
    }
    return file.getAbsolutePath();
  }
}
