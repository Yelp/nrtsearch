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
package com.yelp.nrtsearch.server.ingestion;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.inject.Guice;
import com.yelp.nrtsearch.module.TestNrtsearchModule;
import com.yelp.nrtsearch.server.concurrent.ExecutorFactory;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.grpc.NrtsearchServer;
import com.yelp.nrtsearch.server.plugins.IngestionPlugin;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.test_utils.AmazonS3Provider;
import com.yelp.nrtsearch.test_utils.PortUtils;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** The real server start and stop path starts ingestors and stops them on shutdown. */
public class IngestorShutdownTest {
  @ClassRule public static final TemporaryFolder FOLDER = new TemporaryFolder();

  @ClassRule public static final AmazonS3Provider S3_PROVIDER = new AmazonS3Provider("test-bucket");

  static volatile CountDownLatch started;
  static final AtomicInteger STOPS = new AtomicInteger();
  static volatile boolean hangOnStop;
  private final List<ExecutorFactory> executorFactories = new ArrayList<>();

  @Before
  public void resetCounters() {
    started = new CountDownLatch(1);
    STOPS.set(0);
  }

  @After
  public void closeExecutors() throws Exception {
    for (ExecutorFactory factory : executorFactories) {
      factory.close();
    }
  }

  @Test
  public void testServerStopStopsIngestors() throws Exception {
    NrtsearchServer server = startServer("plugins-stop");
    try {
      assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(STOPS.get()).isZero();
    } finally {
      server.stop();
    }
    assertThat(STOPS.get()).isEqualTo(1);
  }

  @Test
  public void testHungIngestorDoesNotBlockShutdown() throws Exception {
    hangOnStop = true;
    try {
      NrtsearchServer server = startServer("plugins-hang");
      long start = System.nanoTime();
      server.stop();
      long seconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
      assertThat(seconds).isLessThan(20);
    } finally {
      hangOnStop = false;
    }
  }

  private NrtsearchServer startServer(String pluginsDirName) throws Exception {
    Path pluginDir = FOLDER.newFolder(pluginsDirName, "recording-ingest").toPath();
    // No jars: the plugin class is on the test classpath, which the plugin class loader delegates
    // to.
    Files.writeString(
        pluginDir.resolve("plugin-metadata.yaml"),
        """
        name: recording-ingest
        version: 1.0.0
        description: Records ingestor start and stop
        classname: %s
        """
            .formatted(RecordingIngestPlugin.class.getName()));
    File stateDir = FOLDER.newFolder(pluginsDirName + "-state");
    File indexDir = FOLDER.newFolder(pluginsDirName + "-index");
    // The client port must be in the config before startup, so retry with a fresh port if it is
    // taken before the server binds it. The replication port is not used, so let the OS pick it.
    return PortUtils.retryOnBindFailure(
        () -> {
          NrtsearchConfig config =
              new NrtsearchConfig(
                  new ByteArrayInputStream(
                      """
                      nodeName: "test-node"
                      port: %d
                      replicationPort: 0
                      bucketName: test-bucket
                      plugins: [recording-ingest]
                      pluginSearchPath: "%s"
                      stateDir: "%s"
                      indexDir: "%s"
                      """
                          .formatted(
                              PortUtils.findAvailablePort(),
                              pluginDir.getParent(),
                              stateDir,
                              indexDir)
                          .getBytes()));
          ExecutorFactory executorFactory =
              new ExecutorFactory(config.getThreadPoolConfiguration());
          executorFactories.add(executorFactory);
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
            // A failed attempt may have started and stopped the ingestor.
            resetCounters();
            throw e;
          }
          return server;
        });
  }

  /** An ingestion plugin whose ingestor only records start and stop. */
  public static class RecordingIngestPlugin extends Plugin implements IngestionPlugin {
    private final NrtsearchConfig config;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    public RecordingIngestPlugin(NrtsearchConfig config) {
      this.config = config;
    }

    @Override
    public Ingestor getIngestor() {
      return new AbstractIngestor(config) {
        @Override
        public void start() {
          started.countDown();
        }

        @Override
        public void stop() {
          if (hangOnStop) {
            try {
              Thread.sleep(Long.MAX_VALUE);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              return;
            }
          }
          STOPS.incrementAndGet();
        }
      };
    }

    @Override
    public ExecutorService getIngestionExecutor() {
      return executor;
    }

    @Override
    public void close() {
      executor.shutdownNow();
    }
  }
}
