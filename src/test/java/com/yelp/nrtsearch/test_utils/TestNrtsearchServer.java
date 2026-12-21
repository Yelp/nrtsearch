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
package com.yelp.nrtsearch.test_utils;

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.yelp.nrtsearch.module.TestNrtsearchModule;
import com.yelp.nrtsearch.server.concurrent.ExecutorFactory;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.grpc.NrtsearchClient;
import com.yelp.nrtsearch.server.grpc.NrtsearchServer;
import java.io.IOException;
import java.util.function.Supplier;
import org.junit.rules.ExternalResource;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * A JUnit {@link org.junit.Rule} that creates a {@link NrtsearchServer} instance and starts the
 * grpc server from it. After the test it will delete the index data and stop the server.
 */
public class TestNrtsearchServer extends ExternalResource {

  private final Supplier<NrtsearchConfig> configSupplier;
  private final boolean retryOnBindFailure;
  private final S3Client amazonS3;
  private final S3AsyncClient amazonS3Async;
  private ExecutorFactory executorFactory;
  private NrtsearchServer server;
  private NrtsearchClient client;

  /** Starts a server with {@code configuration}, whose ports are not changed. */
  public TestNrtsearchServer(
      NrtsearchConfig configuration, S3Client amazonS3, S3AsyncClient amazonS3Async) {
    this(() -> configuration, false, amazonS3, amazonS3Async);
  }

  /**
   * Starts a server with a config from {@code configSupplier}. If a port in the config is taken
   * before the server binds it, the server is started again with a new config from the supplier, so
   * the supplier should choose its ports with {@link PortUtils#findAvailablePort()} each time.
   */
  public TestNrtsearchServer(
      Supplier<NrtsearchConfig> configSupplier, S3Client amazonS3, S3AsyncClient amazonS3Async) {
    this(configSupplier, true, amazonS3, amazonS3Async);
  }

  private TestNrtsearchServer(
      Supplier<NrtsearchConfig> configSupplier,
      boolean retryOnBindFailure,
      S3Client amazonS3,
      S3AsyncClient amazonS3Async) {
    this.configSupplier = configSupplier;
    this.retryOnBindFailure = retryOnBindFailure;
    this.amazonS3 = amazonS3;
    this.amazonS3Async = amazonS3Async;
  }

  @Override
  protected void before() throws Throwable {
    if (retryOnBindFailure) {
      PortUtils.retryOnBindFailure(this::startOnce);
    } else {
      startOnce();
    }
  }

  @Override
  protected void after() {
    deleteIndexData();
    client.close();
    server.stop();
    try {
      executorFactory.close();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  protected NrtsearchClient getClient() {
    return client;
  }

  private Void startOnce() throws IOException {
    NrtsearchConfig configuration = configSupplier.get();
    ExecutorFactory executorFactory =
        new ExecutorFactory(configuration.getThreadPoolConfiguration());
    Injector injector =
        Guice.createInjector(
            new TestNrtsearchModule(configuration, amazonS3, amazonS3Async, executorFactory));
    NrtsearchServer server = injector.getInstance(NrtsearchServer.class);
    try {
      server.start();
    } catch (IOException e) {
      server.stop();
      executorFactory.close();
      throw e;
    }
    this.executorFactory = executorFactory;
    this.server = server;
    this.client = new NrtsearchClient("localhost", configuration.getPort());
    return null;
  }

  private void deleteIndexData() {
    client.getIndices().forEach(client::deleteIndex);
  }
}
