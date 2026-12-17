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
package com.yelp.nrtsearch.server.lease;

import com.google.common.base.Ticker;
import com.yelp.nrtsearch.server.config.HighAvailabilityConfig;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.PrimaryLeasePlugin;
import com.yelp.nrtsearch.server.remote.RemoteBackend;
import com.yelp.nrtsearch.server.remote.s3.S3Backend;
import com.yelp.nrtsearch.server.remote.s3.S3LeaseStore;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Registry of lease stores, keyed by store name: the built-in {@code S3} store, and stores provided
 * by {@link PrimaryLeasePlugin}s.
 */
public class PrimaryLeaseCreator {
  private static final Logger logger = LoggerFactory.getLogger(PrimaryLeaseCreator.class);

  private static PrimaryLeaseCreator instance;

  private final NrtsearchConfig configuration;
  private final Map<String, PrimaryLeasePlugin> stores = new HashMap<>();

  private PrimaryLeaseCreator(NrtsearchConfig configuration) {
    this.configuration = configuration;
  }

  private void register(PrimaryLeasePlugin plugin) {
    String name = plugin.getLeaseStoreName();
    if (stores.containsKey(name)) {
      throw new IllegalArgumentException("Primary lease store " + name + " already exists");
    }
    stores.put(name, plugin);
  }

  /**
   * Create the lease for this server, using the store named by {@code highAvailability.leaseStore}.
   *
   * @return new lease
   * @throws IllegalStateException if high availability is disabled
   * @throws IOException if the lease store can't be set up
   */
  public PrimaryLease createLease() throws IOException {
    HighAvailabilityConfig haConfig = configuration.getHighAvailabilityConfig();
    if (!haConfig.isEnabled()) {
      throw new IllegalStateException("High availability is not enabled");
    }
    return getStore(haConfig.getLeaseStore())
        .createPrimaryLease(new LeaseContext(configuration, LeaseHolder.fromConfig(configuration)));
  }

  private PrimaryLeasePlugin getStore(String name) {
    PrimaryLeasePlugin store = stores.get(name);
    if (store == null) {
      throw new IllegalArgumentException(
          "Unknown primary lease store: " + name + ", must be one of: " + stores.keySet());
    }
    return store;
  }

  /**
   * Initialize the singleton instance. Registers the built-in {@code S3} store when the remote
   * backend is S3, and the stores from {@link PrimaryLeasePlugin}s. If high availability is
   * enabled, also checks that the configured lease store exists.
   *
   * @param configuration server configuration
   * @param remoteBackend remote backend of this server
   * @param plugins list of loaded plugins
   * @throws IllegalArgumentException if high availability is enabled and the lease store is
   *     unknown, or is {@code S3} without the S3 remote backend
   */
  public static void initialize(
      NrtsearchConfig configuration, RemoteBackend remoteBackend, Iterable<Plugin> plugins) {
    PrimaryLeaseCreator creator = new PrimaryLeaseCreator(configuration);
    if (remoteBackend instanceof S3Backend s3Backend) {
      creator.register(new S3Store(s3Backend.getS3()));
    }
    for (Plugin plugin : plugins) {
      if (plugin instanceof PrimaryLeasePlugin leasePlugin) {
        creator.register(leasePlugin);
      }
    }
    HighAvailabilityConfig haConfig = configuration.getHighAvailabilityConfig();
    if (haConfig.isEnabled()) {
      String name = haConfig.getLeaseStore();
      if (name.equals(HighAvailabilityConfig.DEFAULT_LEASE_STORE)
          && !creator.stores.containsKey(name)) {
        throw new IllegalArgumentException(
            "Primary lease store " + name + " requires the S3 remote backend");
      }
      creator.getStore(name);
      // TODO(HA task 2.1): remove when candidate mode starts the elector
      logger.warn(
          "highAvailability.enabled is set, but lease election is not wired in yet; "
              + "the server runs in its configured mode");
    }
    instance = creator;
  }

  /**
   * The built-in store: the lease lives in the server's S3 bucket, using its S3 client. It is a
   * {@link PrimaryLeasePlugin} so it goes through the same registry, and a plugin can't reuse its
   * name.
   */
  private record S3Store(S3Client s3) implements PrimaryLeasePlugin {
    @Override
    public String getLeaseStoreName() {
      return HighAvailabilityConfig.DEFAULT_LEASE_STORE;
    }

    @Override
    public PrimaryLease createPrimaryLease(LeaseContext context) {
      NrtsearchConfig configuration = context.configuration();
      HighAvailabilityConfig haConfig = configuration.getHighAvailabilityConfig();
      // A quarter of the renewal interval, so a hung renewal and its retry half an interval later
      // both end before the deadline, which is at least twice the interval
      Duration callTimeout = Duration.ofMillis(haConfig.getLeaseRenewalIntervalMs() / 4);
      return new StoreBackedLease(
          new S3LeaseStore(
              s3, configuration.getBucketName(), configuration.getServiceName(), callTimeout),
          context.self(),
          haConfig,
          Ticker.systemTicker());
    }
  }

  /** Get the singleton instance. */
  public static PrimaryLeaseCreator getInstance() {
    return instance;
  }
}
