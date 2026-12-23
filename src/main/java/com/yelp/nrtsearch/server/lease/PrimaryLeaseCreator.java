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
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Registry of lease stores, keyed by store name: the remote backend's store, registered as {@code
 * S3}, and stores provided by {@link PrimaryLeasePlugin}s.
 */
public class PrimaryLeaseCreator {
  private static final Logger logger = LoggerFactory.getLogger(PrimaryLeaseCreator.class);

  private static PrimaryLeaseCreator instance;

  private final NrtsearchConfig configuration;
  private final Map<String, PrimaryLeaseProvider> stores = new HashMap<>();

  /** Creates the lease for one store: the remote backend's, or a plugin's. */
  @FunctionalInterface
  private interface PrimaryLeaseProvider {
    PrimaryLease create(LeaseContext context) throws IOException;
  }

  private PrimaryLeaseCreator(NrtsearchConfig configuration) {
    this.configuration = configuration;
  }

  private void register(String name, PrimaryLeaseProvider provider) {
    if (stores.containsKey(name)) {
      throw new IllegalArgumentException("Primary lease store " + name + " already exists");
    }
    stores.put(name, provider);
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
        .create(new LeaseContext(configuration, LeaseHolder.fromConfig(configuration)));
  }

  private PrimaryLeaseProvider getStore(String name) {
    PrimaryLeaseProvider store = stores.get(name);
    if (store == null) {
      throw new IllegalArgumentException(
          "Unknown primary lease store: " + name + ", must be one of: " + stores.keySet());
    }
    return store;
  }

  /**
   * Initialize the singleton instance. Registers the built-in {@code S3} store when the remote
   * backend provides a lease store, and the stores from {@link PrimaryLeasePlugin}s. If high
   * availability is enabled, also checks that the configured lease store exists.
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
    // A quarter of the renewal interval, so a hung renewal and its retry half an interval later
    // both end before the deadline, which is at least twice the interval
    Duration callTimeout =
        Duration.ofMillis(
            configuration.getHighAvailabilityConfig().getLeaseRenewalIntervalMs() / 4);
    remoteBackend
        .createLeaseStore(configuration.getServiceName(), callTimeout)
        .ifPresent(
            store ->
                creator.register(
                    HighAvailabilityConfig.DEFAULT_LEASE_STORE,
                    context ->
                        new StoreBackedLease(
                            store,
                            context.self(),
                            context.configuration().getHighAvailabilityConfig(),
                            Ticker.systemTicker())));
    for (Plugin plugin : plugins) {
      if (plugin instanceof PrimaryLeasePlugin leasePlugin) {
        creator.register(leasePlugin.getLeaseStoreName(), leasePlugin::createPrimaryLease);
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

  /** Get the singleton instance. */
  public static PrimaryLeaseCreator getInstance() {
    return instance;
  }
}
