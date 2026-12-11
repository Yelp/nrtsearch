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

import com.google.common.annotations.VisibleForTesting;
import com.yelp.nrtsearch.server.config.HighAvailabilityConfig;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.PrimaryLeasePlugin;
import com.yelp.nrtsearch.server.remote.RemoteBackend;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * Registry for {@link PrimaryLeaseFactory} implementations, keyed by lease store name. Plugins
 * implementing {@link PrimaryLeasePlugin} register stores.
 */
public class PrimaryLeaseCreator {

  private static PrimaryLeaseCreator instance;

  private final NrtsearchConfig configuration;
  private final Map<String, PrimaryLeaseFactory> factories = new HashMap<>();

  private PrimaryLeaseCreator(NrtsearchConfig configuration) {
    this.configuration = configuration;
  }

  private void register(String name, PrimaryLeaseFactory factory) {
    if (factories.containsKey(name)) {
      throw new IllegalArgumentException("Primary lease store " + name + " already exists");
    }
    factories.put(name, factory);
  }

  /**
   * @return names of all registered lease stores
   */
  public Set<String> getLeaseStoreNames() {
    return Set.copyOf(factories.keySet());
  }

  /**
   * Create the lease for this server, using the store named by {@code highAvailability.leaseStore}.
   *
   * @param remoteBackend remote backend of this server
   * @return new lease
   * @throws IllegalStateException if high availability is disabled
   * @throws IOException if the lease store can't be set up
   */
  public PrimaryLease createLease(RemoteBackend remoteBackend) throws IOException {
    return createLease(remoteBackend, System::nanoTime);
  }

  /**
   * Create the lease with the given monotonic clock, so tests can control time.
   *
   * @param remoteBackend remote backend of this server
   * @param nanoTime monotonic clock in nanoseconds
   * @return new lease
   * @throws IllegalStateException if high availability is disabled
   * @throws IOException if the lease store can't be set up
   */
  @VisibleForTesting
  public PrimaryLease createLease(RemoteBackend remoteBackend, LongSupplier nanoTime)
      throws IOException {
    Objects.requireNonNull(nanoTime);
    HighAvailabilityConfig haConfig = configuration.getHighAvailabilityConfig();
    if (!haConfig.isEnabled()) {
      throw new IllegalStateException("High availability is not enabled");
    }
    PrimaryLeaseFactory factory = getFactory(haConfig.getLeaseStore());
    return factory.create(
        new PrimaryLeaseFactory.LeaseContext(
            configuration,
            haConfig,
            remoteBackend,
            LeaseHolder.fromConfig(configuration),
            nanoTime));
  }

  private PrimaryLeaseFactory getFactory(String name) {
    PrimaryLeaseFactory factory = factories.get(name);
    if (factory == null) {
      throw new IllegalArgumentException(
          "Unknown primary lease store: " + name + ", must be one of: " + factories.keySet());
    }
    return factory;
  }

  /**
   * Initialize the singleton instance. Registers lease stores from {@link PrimaryLeasePlugin}s. If
   * high availability is enabled, also checks that:
   *
   * <ul>
   *   <li>the configured lease store exists;
   *   <li>{@code nodeName}, the lease holder id, is not blank (an unset {@code ${VAR}} gives an
   *       empty string) and not the default;
   *   <li>{@code hostName} is not blank and not the default {@code localhost}, since the holder
   *       lookup publishes this address to other processes.
   * </ul>
   *
   * @param configuration server configuration
   * @param plugins list of loaded plugins
   * @throws IllegalArgumentException if high availability is enabled and misconfigured
   */
  public static void initialize(NrtsearchConfig configuration, Iterable<Plugin> plugins) {
    PrimaryLeaseCreator creator = new PrimaryLeaseCreator(configuration);
    for (Plugin plugin : plugins) {
      if (plugin instanceof PrimaryLeasePlugin leasePlugin) {
        leasePlugin.getPrimaryLeaseFactories().forEach(creator::register);
      }
    }
    HighAvailabilityConfig haConfig = configuration.getHighAvailabilityConfig();
    if (haConfig.isEnabled()) {
      creator.getFactory(haConfig.getLeaseStore());
      String nodeName = configuration.getNodeName();
      if (nodeName == null
          || nodeName.isBlank()
          || NrtsearchConfig.DEFAULT_NODE_NAME.equals(nodeName)) {
        throw new IllegalArgumentException(
            "High availability requires a nodeName unique to each process; it must not be blank"
                + " or the default \""
                + NrtsearchConfig.DEFAULT_NODE_NAME
                + "\"");
      }
      String hostName = configuration.getHostName();
      if (hostName == null
          || hostName.isBlank()
          || NrtsearchConfig.DEFAULT_HOSTNAME.equals(hostName)) {
        throw new IllegalArgumentException(
            "High availability requires a hostName other processes can reach; it must not be"
                + " blank or the default \""
                + NrtsearchConfig.DEFAULT_HOSTNAME
                + "\"");
      }
    }
    instance = creator;
  }

  /** Get the singleton instance. */
  public static PrimaryLeaseCreator getInstance() {
    return instance;
  }
}
