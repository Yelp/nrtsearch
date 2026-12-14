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

import com.yelp.nrtsearch.server.config.HighAvailabilityConfig;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.PrimaryLeasePlugin;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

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
    PrimaryLeaseFactory factory = getFactory(haConfig.getLeaseStore());
    return factory.create(
        new PrimaryLeaseFactory.LeaseContext(configuration, LeaseHolder.fromConfig(configuration)));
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
   * high availability is enabled, also checks that the configured lease store exists.
   *
   * @param configuration server configuration
   * @param plugins list of loaded plugins
   * @throws IllegalArgumentException if high availability is enabled and the lease store is unknown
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
    }
    instance = creator;
  }

  /** Get the singleton instance. */
  public static PrimaryLeaseCreator getInstance() {
    return instance;
  }
}
