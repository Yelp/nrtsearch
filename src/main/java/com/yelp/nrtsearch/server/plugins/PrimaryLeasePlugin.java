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
package com.yelp.nrtsearch.server.plugins;

import com.yelp.nrtsearch.server.lease.PrimaryLeaseFactory;
import java.util.Collections;
import java.util.Map;

/**
 * Plugin interface for providing additional Primary lease stores. Registered stores can be selected
 * by name with the {@code highAvailability.leaseStore} configuration key.
 */
public interface PrimaryLeasePlugin {

  /** Get map of lease store name to {@link PrimaryLeaseFactory} for registration. */
  default Map<String, PrimaryLeaseFactory> getPrimaryLeaseFactories() {
    return Collections.emptyMap();
  }
}
