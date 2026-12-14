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

import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import java.io.IOException;

/**
 * Creates a {@link PrimaryLease} for a lease store. Registered by name in {@link
 * PrimaryLeaseCreator}.
 */
@FunctionalInterface
public interface PrimaryLeaseFactory {

  /**
   * Everything a lease store needs to create a lease.
   *
   * @param configuration server configuration, including {@link
   *     NrtsearchConfig#getHighAvailabilityConfig()}
   * @param self identity of this process
   */
  record LeaseContext(NrtsearchConfig configuration, LeaseHolder self) {}

  /**
   * Create the lease for this service.
   *
   * @param context lease context
   * @return new lease
   * @throws IOException if the lease store can't be set up
   */
  PrimaryLease create(LeaseContext context) throws IOException;
}
