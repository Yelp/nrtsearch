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
import com.yelp.nrtsearch.server.remote.RemoteBackend;
import java.io.IOException;
import java.util.function.LongSupplier;

/**
 * Creates a {@link PrimaryLease} for a lease store. Registered by name in {@link
 * PrimaryLeaseCreator}.
 */
@FunctionalInterface
public interface PrimaryLeaseFactory {

  /**
   * Everything a lease store needs to create a lease.
   *
   * @param configuration server configuration
   * @param haConfig high availability configuration
   * @param remoteBackend remote backend of this server
   * @param self identity of this process
   * @param nanoTime monotonic clock in nanoseconds, used for expiry and the renewal deadline; the
   *     server passes {@code System::nanoTime}, tests pass a fake clock so they don't sleep
   */
  record LeaseContext(
      NrtsearchConfig configuration,
      HighAvailabilityConfig haConfig,
      RemoteBackend remoteBackend,
      LeaseHolder self,
      LongSupplier nanoTime) {}

  /**
   * Create the lease for this service.
   *
   * @param context lease context
   * @return new lease
   * @throws IOException if the lease store can't be set up
   */
  PrimaryLease create(LeaseContext context) throws IOException;
}
