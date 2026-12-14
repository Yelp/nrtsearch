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

import com.yelp.nrtsearch.server.lease.LeaseContext;
import com.yelp.nrtsearch.server.lease.PrimaryLease;
import java.io.IOException;

/**
 * Plugin interface for providing a Primary lease store. The store is selected by name with the
 * {@code highAvailability.leaseStore} configuration key.
 */
public interface PrimaryLeasePlugin {

  /** Get the name of the lease store this plugin provides. */
  String getLeaseStoreName();

  /**
   * Create the lease for this service.
   *
   * @param context lease context
   * @return new lease
   * @throws IOException if the lease store can't be set up
   */
  PrimaryLease createPrimaryLease(LeaseContext context) throws IOException;
}
