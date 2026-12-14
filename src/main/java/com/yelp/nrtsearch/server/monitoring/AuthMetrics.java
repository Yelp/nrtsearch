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
package com.yelp.nrtsearch.server.monitoring;

import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.model.registry.PrometheusRegistry;

/** Calls rejected by security.auth, by reason and gRPC method. */
public class AuthMetrics {
  public static final String UNAUTHENTICATED = "unauthenticated";
  public static final String PERMISSION_DENIED = "permission_denied";

  public static final Counter deniedRequests =
      Counter.builder()
          .name("nrt_auth_denied_requests")
          .help("Number of calls rejected for missing credentials or permissions.")
          .labelNames("reason", "method")
          .build();

  private AuthMetrics() {}

  /**
   * @param registry registry to add the metrics to
   */
  public static void register(PrometheusRegistry registry) {
    registry.register(deniedRequests);
  }
}
