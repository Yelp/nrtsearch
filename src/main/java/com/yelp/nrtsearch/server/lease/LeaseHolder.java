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
import java.util.Objects;

/**
 * Identity and address of a process that holds or wants to hold the Primary lease.
 *
 * @param id process id, the configured {@code nodeName}; shown by the holder lookup. Lease safety
 *     doesn't depend on it being unique
 * @param host host name other processes use to reach this one
 * @param port gRPC port for client requests
 * @param replicationPort gRPC port for replication requests
 */
public record LeaseHolder(String id, String host, int port, int replicationPort) {

  public LeaseHolder {
    Objects.requireNonNull(id, "id");
    Objects.requireNonNull(host, "host");
    if (id.isEmpty()) {
      throw new IllegalArgumentException("Lease holder id must be non-empty");
    }
  }

  /**
   * Build the holder for this process from server config. The id is the configured {@code
   * nodeName}.
   *
   * @param configuration server configuration
   * @return lease holder for this process
   */
  public static LeaseHolder fromConfig(NrtsearchConfig configuration) {
    return new LeaseHolder(
        configuration.getNodeName(),
        configuration.getHostName(),
        configuration.getPort(),
        configuration.getReplicationPort());
  }
}
