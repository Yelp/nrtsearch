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

import java.io.IOException;
import java.util.Optional;

/**
 * Stores the lease record with conditional writes. Each stored record has a version, such as an S3
 * ETag, that changes on every write. {@link StoreBackedLease} builds the lease rules on top of it.
 *
 * <p>A write can be rejected after an earlier attempt of the same call landed, such as a client
 * retry, so after an empty result the caller re-reads to check.
 */
public interface LeaseStore {

  /**
   * A stored lease record and its version.
   *
   * @param record lease record
   * @param version version of the stored record
   */
  record VersionedRecord(LeaseRecord record, String version) {}

  /**
   * @return the stored record, or empty if there is none
   * @throws IOException on store errors
   */
  Optional<VersionedRecord> read() throws IOException;

  /**
   * Write the record only if none is stored yet.
   *
   * @param record record to write
   * @return the new version, or empty if a record already exists
   * @throws IOException on store errors; the write may or may not have happened
   */
  Optional<String> create(LeaseRecord record) throws IOException;

  /**
   * Write the record only if the stored version is still {@code expectedVersion}.
   *
   * @param record record to write
   * @param expectedVersion version the stored record must have
   * @return the new version, or empty if the stored record changed or is gone
   * @throws IOException on store errors; the write may or may not have happened
   */
  Optional<String> update(LeaseRecord record, String expectedVersion) throws IOException;
}
