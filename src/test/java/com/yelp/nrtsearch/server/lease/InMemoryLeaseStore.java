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
 * {@link LeaseStore} in memory, with the same conditional-write rules as S3. Shared by several
 * {@link StoreBackedLease}s to act as several processes. It can also inject the failures the lease
 * must survive. Versions are a counter; S3 ETags are content hashes, so on S3 two identical writes
 * would get the same version.
 */
public class InMemoryLeaseStore implements LeaseStore {
  private byte[] bytes;
  private int version;
  private int writes;
  private Runnable delayedWrite;

  /** When true, every call fails as if the store were unreachable. */
  boolean unavailable;

  /** When true, the next write fails without being applied. */
  boolean failNextWrite;

  /** When true, the next write is applied but its response is lost. */
  boolean loseNextResponse;

  /** When true, the next write is applied but reported as rejected, like a retried request. */
  boolean rejectNextResponse;

  /** When true, the next write fails, and is applied later by {@link #landDelayedWrite()}. */
  boolean delayNextWrite;

  /** A store call made by another process. */
  interface OtherWrite {
    void run() throws IOException;
  }

  /** Runs once, just before the next write is checked, to let another process write first. */
  OtherWrite beforeNextWrite;

  @Override
  public synchronized Optional<VersionedRecord> read() throws IOException {
    checkAvailable();
    if (bytes == null) {
      return Optional.empty();
    }
    return Optional.of(new VersionedRecord(LeaseRecord.fromBytes(bytes), String.valueOf(version)));
  }

  @Override
  public synchronized Optional<String> create(LeaseRecord record) throws IOException {
    return write(record, null);
  }

  @Override
  public synchronized Optional<String> update(LeaseRecord record, String expectedVersion)
      throws IOException {
    return write(record, expectedVersion);
  }

  private Optional<String> write(LeaseRecord record, String expectedVersion) throws IOException {
    checkAvailable();
    if (beforeNextWrite != null) {
      OtherWrite other = beforeNextWrite;
      beforeNextWrite = null;
      other.run();
    }
    if (failNextWrite) {
      failNextWrite = false;
      throw new IOException("write failed");
    }
    if (delayNextWrite) {
      delayNextWrite = false;
      delayedWrite = () -> apply(record, expectedVersion);
      throw new IOException("write timed out");
    }
    boolean applied = apply(record, expectedVersion);
    if (applied && loseNextResponse) {
      loseNextResponse = false;
      throw new IOException("response lost");
    }
    if (applied && rejectNextResponse) {
      rejectNextResponse = false;
      return Optional.empty();
    }
    return applied ? Optional.of(String.valueOf(version)) : Optional.empty();
  }

  private boolean apply(LeaseRecord record, String expectedVersion) {
    boolean matches =
        expectedVersion == null ? bytes == null : String.valueOf(version).equals(expectedVersion);
    if (matches) {
      bytes = record.toBytes();
      version++;
      writes++;
    }
    return matches;
  }

  /** Apply the write delayed by {@link #delayNextWrite}, if its condition still holds. */
  synchronized void landDelayedWrite() {
    if (delayedWrite == null) {
      throw new IllegalStateException("No write is delayed");
    }
    delayedWrite.run();
    delayedWrite = null;
  }

  private void checkAvailable() throws IOException {
    if (unavailable) {
      throw new IOException("store unavailable");
    }
  }

  /** Delete the record, as an operator or cleanup tool might. */
  synchronized void delete() {
    bytes = null;
    version++;
  }

  /** The stored record, read directly. */
  synchronized LeaseRecord stored() throws IOException {
    return LeaseRecord.fromBytes(bytes);
  }

  /** Number of writes applied. */
  synchronized int writes() {
    return writes;
  }
}
