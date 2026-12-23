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

import com.google.common.base.Ticker;
import com.yelp.nrtsearch.server.config.HighAvailabilityConfig;
import com.yelp.nrtsearch.server.lease.LeaseStore.VersionedRecord;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link PrimaryLease} on a {@link LeaseStore}, following the rules on {@link PrimaryLease}. Times
 * come from the given {@link Ticker}. {@link #isHeld()} and {@link #getEpoch()} never block, so
 * they are cheap to call before every write.
 *
 * <p>Every record carries a random token for this process. A write may land without a success
 * response (a timeout, or a retry rejected after the first attempt landed), so a write stays
 * pending until a response or a newer record settles it. Finding it stored, matched by token and
 * sequence, counts as written, with the deadline from its first send.
 */
public class StoreBackedLease implements PrimaryLease {
  private static final Logger logger = LoggerFactory.getLogger(StoreBackedLease.class);
  // Version for a missing record; real versions are never empty
  private static final String MISSING = "";

  private final LeaseStore store;
  private final LeaseHolder self;
  private final String token = UUID.randomUUID().toString();
  private final long renewalDeadlineNanos;
  private final long leaseDurationNanos;
  private final Ticker ticker;

  // As a candidate: the last version seen, and when it was first seen
  private String observedVersion;
  private long observedSinceNanos;

  // As holder: the last record written and its version
  private LeaseRecord heldRecord;
  private String heldVersion;
  private volatile boolean held;
  private volatile long deadlineNanos;
  private volatile long epoch;

  // A write that may have landed, and when it was first sent
  private LeaseRecord pendingRecord;
  private long pendingSentNanos;

  /** A record this process wrote, its version, and when it was sent. */
  private record Written(LeaseRecord record, String version, long sentNanos) {}

  /**
   * Constructor.
   *
   * @param store lease store
   * @param self identity of this process
   * @param config high availability config, for the lease timings
   * @param ticker monotonic clock
   */
  public StoreBackedLease(
      LeaseStore store, LeaseHolder self, HighAvailabilityConfig config, Ticker ticker) {
    this.store = Objects.requireNonNull(store);
    this.self = Objects.requireNonNull(self);
    this.renewalDeadlineNanos = TimeUnit.MILLISECONDS.toNanos(config.getLeaseRenewalDeadlineMs());
    this.leaseDurationNanos = TimeUnit.MILLISECONDS.toNanos(config.getLeaseDurationMs());
    this.ticker = Objects.requireNonNull(ticker);
  }

  @Override
  public Optional<LeaseRecord> read() throws IOException {
    return store.read().map(VersionedRecord::record);
  }

  @Override
  public synchronized boolean tryAcquire(long minEpoch) throws IOException {
    if (isHeld()) {
      return true;
    }
    if (held) {
      // The deadline passed without a renewal noticing
      lose();
    }
    Optional<VersionedRecord> current = store.read();
    // Our earlier takeover may have landed with its response lost
    Optional<Written> landed = findPending(current);
    if (landed.isPresent() && acquired(landed.get(), minEpoch)) {
      return true;
    }
    // Timed from after the read, so the wait never starts before the record was written. A missing
    // record waits too, since it may have been deleted while held.
    long now = ticker.read();
    String version = current.map(VersionedRecord::version).orElse(MISSING);
    if (!version.equals(observedVersion)) {
      observedVersion = version;
      observedSinceNanos = now;
    }
    boolean free = current.isPresent() && current.get().record().isFree();
    if (!free && now - observedSinceNanos < leaseDurationNanos) {
      return false;
    }
    if (current.isEmpty()) {
      return take(newRecord(minEpoch + 1, 0), null, minEpoch);
    }
    VersionedRecord stored = current.get();
    LeaseRecord record = stored.record();
    return take(
        newRecord(Math.max(record.epoch(), minEpoch) + 1, record.sequence() + 1),
        stored.version(),
        minEpoch);
  }

  /** Write the takeover record: a create if {@code expectedVersion} is null, else an update. */
  private boolean take(LeaseRecord record, String expectedVersion, long minEpoch)
      throws IOException {
    Optional<Written> written = write(record, expectedVersion);
    return written.isPresent() && acquired(written.get(), minEpoch);
  }

  /**
   * Hold a takeover we wrote, unless its epoch is not above {@code minEpoch} (an earlier attempt
   * may have used a smaller one) or its deadline has already passed.
   */
  private boolean acquired(Written written, long minEpoch) {
    if (written.record().epoch() <= minEpoch
        || ticker.read() - (written.sentNanos() + renewalDeadlineNanos) >= 0) {
      return false;
    }
    epoch = written.record().epoch();
    hold(written);
    held = true;
    logger.info("Took the primary lease at epoch {}", epoch);
    return true;
  }

  private void hold(Written written) {
    heldRecord = written.record();
    heldVersion = written.version();
    deadlineNanos = written.sentNanos() + renewalDeadlineNanos;
  }

  /** Create if {@code expectedVersion} is null, else update, and find out if it landed. */
  private Optional<Written> write(LeaseRecord record, String expectedVersion) throws IOException {
    long sentNanos = ticker.read();
    // A resend of a pending write keeps the first send time
    if (pendingRecord == null || pendingRecord.sequence() != record.sequence()) {
      pendingRecord = record;
      pendingSentNanos = sentNanos;
    }
    Optional<String> version =
        expectedVersion == null ? store.create(record) : store.update(record, expectedVersion);
    if (version.isPresent()) {
      pendingRecord = null;
      return Optional.of(new Written(record, version.get(), sentNanos));
    }
    // Rejected, but an earlier attempt may have landed
    return findPending(store.read());
  }

  /** The stored record, if it is our pending write. */
  private Optional<Written> findPending(Optional<VersionedRecord> current) {
    if (pendingRecord == null || current.isEmpty()) {
      return Optional.empty();
    }
    LeaseRecord stored = current.get().record();
    boolean ours = token.equals(stored.token()) && stored.sequence() == pendingRecord.sequence();
    if (ours || stored.sequence() >= pendingRecord.sequence()) {
      // Settled: it landed, or another record took its place
      pendingRecord = null;
    }
    return ours
        ? Optional.of(new Written(stored, current.get().version(), pendingSentNanos))
        : Optional.empty();
  }

  @Override
  public synchronized boolean renew() throws IOException {
    if (!isHeld()) {
      return lose();
    }
    Optional<Written> written = write(newRecord(epoch, heldRecord.sequence() + 1), heldVersion);
    if (written.isEmpty()) {
      return lose();
    }
    hold(written.get());
    return isHeld() || lose();
  }

  private LeaseRecord newRecord(long recordEpoch, long sequence) {
    return new LeaseRecord(self, recordEpoch, sequence, System.currentTimeMillis(), token);
  }

  private boolean lose() {
    // A lost lease is never taken back through a renewal that landed late
    pendingRecord = null;
    if (held) {
      held = false;
      logger.warn("Lost the primary lease at epoch {}", epoch);
    }
    return false;
  }

  @Override
  public synchronized void release() throws IOException {
    if (!held) {
      return;
    }
    held = false;
    try {
      if (writeFree(heldRecord, heldVersion)) {
        return;
      }
      // Our last write may have landed with its response lost
      Optional<Written> landed = findPending(store.read());
      if (landed.isEmpty() || !writeFree(landed.get().record(), landed.get().version())) {
        logger.warn("Primary lease changed before release, leaving it as is");
      }
    } finally {
      // A released lease is never taken back through a write that landed late
      pendingRecord = null;
    }
  }

  /** Write a free lease over {@code last}, if it is still the stored record. */
  private boolean writeFree(LeaseRecord last, String version) throws IOException {
    LeaseRecord free =
        LeaseRecord.freeLease(epoch, last.sequence() + 1, System.currentTimeMillis());
    if (store.update(free, version).isEmpty()) {
      return false;
    }
    logger.info("Released the primary lease at epoch {}", epoch);
    return true;
  }

  @Override
  public boolean isHeld() {
    return held && ticker.read() - deadlineNanos < 0;
  }

  @Override
  public long getEpoch() {
    return epoch;
  }
}
