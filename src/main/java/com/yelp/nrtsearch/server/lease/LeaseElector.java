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
import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs a {@link PrimaryLease} on a background thread. As a candidate it tries to take the lease
 * every {@code candidatePollIntervalMs}. As holder it renews every {@code leaseRenewalIntervalMs},
 * but only while {@code healthy} returns true, so a stuck holder lets the lease expire, and retries
 * after half an interval if a renewal fails. Once the lease is lost, {@link
 * Listener#onAcquired(long)} throws, or the loop hits an {@link Error}, the elector stops for good
 * and calls {@link Listener#onLost()} once; the process is expected to restart. A loss is noticed
 * on the next run, so {@code onLost} can come up to one interval after the deadline.
 */
public class LeaseElector implements Closeable {
  private static final Logger logger = LoggerFactory.getLogger(LeaseElector.class);

  /** Called on the elector thread. */
  public interface Listener {
    /**
     * This process now holds the lease. Must return quickly: the next renewal waits for it, so long
     * work such as promotion belongs on another thread.
     *
     * @param epoch lease epoch, to use as PrimaryGen
     */
    void onAcquired(long epoch);

    /**
     * This process lost the lease, or the elector failed. Called once, after which the elector
     * stops. Not called after {@link LeaseElector#close()}.
     */
    void onLost();
  }

  private final PrimaryLease lease;
  private final LongSupplier minEpoch;
  private final BooleanSupplier healthy;
  private final Listener listener;
  private final long renewalIntervalMs;
  private final long candidatePollIntervalMs;
  private final ScheduledExecutorService executor;
  private final Ticker ticker;
  private boolean holding;
  private boolean started;
  private volatile boolean stopped;

  /**
   * Constructor.
   *
   * @param lease lease to run
   * @param config high availability config, for the intervals
   * @param minEpoch the epoch this process takes must be greater than this; read on each try
   * @param healthy whether the holder is healthy enough to keep the lease
   * @param listener notified when the lease is taken or lost
   */
  public LeaseElector(
      PrimaryLease lease,
      HighAvailabilityConfig config,
      LongSupplier minEpoch,
      BooleanSupplier healthy,
      Listener listener) {
    this(
        lease,
        config,
        minEpoch,
        healthy,
        listener,
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "lease-elector");
              t.setDaemon(true);
              return t;
            }),
        Ticker.systemTicker());
  }

  LeaseElector(
      PrimaryLease lease,
      HighAvailabilityConfig config,
      LongSupplier minEpoch,
      BooleanSupplier healthy,
      Listener listener,
      ScheduledExecutorService executor,
      Ticker ticker) {
    this.lease = lease;
    this.minEpoch = minEpoch;
    this.healthy = healthy;
    this.listener = listener;
    this.renewalIntervalMs = config.getLeaseRenewalIntervalMs();
    this.candidatePollIntervalMs = config.getCandidatePollIntervalMs();
    this.executor = executor;
    this.ticker = ticker;
  }

  /** Start trying to take the lease. Later calls, and calls after {@link #close()}, do nothing. */
  public synchronized void start() {
    if (!started && !stopped) {
      started = true;
      executor.schedule(this::runOnce, 0, TimeUnit.MILLISECONDS);
    }
  }

  private void runOnce() {
    try {
      step();
    } catch (Error e) {
      // Would otherwise end the schedule silently
      stop("Lease elector failed, stopping it");
      throw e;
    }
  }

  private void step() {
    if (stopped) {
      return;
    }
    long startNanos = ticker.read();
    boolean renewFailed = false;
    try {
      if (!holding) {
        if (lease.tryAcquire(minEpoch.getAsLong())) {
          holding = true;
          if (stopped) {
            // Closed during the takeover, so give the lease up instead of starting as primary
            releaseLease();
            return;
          }
          if (!notifyAcquired()) {
            return;
          }
        }
      } else if (healthy.getAsBoolean()) {
        // False means the lease is lost, which the isHeld check below handles
        renewFailed = !lease.renew();
      }
    } catch (IOException | RuntimeException e) {
      renewFailed = holding;
      logger.warn("Primary lease {} failed", holding ? "renewal" : "acquire", e);
    }
    // Covers a rejected renewal, a deadline passed on store errors, and an unhealthy holder
    if (holding && !lease.isHeld()) {
      stop("Lost the primary lease, stopping the lease elector");
      return;
    }
    if (!stopped) {
      // Timed from the start of this run, so a slow store call doesn't push the next one late
      long delayMs = holding ? renewalIntervalMs : candidatePollIntervalMs;
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(ticker.read() - startNanos);
      executor.schedule(
          this::runOnce,
          Math.max(0, (renewFailed ? delayMs / 2 : delayMs) - elapsedMs),
          TimeUnit.MILLISECONDS);
    }
  }

  /** Call {@link Listener#onAcquired(long)}. If it throws, give up the lease and stop. */
  private boolean notifyAcquired() {
    try {
      listener.onAcquired(lease.getEpoch());
      return true;
    } catch (RuntimeException e) {
      logger.error("Failed to start as primary, giving up the lease", e);
    }
    releaseLease();
    stop("Stopping the lease elector");
    return false;
  }

  private void releaseLease() {
    try {
      lease.release();
    } catch (IOException | RuntimeException e) {
      logger.warn("Failed to release the primary lease", e);
    }
  }

  private void stop(String message) {
    if (!stopped) {
      stopped = true;
      executor.shutdown();
      logger.warn(message);
      try {
        listener.onLost();
      } catch (RuntimeException e) {
        logger.error("Primary lease loss handler failed", e);
      }
    }
  }

  /** Stop the elector. The lease is not released; that is part of a planned handoff. */
  @Override
  public void close() {
    stopped = true;
    executor.shutdownNow();
  }
}
