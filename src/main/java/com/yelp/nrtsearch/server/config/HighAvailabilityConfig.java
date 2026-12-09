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
package com.yelp.nrtsearch.server.config;

import java.util.Objects;

/**
 * Config for high availability indexing. When enabled, several Primary-capable processes run per
 * service and a lease decides which one acts as Primary.
 *
 * <p>Timing rules, enforced at construction:
 *
 * <ul>
 *   <li>{@code leaseRenewalDeadlineMs >= 2 * leaseRenewalIntervalMs}, so the holder gets at least
 *       two renewal attempts before its deadline and one slow renewal can't cause a false failover.
 *   <li>{@code leaseRenewalDeadlineMs + clockMarginMs < leaseDurationMs}. The holder stops writing
 *       at its renewal deadline, and a candidate only takes the lease after seeing it unchanged for
 *       the lease duration, so the old holder has always stopped before a new one starts.
 * </ul>
 *
 * <p>These checks run whenever the config is loaded.
 */
public class HighAvailabilityConfig {
  public static final String CONFIG_PREFIX = "highAvailability.";
  public static final String DEFAULT_LEASE_STORE = "S3";
  public static final long DEFAULT_LEASE_RENEWAL_INTERVAL_MS = 10_000;
  public static final long DEFAULT_LEASE_RENEWAL_DEADLINE_MS = 30_000;
  public static final long DEFAULT_LEASE_DURATION_MS = 45_000;
  public static final long DEFAULT_CLOCK_MARGIN_MS = 5_000;
  public static final long DEFAULT_CANDIDATE_POLL_INTERVAL_MS = 5_000;

  private final boolean enabled;
  private final String leaseStore;
  private final long leaseRenewalIntervalMs;
  private final long leaseRenewalDeadlineMs;
  private final long leaseDurationMs;
  private final long clockMarginMs;
  private final long candidatePollIntervalMs;

  /**
   * Create instance from provided configuration reader.
   *
   * @param configReader config reader
   * @return class instance
   */
  public static HighAvailabilityConfig fromConfig(YamlConfigReader configReader) {
    Objects.requireNonNull(configReader);
    return new HighAvailabilityConfig(
        configReader.getBoolean(CONFIG_PREFIX + "enabled", false),
        configReader.getString(CONFIG_PREFIX + "leaseStore", DEFAULT_LEASE_STORE),
        configReader.getLong(
            CONFIG_PREFIX + "leaseRenewalIntervalMs", DEFAULT_LEASE_RENEWAL_INTERVAL_MS),
        configReader.getLong(
            CONFIG_PREFIX + "leaseRenewalDeadlineMs", DEFAULT_LEASE_RENEWAL_DEADLINE_MS),
        configReader.getLong(CONFIG_PREFIX + "leaseDurationMs", DEFAULT_LEASE_DURATION_MS),
        configReader.getLong(CONFIG_PREFIX + "clockMarginMs", DEFAULT_CLOCK_MARGIN_MS),
        configReader.getLong(
            CONFIG_PREFIX + "candidatePollIntervalMs", DEFAULT_CANDIDATE_POLL_INTERVAL_MS));
  }

  /**
   * Constructor.
   *
   * @param enabled if high availability indexing is enabled
   * @param leaseStore name of the registered lease store to use
   * @param leaseRenewalIntervalMs how often the holder renews the lease
   * @param leaseRenewalDeadlineMs how long the holder may keep writing without a successful
   *     renewal, counted from when the renewal was sent
   * @param leaseDurationMs how long a candidate must see the lease unchanged before taking it
   * @param clockMarginMs safety margin between the renewal deadline and the lease duration. It
   *     covers monotonic clock-rate drift between hosts, how late a candidate polls, and process
   *     pauses (for example GC). It is not for wall-clock skew: no wall clocks are compared
   * @param candidatePollIntervalMs how often a candidate checks whether it can take the lease
   * @throws IllegalArgumentException if any value is out of range or the timing rule is broken
   */
  public HighAvailabilityConfig(
      boolean enabled,
      String leaseStore,
      long leaseRenewalIntervalMs,
      long leaseRenewalDeadlineMs,
      long leaseDurationMs,
      long clockMarginMs,
      long candidatePollIntervalMs) {
    if (leaseStore == null || leaseStore.isEmpty()) {
      throw new IllegalArgumentException("leaseStore must be non-empty");
    }
    requirePositive("leaseRenewalIntervalMs", leaseRenewalIntervalMs);
    requirePositive("leaseRenewalDeadlineMs", leaseRenewalDeadlineMs);
    requirePositive("leaseDurationMs", leaseDurationMs);
    requirePositive("candidatePollIntervalMs", candidatePollIntervalMs);
    if (clockMarginMs < 0) {
      throw new IllegalArgumentException(
          "clockMarginMs must be non-negative, got: " + clockMarginMs);
    }
    // Both rules are written so they can't overflow: deadline / 2 < interval is exactly
    // deadline < 2 * interval for positive longs, and duration - deadline is never negative here
    if (leaseRenewalDeadlineMs / 2 < leaseRenewalIntervalMs) {
      throw new IllegalArgumentException(
          String.format(
              "leaseRenewalDeadlineMs (%d) must be at least twice leaseRenewalIntervalMs (%d)",
              leaseRenewalDeadlineMs, leaseRenewalIntervalMs));
    }
    if (clockMarginMs >= leaseDurationMs - leaseRenewalDeadlineMs) {
      throw new IllegalArgumentException(
          String.format(
              "leaseRenewalDeadlineMs (%d) + clockMarginMs (%d) must be less than"
                  + " leaseDurationMs (%d)",
              leaseRenewalDeadlineMs, clockMarginMs, leaseDurationMs));
    }
    this.enabled = enabled;
    this.leaseStore = leaseStore;
    this.leaseRenewalIntervalMs = leaseRenewalIntervalMs;
    this.leaseRenewalDeadlineMs = leaseRenewalDeadlineMs;
    this.leaseDurationMs = leaseDurationMs;
    this.clockMarginMs = clockMarginMs;
    this.candidatePollIntervalMs = candidatePollIntervalMs;
  }

  private static void requirePositive(String name, long value) {
    if (value <= 0) {
      throw new IllegalArgumentException(name + " must be positive, got: " + value);
    }
  }

  /**
   * @return if high availability indexing is enabled
   */
  public boolean isEnabled() {
    return enabled;
  }

  /**
   * @return name of the registered lease store to use
   */
  public String getLeaseStore() {
    return leaseStore;
  }

  /**
   * @return how often the holder renews the lease, in ms
   */
  public long getLeaseRenewalIntervalMs() {
    return leaseRenewalIntervalMs;
  }

  /**
   * @return how long the holder may keep writing without a successful renewal, in ms
   */
  public long getLeaseRenewalDeadlineMs() {
    return leaseRenewalDeadlineMs;
  }

  /**
   * @return how long a candidate must see the lease unchanged before taking it, in ms
   */
  public long getLeaseDurationMs() {
    return leaseDurationMs;
  }

  /**
   * @return safety margin between the renewal deadline and the lease duration, in ms; covers
   *     clock-rate drift, poll lag and process pauses, not wall-clock skew
   */
  public long getClockMarginMs() {
    return clockMarginMs;
  }

  /**
   * @return how often a candidate checks whether it can take the lease, in ms
   */
  public long getCandidatePollIntervalMs() {
    return candidatePollIntervalMs;
  }
}
