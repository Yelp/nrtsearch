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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import org.junit.Test;

public class HighAvailabilityConfigTest {
  private static HighAvailabilityConfig getConfig(String... lines) {
    String file = String.join("\n", lines);
    return HighAvailabilityConfig.fromConfig(
        new YamlConfigReader(new ByteArrayInputStream(file.getBytes())));
  }

  /** HA is left disabled, so these also show the checks run with HA off. */
  private static void assertInvalid(String message, String... lines) {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> getConfig(lines));
    assertTrue(e.getMessage(), e.getMessage().contains(message));
  }

  private static String[] timings(long interval, long deadline, long duration, long margin) {
    return new String[] {
      "highAvailability:",
      "  leaseRenewalIntervalMs: " + interval,
      "  leaseRenewalDeadlineMs: " + deadline,
      "  leaseDurationMs: " + duration,
      "  clockMarginMs: " + margin,
      "  candidatePollIntervalMs: 100"
    };
  }

  @Test
  public void testDefaults() {
    HighAvailabilityConfig config = getConfig("nodeName: \"server_foo\"");
    assertFalse(config.isEnabled());
    assertEquals("S3", config.getLeaseStore());
    assertEquals(10_000, config.getLeaseRenewalIntervalMs());
    assertEquals(30_000, config.getLeaseRenewalDeadlineMs());
    assertEquals(45_000, config.getLeaseDurationMs());
    assertEquals(5_000, config.getClockMarginMs());
    assertEquals(5_000, config.getCandidatePollIntervalMs());
  }

  @Test
  public void testAllValuesSet() {
    HighAvailabilityConfig config =
        getConfig(
            "highAvailability:",
            "  enabled: true",
            "  leaseStore: CUSTOM",
            "  leaseRenewalIntervalMs: 1000",
            "  leaseRenewalDeadlineMs: 3000",
            "  leaseDurationMs: 5000",
            "  clockMarginMs: 500",
            "  candidatePollIntervalMs: 700");
    assertTrue(config.isEnabled());
    assertEquals("CUSTOM", config.getLeaseStore());
    assertEquals(1000, config.getLeaseRenewalIntervalMs());
    assertEquals(3000, config.getLeaseRenewalDeadlineMs());
    assertEquals(5000, config.getLeaseDurationMs());
    assertEquals(500, config.getClockMarginMs());
    assertEquals(700, config.getCandidatePollIntervalMs());
  }

  @Test
  public void testDeadlineAtLeastTwiceInterval() {
    assertEquals(2000, getConfig(timings(1000, 2000, 5000, 0)).getLeaseRenewalDeadlineMs());
    assertInvalid(
        "leaseRenewalDeadlineMs (1999) must be at least twice leaseRenewalIntervalMs (1000)",
        timings(1000, 1999, 5000, 0));
  }

  @Test
  public void testDeadlinePlusMarginLessThanDuration() {
    assertEquals(1999, getConfig(timings(1000, 3000, 5000, 1999)).getClockMarginMs());
    assertInvalid("must be less than leaseDurationMs (5000)", timings(1000, 3000, 5000, 2000));
  }

  @Test
  public void testTimingRulesDoNotOverflow() {
    // 2 * interval and deadline + margin would wrap to negative and pass a naive check
    assertInvalid(
        "must be at least twice", timings(Long.MAX_VALUE, Long.MAX_VALUE - 1, Long.MAX_VALUE, 0));
    assertInvalid("must be less than leaseDurationMs", timings(1000, Long.MAX_VALUE, 5000, 1));
  }

  @Test
  public void testPollIntervalBelowHalfDeadline() {
    assertEquals(
        14_999,
        getConfig("highAvailability:", "  candidatePollIntervalMs: 14999")
            .getCandidatePollIntervalMs());
    assertInvalid(
        "candidatePollIntervalMs (15000) must be less than half of leaseRenewalDeadlineMs (30000)",
        "highAvailability:",
        "  candidatePollIntervalMs: 15000");
  }

  @Test
  public void testNonPositiveValues() {
    assertInvalid("leaseRenewalIntervalMs must be positive", timings(0, 3000, 5000, 0));
    assertInvalid("leaseRenewalDeadlineMs must be positive", timings(1000, 0, 5000, 0));
    assertInvalid("leaseRenewalDeadlineMs must be positive", timings(1000, -1, 5000, 0));
    assertInvalid("leaseDurationMs must be positive", timings(1000, 3000, -1, 0));
    assertInvalid("clockMarginMs must be non-negative", timings(1000, 3000, 5000, -1));
    assertInvalid(
        "candidatePollIntervalMs must be positive",
        "highAvailability:",
        "  candidatePollIntervalMs: 0");
  }

  @Test
  public void testEmptyLeaseStore() {
    assertInvalid("leaseStore must be non-empty", "highAvailability:", "  leaseStore: \"\"");
  }
}
