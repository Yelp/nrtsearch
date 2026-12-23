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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.base.Ticker;
import com.yelp.nrtsearch.server.config.HighAvailabilityConfig;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.Before;
import org.junit.Test;

public class LeaseElectorTest {
  private static final long RENEWAL_INTERVAL_MS = 1000;
  private static final long POLL_INTERVAL_MS = 700;
  private static final HighAvailabilityConfig CONFIG =
      new HighAvailabilityConfig(
          true, "S3", RENEWAL_INTERVAL_MS, 3000, 5000, 1000, POLL_INTERVAL_MS);

  private final PrimaryLease lease = mock(PrimaryLease.class);
  private final LeaseElector.Listener listener = mock(LeaseElector.Listener.class);
  private final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
  private final List<Runnable> scheduled = new ArrayList<>();
  private boolean healthy = true;
  private long minEpoch = 7;
  private final Ticker ticker = mock(Ticker.class);
  private LeaseElector elector;

  @Before
  public void setup() {
    doAnswer(
            invocation -> {
              scheduled.add(invocation.getArgument(0));
              return mock(ScheduledFuture.class);
            })
        .when(executor)
        .schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
    elector =
        new LeaseElector(lease, CONFIG, () -> minEpoch, () -> healthy, listener, executor, ticker);
    elector.start();
  }

  private void runNext() {
    scheduled.remove(0).run();
  }

  private void verifyScheduled(int times, long delayMs) {
    verify(executor, times(times))
        .schedule(any(Runnable.class), eq(delayMs), eq(TimeUnit.MILLISECONDS));
  }

  private void acquire() throws IOException {
    doReturn(true).when(lease).tryAcquire(minEpoch);
    when(lease.getEpoch()).thenReturn(8L);
    when(lease.isHeld()).thenReturn(true);
    runNext();
  }

  @Test
  public void testStartTwiceRunsOneLoop() {
    elector.start();
    assertEquals(1, scheduled.size());
  }

  @Test
  public void testCandidatePollsUntilItTakesLease() throws IOException {
    when(lease.tryAcquire(anyLong())).thenReturn(false);
    runNext();
    verifyScheduled(1, POLL_INTERVAL_MS);
    // minEpoch is read on each try
    minEpoch = 9;
    acquire();
    verify(listener).onAcquired(8);
    verifyScheduled(1, RENEWAL_INTERVAL_MS);
  }

  @Test
  public void testAcquiredFailureGivesUpLease() throws IOException {
    doThrow(new IllegalStateException("promotion failed")).when(listener).onAcquired(8);
    acquire();
    verify(lease).release();
    verify(listener).onLost();
    assertTrue(scheduled.isEmpty());
  }

  @Test
  public void testCloseDuringTakeoverReleasesLease() throws IOException {
    doAnswer(
            invocation -> {
              elector.close();
              return true;
            })
        .when(lease)
        .tryAcquire(7);
    runNext();
    verify(listener, never()).onAcquired(anyLong());
    verify(lease).release();
  }

  @Test
  public void testHolderRenews() throws IOException {
    acquire();
    when(lease.renew()).thenReturn(true);
    runNext();
    verify(lease).renew();
    verifyScheduled(2, RENEWAL_INTERVAL_MS);
  }

  @Test
  public void testLossStopsElector() throws IOException {
    // Race case 7: a rejected renewal
    acquire();
    when(lease.renew()).thenReturn(false);
    when(lease.isHeld()).thenReturn(false);
    doThrow(new IllegalStateException("handler failed")).when(listener).onLost();
    runNext();
    verify(listener).onLost();
    verify(executor).shutdown();
    assertTrue(scheduled.isEmpty());
  }

  @Test
  public void testUnhealthyHolderLetsLeaseExpire() throws IOException {
    // Race case 10: a stuck holder doesn't renew, so the lease expires
    acquire();
    healthy = false;
    runNext();
    verifyScheduled(2, RENEWAL_INTERVAL_MS);
    when(lease.isHeld()).thenReturn(false);
    runNext();
    verify(lease, never()).renew();
    verify(listener).onLost();
  }

  @Test
  public void testStoreErrorsKeepElectorRunning() throws IOException {
    // Race cases 2 and 14: store errors don't stop the loop; the holder stops at its deadline
    when(lease.tryAcquire(7)).thenThrow(new IOException("store unavailable"));
    runNext();
    verifyScheduled(1, POLL_INTERVAL_MS);
    acquire();
    // A renewal that takes 250ms, then fails
    when(lease.renew()).thenThrow(new IOException("store unavailable"));
    when(ticker.read()).thenReturn(0L, TimeUnit.MILLISECONDS.toNanos(250));
    runNext();
    verify(listener, never()).onLost();
    // Retried half an interval after it started
    verifyScheduled(1, RENEWAL_INTERVAL_MS / 2 - 250);
    when(lease.isHeld()).thenReturn(false);
    runNext();
    verify(listener).onLost();
  }

  @Test
  public void testErrorStopsElector() throws IOException {
    when(lease.tryAcquire(7)).thenThrow(new AssertionError("fatal"));
    assertThrows(AssertionError.class, this::runNext);
    verify(listener).onLost();
    assertTrue(scheduled.isEmpty());
  }

  @Test
  public void testClose() throws IOException {
    elector.close();
    verify(executor).shutdownNow();
    runNext();
    verify(lease, never()).tryAcquire(anyLong());
    elector.start();
    assertTrue(scheduled.isEmpty());
  }
}
