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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.base.Ticker;
import com.yelp.nrtsearch.server.config.HighAvailabilityConfig;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import org.junit.Before;
import org.junit.Test;

/** Lease rules and race cases, with processes sharing one {@link InMemoryLeaseStore}. */
public class StoreBackedLeaseTest {
  private static final long DEADLINE_MS = 3000;
  private static final long DURATION_MS = 5000;
  private static final HighAvailabilityConfig CONFIG =
      new HighAvailabilityConfig(true, "S3", 1000, DEADLINE_MS, DURATION_MS, 1000, 500);

  /** {@link Ticker} that only moves when told to. */
  static class FakeTicker extends Ticker {
    private long nanos;

    @Override
    public long read() {
      return nanos;
    }

    void advanceMs(long ms) {
      nanos += TimeUnit.MILLISECONDS.toNanos(ms);
    }
  }

  private final InMemoryLeaseStore store = new InMemoryLeaseStore();
  private final FakeTicker ticker = new FakeTicker();

  @Before
  public void setup() throws IOException {
    // Most tests start from a free lease, which is taken at once; a missing one waits first
    store.create(LeaseRecord.freeLease(0, 0, 0));
  }

  private StoreBackedLease lease(String id) {
    return lease(id, ticker);
  }

  private StoreBackedLease lease(String id, Ticker processTicker) {
    return new StoreBackedLease(
        store, new LeaseHolder(id, "host-" + id, 1, 2), CONFIG, processTicker);
  }

  @Test
  public void testFreeLeaseTakenAboveMinEpoch() throws IOException {
    StoreBackedLease a = lease("a");
    assertTrue(a.tryAcquire(7));
    assertTrue(a.isHeld());
    assertEquals(8, a.getEpoch());
    assertEquals("a", store.stored().holder().id());
  }

  @Test
  public void testMissingLeaseCreatedAfterExpiry() throws IOException {
    store.delete();
    StoreBackedLease a = lease("a");
    assertFalse(a.tryAcquire(7));
    ticker.advanceMs(DURATION_MS - 1);
    assertFalse(a.tryAcquire(7));
    ticker.advanceMs(1);
    assertTrue(a.tryAcquire(7));
    assertEquals(8, a.getEpoch());
  }

  @Test
  public void testLeaseDeletedWhileHeld() throws IOException {
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    StoreBackedLease b = lease("b");
    b.tryAcquire(0);
    store.delete();
    // b waits as for any live record, while a finds out on its next renewal
    assertFalse(b.tryAcquire(0));
    ticker.advanceMs(1000);
    assertFalse(a.renew());
    assertFalse(b.tryAcquire(0));
    ticker.advanceMs(DURATION_MS - 1000);
    assertTrue(b.tryAcquire(0));
  }

  @Test
  public void testLiveLeaseTakenOnlyAfterExpiry() throws IOException {
    // Race case 1: the holder crashes and stops renewing
    lease("a").tryAcquire(0);
    StoreBackedLease b = lease("b");
    assertFalse(b.tryAcquire(0));
    ticker.advanceMs(DURATION_MS - 1);
    assertFalse(b.tryAcquire(0));
    ticker.advanceMs(1);
    assertTrue(b.tryAcquire(10));
    assertEquals(11, b.getEpoch());
  }

  @Test
  public void testSameIdWaitsForExpiry() throws IOException {
    // Race cases 8 and 15: a restarted holder, or a second process with the same id
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    StoreBackedLease sameId = lease("a");
    for (int i = 0; i < 3; i++) {
      assertFalse(sameId.tryAcquire(0));
      ticker.advanceMs(2000);
      assertTrue(a.renew());
    }
    assertFalse(sameId.tryAcquire(0));
    ticker.advanceMs(DURATION_MS);
    assertTrue(sameId.tryAcquire(0));
    assertEquals(2, sameId.getEpoch());
  }

  @Test
  public void testCutOffHolderStopsBeforeTakeover() throws IOException {
    // Race cases 2 and 14: the holder can't reach the store
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    StoreBackedLease b = lease("b");
    b.tryAcquire(0);
    store.unavailable = true;
    ticker.advanceMs(1000);
    assertThrows(IOException.class, a::renew);
    assertTrue(a.isHeld());
    ticker.advanceMs(DEADLINE_MS - 1000);
    assertFalse(a.isHeld());
    store.unavailable = false;
    assertFalse(b.tryAcquire(0));
    ticker.advanceMs(DURATION_MS - DEADLINE_MS);
    assertTrue(b.tryAcquire(0));
  }

  @Test
  public void testPausedHolderFailsLocalCheck() throws IOException {
    // Race case 3: no store call is needed to know the lease is gone
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    ticker.advanceMs(DURATION_MS + 1);
    store.unavailable = true;
    assertFalse(a.isHeld());
    assertFalse(a.renew());
  }

  @Test
  public void testPausedHolderRenewalRejected() throws IOException {
    // Race case 7: the holder's clock barely moved, so only the store can tell it the lease is gone
    FakeTicker pausedTicker = new FakeTicker();
    StoreBackedLease a = lease("a", pausedTicker);
    a.tryAcquire(0);
    StoreBackedLease b = lease("b");
    b.tryAcquire(0);
    ticker.advanceMs(DURATION_MS);
    assertTrue(b.tryAcquire(0));

    pausedTicker.advanceMs(1000);
    assertFalse(a.renew());
    assertFalse(a.isHeld());
    int writes = store.writes();
    assertFalse(a.renew());
    assertEquals(writes, store.writes());
    assertEquals("b", store.stored().holder().id());
  }

  @Test
  public void testTwoCandidatesOneWins() throws IOException {
    // Race case 9: c writes between b's read and b's write
    lease("a").tryAcquire(0);
    StoreBackedLease b = lease("b");
    StoreBackedLease c = lease("c");
    b.tryAcquire(0);
    c.tryAcquire(0);
    ticker.advanceMs(DURATION_MS);
    store.beforeNextWrite = () -> assertTrue(c.tryAcquire(0));
    assertFalse(b.tryAcquire(0));
    assertTrue(c.isHeld());
    assertEquals("c", store.stored().holder().id());
  }

  @Test
  public void testSameIdFailedWriteOneHolder() throws IOException {
    // Race case 15: both write the same holder, epoch and sequence, and only one lands
    lease("x").tryAcquire(0);
    StoreBackedLease a1 = lease("a");
    StoreBackedLease a2 = lease("a");
    a1.tryAcquire(0);
    a2.tryAcquire(0);
    ticker.advanceMs(DURATION_MS);
    store.beforeNextWrite =
        () -> {
          assertTrue(a2.tryAcquire(0));
          store.failNextWrite = true;
        };
    assertThrows(IOException.class, () -> a1.tryAcquire(0));
    assertFalse(a1.tryAcquire(0));
    assertTrue(a2.isHeld());
  }

  @Test
  public void testLostTakeoverResponseRecovered() throws IOException {
    lease("a").tryAcquire(0);
    StoreBackedLease b = lease("b");
    b.tryAcquire(0);
    ticker.advanceMs(DURATION_MS);
    store.delayNextWrite = true;
    assertThrows(IOException.class, () -> b.tryAcquire(7));
    ticker.advanceMs(1000);
    // b still reads a's record, then the first takeover lands just before the resend
    store.beforeNextWrite = store::landDelayedWrite;
    assertTrue(b.tryAcquire(7));
    assertEquals(8, b.getEpoch());
    assertEquals(3, store.writes());
    // The deadline counts from the first send
    ticker.advanceMs(DEADLINE_MS - 1001);
    assertTrue(b.isHeld());
    ticker.advanceMs(1);
    assertFalse(b.isHeld());
  }

  @Test
  public void testLostTakeoverResponseFoundOnRead() throws IOException {
    StoreBackedLease a = lease("a");
    store.loseNextResponse = true;
    assertThrows(IOException.class, () -> a.tryAcquire(0));
    assertTrue(a.tryAcquire(0));
    assertEquals(1, a.getEpoch());
    assertEquals(2, store.writes());
  }

  @Test
  public void testDelayedTakeoverBelowNewMinEpochNotHeld() throws IOException {
    StoreBackedLease a = lease("a");
    store.delayNextWrite = true;
    assertThrows(IOException.class, () -> a.tryAcquire(0));
    // The epoch 1 create lands just before the resend at minEpoch 5, which it then rejects
    store.beforeNextWrite = store::landDelayedWrite;
    assertFalse(a.tryAcquire(5));
    assertFalse(a.isHeld());
  }

  @Test
  public void testAppliedButRejectedRenewalStillHeld() throws IOException {
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    ticker.advanceMs(1000);
    store.rejectNextResponse = true;
    assertTrue(a.renew());
    ticker.advanceMs(DEADLINE_MS - 1);
    assertTrue(a.isHeld());
    assertTrue(a.renew());
  }

  @Test
  public void testTwoLostRenewalsDeadlineFromFirstSend() throws IOException {
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    ticker.advanceMs(1000);
    store.failNextWrite = true;
    assertThrows(IOException.class, a::renew);
    ticker.advanceMs(1000);
    store.loseNextResponse = true;
    assertThrows(IOException.class, a::renew);
    ticker.advanceMs(500);
    assertTrue(a.renew());
    // Sent first at 1000, so held until 1000 + DEADLINE_MS
    ticker.advanceMs(DEADLINE_MS - 1501);
    assertTrue(a.isHeld());
    ticker.advanceMs(1);
    assertFalse(a.isHeld());
  }

  @Test
  public void testReleaseLetsCandidateTakeAtOnce() throws IOException {
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    StoreBackedLease b = lease("b");
    assertFalse(b.tryAcquire(0));
    a.release();
    assertFalse(a.isHeld());
    assertTrue(store.stored().isFree());
    assertTrue(b.tryAcquire(0));
    assertEquals(2, b.getEpoch());
  }

  @Test
  public void testReleaseAfterTakeoverLeavesLease() throws IOException {
    StoreBackedLease a = lease("a", new FakeTicker());
    a.tryAcquire(0);
    StoreBackedLease b = lease("b");
    b.tryAcquire(0);
    ticker.advanceMs(DURATION_MS);
    b.tryAcquire(0);
    a.release();
    assertEquals("b", store.stored().holder().id());
  }

  @Test
  public void testLostLeaseNotTakenBackFromLateRenewal() throws IOException {
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    ticker.advanceMs(1000);
    store.loseNextResponse = true;
    assertThrows(IOException.class, a::renew);
    // Past the takeover's deadline, but not the landed renewal's
    ticker.advanceMs(DEADLINE_MS - 1000);
    // The landed renewal is still live, but a lost lease is not taken back through it
    assertFalse(a.tryAcquire(0));
  }

  @Test
  public void testReleaseAfterLostRenewalResponse() throws IOException {
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    StoreBackedLease b = lease("b");
    assertFalse(b.tryAcquire(0));
    store.loseNextResponse = true;
    assertThrows(IOException.class, a::renew);
    a.release();
    assertTrue(store.stored().isFree());
    assertTrue(b.tryAcquire(0));
  }

  @Test
  public void testReleaseStoreError() throws IOException {
    StoreBackedLease a = lease("a");
    a.tryAcquire(0);
    store.loseNextResponse = true;
    assertThrows(IOException.class, a::renew);
    store.unavailable = true;
    assertThrows(IOException.class, a::release);
    assertFalse(a.isHeld());
    // Not taken back through the renewal that landed
    store.unavailable = false;
    assertFalse(a.tryAcquire(0));
  }
}
