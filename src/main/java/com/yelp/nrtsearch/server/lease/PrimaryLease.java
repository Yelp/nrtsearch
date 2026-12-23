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
 * Lease that decides which Primary-capable process of a service acts as Primary. At most one
 * process holds the lease at a time. Every takeover increases the lease epoch, and the new Primary
 * uses the epoch as its PrimaryGen. This interface is the contract every lease store must follow.
 *
 * <p>Rules:
 *
 * <ul>
 *   <li><b>Conditional updates.</b> Every write, including {@link #release()}, is conditional on
 *       the lease being unchanged since this process last read or wrote it.
 *   <li><b>Expiry.</b> A lease has expired when this process has seen the same record, unchanged,
 *       for {@code leaseDurationMs} on its own monotonic clock. Clocks of different hosts are never
 *       compared. So {@link #tryAcquire(long)} keeps state across calls, and its first call on a
 *       live (held, unexpired) record never succeeds: it only starts the wait.
 *   <li><b>No takeover of a live lease.</b> A lease is taken only once it is free (given up) or has
 *       expired. A record with this process's own holder id is no exception: holder ids aren't
 *       guaranteed unique per process, so a restarted holder waits for expiry like any candidate.
 *       Only a takeover this process wrote itself, found stored after its response was lost, is
 *       held without waiting, and only if its epoch is still greater than {@code minEpoch}.
 *   <li><b>Epochs.</b> A takeover writes epoch {@code max(stored epoch, minEpoch) + 1}, so the
 *       epoch only grows.
 *   <li><b>Local deadline.</b> {@link #isHeld()} turns false at the renewal deadline, measured on
 *       the monotonic clock from when the last successful renewal (or the takeover) was
 *       <em>sent</em>. For a write whose response was lost, that is its first send.
 *   <li><b>Loss is final.</b> Once the lease is lost, {@link #isHeld()} and {@link #renew()} keep
 *       returning false until a new {@link #tryAcquire(long)} succeeds.
 * </ul>
 */
public interface PrimaryLease {

  /**
   * Read the current lease state from the store. Any process may call this, for example to look up
   * the current holder.
   *
   * @return the current lease record, or empty if the lease has not been created yet
   * @throws IOException on store errors
   */
  Optional<LeaseRecord> read() throws IOException;

  /**
   * Try to take the lease. Succeeds only if the lease is free, or has expired as defined above. A
   * missing lease counts as expired only after the same wait, since it may have been deleted while
   * held; it is then created and taken in the same call. On success the new epoch is {@code
   * max(stored epoch, minEpoch) + 1}, or {@code minEpoch + 1} for a new lease.
   *
   * @param minEpoch the new epoch must be greater than this value, for example the PrimaryGen
   *     already stored in the remote backend
   * @return true if this process now holds the lease; true without a store call if it already does,
   *     as {@code minEpoch} only applies to a takeover
   * @throws IOException on store errors
   */
  boolean tryAcquire(long minEpoch) throws IOException;

  /**
   * Renew the lease with a conditional write. Returns false if the lease is lost: the local
   * deadline passed, or the store rejected the update because someone else changed the lease. Once
   * it has returned false, it keeps returning false without writing.
   *
   * @return true if this process still holds the lease
   * @throws IOException on store errors; the lease stays held until its local deadline
   */
  boolean renew() throws IOException;

  /**
   * Give up the lease so a candidate can take it without waiting for expiry. {@link #isHeld()}
   * turns false first; then the lease is marked free with a conditional write, so a lease that
   * someone else has already taken is left untouched. Does nothing if the lease isn't held.
   *
   * @throws IOException on store errors; the lease is still given up locally and will expire
   */
  void release() throws IOException;

  /**
   * Local lease check. Makes no remote call, so it is cheap enough to run before every write.
   *
   * @return true if this process holds the lease and its renewal deadline hasn't passed
   */
  boolean isHeld();

  /**
   * @return the epoch from this process's most recent successful {@link #tryAcquire(long)}, or 0 if
   *     it has never held the lease
   */
  long getEpoch();
}
