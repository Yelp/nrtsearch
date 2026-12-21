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
package com.yelp.nrtsearch.server.index;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.TimeUnit;
import org.junit.Test;

public class KeepAliveTest {
  private static final long JOIN_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(5);

  private static ShardState mockNonReplicaShard() {
    ShardState shardState = mock(ShardState.class);
    when(shardState.isReplica()).thenReturn(false);
    return shardState;
  }

  @Test
  public void testExitsWhenInterrupted() throws InterruptedException {
    ShardState.KeepAlive keepAlive =
        new ShardState.KeepAlive(mockNonReplicaShard(), (int) TimeUnit.MINUTES.toMillis(1));
    Thread thread = new Thread(keepAlive, "KeepAliveTest");
    thread.start();
    try {
      thread.interrupt();
      thread.join(JOIN_TIMEOUT_MS);
      assertFalse("KeepAlive thread should exit after interrupt", thread.isAlive());
    } finally {
      keepAlive.close();
      thread.join(JOIN_TIMEOUT_MS);
    }
  }

  @Test
  public void testExitsWhenClosed() throws InterruptedException {
    ShardState.KeepAlive keepAlive = new ShardState.KeepAlive(mockNonReplicaShard(), 10);
    Thread thread = new Thread(keepAlive, "KeepAliveTest");
    thread.start();
    try {
      Thread.sleep(50);
      assertTrue(thread.isAlive());
      keepAlive.close();
      thread.join(JOIN_TIMEOUT_MS);
      assertFalse("KeepAlive thread should exit after close", thread.isAlive());
    } finally {
      keepAlive.close();
      thread.join(JOIN_TIMEOUT_MS);
    }
  }
}
