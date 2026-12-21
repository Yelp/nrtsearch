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
package com.yelp.nrtsearch.server.handler;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.google.protobuf.BoolValue;
import com.google.protobuf.Int32Value;
import com.yelp.nrtsearch.server.grpc.IndexLiveSettings;
import com.yelp.nrtsearch.server.index.IndexState;
import java.io.IOException;
import org.junit.Test;

/** Run {@link RuntimeFieldMissingValueFetchTest} with parallel fetch by field. */
public class RuntimeFieldMissingValueParallelFieldsFetchTest
    extends RuntimeFieldMissingValueFetchTest {

  @Override
  public String getExtraConfig() {
    // fetch maxThreads is the parallel fetch maxParallelism
    return String.join("\n", "threadPoolConfiguration:", "  fetch:", "    maxThreads: 4");
  }

  @Override
  protected IndexLiveSettings getIndexLiveSettings() {
    return IndexLiveSettings.newBuilder()
        .setParallelFetchByField(BoolValue.of(true))
        .setParallelFetchChunkSize(Int32Value.of(1))
        .build();
  }

  @Test
  public void testParallelFetchConfig() throws IOException {
    IndexState.ParallelFetchConfig config =
        getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX).getParallelFetchConfig();
    assertTrue(config.maxParallelism() > 1);
    assertTrue(config.parallelFetchByField());
    assertEquals(1, config.parallelFetchChunkSize());
  }
}
