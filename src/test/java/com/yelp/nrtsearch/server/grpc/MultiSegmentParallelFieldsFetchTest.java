/*
 * Copyright 2020 Yelp Inc.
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
package com.yelp.nrtsearch.server.grpc;

import static org.junit.Assert.assertEquals;

import com.google.protobuf.BoolValue;
import com.google.protobuf.Int32Value;
import com.yelp.nrtsearch.server.index.IndexState;
import io.grpc.testing.GrpcCleanupRule;
import java.io.IOException;
import org.junit.ClassRule;
import org.junit.Test;

public class MultiSegmentParallelFieldsFetchTest extends MultiSegmentTest {
  @ClassRule public static final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();

  @Override
  public String getExtraConfig() {
    // fetch maxThreads is the parallel fetch maxParallelism
    return String.join("\n", "threadPoolConfiguration:", "  fetch:", "    maxThreads: 8");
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
        getGlobalState().getIndexOrThrow("test_index").getParallelFetchConfig();
    assertEquals(8, config.maxParallelism());
    assertEquals(true, config.parallelFetchByField());
    assertEquals(1, config.parallelFetchChunkSize());
  }
}
