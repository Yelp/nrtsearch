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
package com.yelp.nrtsearch.server.grpc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.config.IndexStartConfig.IndexDataLocationType;
import com.yelp.nrtsearch.server.monitoring.NrtMetrics;
import io.grpc.testing.GrpcCleanupRule;
import java.io.IOException;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Replication where the primary uploads every refresh to S3 and replicas download refreshes from
 * S3, instead of copying them from the primary.
 */
public class S3RefreshReplicationTest {
  private static final String TEST_INDEX = "test_index";
  private static final String PRIMARY_CONFIG =
      String.join("\n", "s3RefreshUpload: true", "s3RefreshNotifyAfterUpload: true");
  private static final String REPLICA_CONFIG = "s3ReplicaRefreshDownload: true";

  @Rule public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  @After
  public void cleanup() {
    TestServer.cleanupServers();
  }

  @AfterClass
  public static void cleanupClass() {
    TestServer.cleanupAll();
  }

  @Test
  public void testRefreshReplicatesThroughS3() throws IOException {
    TestServer primary = startPrimary();
    TestServer replica = startReplica(primary);

    primary.addSimpleDocs(TEST_INDEX, 1, 2);
    primary.refresh(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 2);

    primary.addSimpleDocs(TEST_INDEX, 3, 4);
    primary.refresh(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 4);
  }

  /**
   * Regression test: ShardState.commit() refreshes through refreshIfNeeded, so it uploads and then
   * notifies, the same as a regular refresh. The replica must get the version exactly once.
   */
  @Test
  public void testCommitReplicatesThroughS3() throws Exception {
    TestServer primary = startPrimary();
    TestServer replica = startReplica(primary);

    primary.addSimpleDocs(TEST_INDEX, 1, 2);
    primary.refresh(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);

    // no explicit refresh. The primary's periodic reopen thread may still publish the version
    // before the commit does, either way it must go through S3 first
    primary.addSimpleDocs(TEST_INDEX, 3, 4);
    primary.commit(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 4);

    // the version must not be applied a second time
    long end = System.currentTimeMillis() + 2000;
    while (System.currentTimeMillis() < end) {
      replica.verifySimpleDocs(TEST_INDEX, 4);
      Thread.sleep(50);
    }
  }

  /**
   * writeNRTPoint sends the new version to replicas without uploading it to S3. The replica must
   * not reload the version it already has from S3, since a second searcher with the same version
   * makes SearcherLifetimeManager.record() fail every search.
   */
  @Test
  public void testNotifiedVersionNotInS3DoesNotReapplyCurrentVersion() throws Exception {
    TestServer primary = startPrimary();
    TestServer replica = startReplica(primary);

    primary.addSimpleDocs(TEST_INDEX, 1, 2);
    primary.refresh(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 2);
    long replicaVersion = getReplicaVersion(replica);

    primary.addSimpleDocs(TEST_INDEX, 3, 4);
    primary.getReplicationClient().writeNRTPoint(TEST_INDEX);

    // give a (wrongly) started copy job time to finish and swap in a new searcher
    long end = System.currentTimeMillis() + 2000;
    while (System.currentTimeMillis() < end) {
      replica.verifySimpleDocs(TEST_INDEX, 2);
      Thread.sleep(50);
    }
    assertEquals(replicaVersion, getReplicaVersion(replica));

    // the next uploaded refresh still replicates
    primary.addSimpleDocs(TEST_INDEX, 5, 6);
    primary.refresh(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 6);
  }

  /**
   * Starting a replica with a primaryGen different from its last commit makes Lucene's
   * ReplicaNode.start() sync from S3 before the searcher manager exists. The stale check must not
   * run there, it has no current version to compare against.
   */
  @Test
  public void testReplicaStartupSyncWithNewPrimaryGen() throws IOException {
    TestServer primary = startPrimary();
    primary.addSimpleDocs(TEST_INDEX, 1, 2);
    primary.refresh(TEST_INDEX);
    primary.commit(TEST_INDEX);

    TestServer replica = startReplica(primary);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 2);

    // restart the index with local data and a newer primaryGen than its last commit
    long primaryGen = primary.getGlobalState().getGeneration();
    replica.stopIndex(TEST_INDEX);
    replica.startReplicaIndex(TEST_INDEX, primaryGen + 1, primary.getReplicationPort(), null);
    replica.verifySimpleDocs(TEST_INDEX, 2);
  }

  /**
   * A new replica restores the latest version from S3, then its initial sync asks the primary for a
   * newer version that is not in S3 yet. The sync must give up, not reload the version it just
   * restored, and the replica must still serve searches. Without the guard, the sync keeps copying
   * the restored version until initialSyncMaxTimeMs (10 minutes by default) runs out, so the
   * replica takes that long to start. The limit is lowered here so a regression fails fast.
   */
  @Test
  public void testInitialSyncWhenPrimaryAheadOfS3() throws Exception {
    TestServer primary = startPrimary();
    primary.addSimpleDocs(TEST_INDEX, 1, 2);
    // commit waits for the upload, so S3 has this version
    primary.commit(TEST_INDEX);

    // writeNRTPoint does not upload, so the primary is now ahead of S3
    primary.addSimpleDocs(TEST_INDEX, 3, 4);
    primary.getReplicationClient().writeNRTPoint(TEST_INDEX);

    double skipsBefore = NrtMetrics.nrtPointStaleSkip.labelValues(TEST_INDEX).get();
    TestServer replica =
        startReplica(primary, String.join("\n", REPLICA_CONFIG, "initialSyncMaxTimeMs: 10000"));
    // the initial sync skipped the stale S3 version instead of copying it
    assertEquals(skipsBefore + 1, NrtMetrics.nrtPointStaleSkip.labelValues(TEST_INDEX).get(), 0);
    long replicaVersion = getReplicaVersion(replica);
    long end = System.currentTimeMillis() + 2000;
    while (System.currentTimeMillis() < end) {
      replica.verifySimpleDocs(TEST_INDEX, 2);
      Thread.sleep(50);
    }
    assertEquals(replicaVersion, getReplicaVersion(replica));

    // the next uploaded refresh still replicates
    primary.addSimpleDocs(TEST_INDEX, 5, 6);
    primary.refresh(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 6);
  }

  /**
   * After a primary restart, the replica must keep serving searches and pick up new versions the
   * restarted primary uploads.
   */
  @Test
  public void testPrimaryRestart() throws Exception {
    // the primary gets a new port when it restarts, so the replica finds it through the discovery
    // file
    TestServer primary =
        TestServer.builder(folder)
            .withAutoStartConfig(true, Mode.PRIMARY, 0, IndexDataLocationType.REMOTE)
            .withAdditionalConfig(PRIMARY_CONFIG)
            .withWriteDiscoveryFile(true)
            .build();
    primary.createSimpleIndex(TEST_INDEX);
    primary.startPrimaryIndex(TEST_INDEX, -1, null);
    TestServer replica =
        TestServer.builder(folder)
            .withAutoStartConfig(true, Mode.REPLICA, -1, IndexDataLocationType.REMOTE)
            .withAdditionalConfig(
                String.join("\n", REPLICA_CONFIG, "discoveryFileUpdateIntervalMs: 1000"))
            .build();

    primary.addSimpleDocs(TEST_INDEX, 1, 2);
    primary.commit(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 2);
    long versionBeforeRestart = getReplicaVersion(replica);

    primary.restart();
    replica.registerWithPrimary(TEST_INDEX);
    replica.verifySimpleDocs(TEST_INDEX, 2);

    primary.addSimpleDocs(TEST_INDEX, 3, 4);
    primary.refresh(TEST_INDEX);
    replica.waitForReplication(TEST_INDEX, primary);
    replica.verifySimpleDocs(TEST_INDEX, 4);
    assertTrue(getReplicaVersion(replica) > versionBeforeRestart);
  }

  private TestServer startPrimary() throws IOException {
    TestServer primary =
        TestServer.builder(folder)
            .withAutoStartConfig(true, Mode.PRIMARY, 0, IndexDataLocationType.REMOTE)
            .withAdditionalConfig(PRIMARY_CONFIG)
            .build();
    primary.createSimpleIndex(TEST_INDEX);
    primary.startPrimaryIndex(TEST_INDEX, -1, null);
    return primary;
  }

  private TestServer startReplica(TestServer primary) throws IOException {
    return startReplica(primary, REPLICA_CONFIG);
  }

  private TestServer startReplica(TestServer primary, String config) throws IOException {
    return TestServer.builder(folder)
        .withAutoStartConfig(
            true, Mode.REPLICA, primary.getReplicationPort(), IndexDataLocationType.REMOTE)
        .withAdditionalConfig(config)
        .build();
  }

  private static long getReplicaVersion(TestServer replica) throws IOException {
    return replica
        .getGlobalState()
        .getIndexOrThrow(TEST_INDEX)
        .getShard(0)
        .nrtReplicaNode
        .getCurrentSearchingVersion();
  }
}
