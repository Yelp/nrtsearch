/*
 * Copyright 2025 Yelp Inc.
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
package com.yelp.nrtsearch.server.nrt.jobs;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.server.monitoring.NrtMetrics;
import com.yelp.nrtsearch.server.nrt.NRTReplicaNode;
import com.yelp.nrtsearch.server.nrt.NrtDataManager;
import com.yelp.nrtsearch.server.nrt.state.NrtFileMetaData;
import com.yelp.nrtsearch.server.nrt.state.NrtPointState;
import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.replicator.nrt.CopyJob;
import org.apache.lucene.replicator.nrt.CopyState;
import org.apache.lucene.replicator.nrt.FileMetaData;
import org.apache.lucene.replicator.nrt.NodeCommunicationException;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class NrtPushRemoteCopyJobManagerTest {
  private static final String TEST_INDEX_NAME = "test_index";

  @Mock private NrtDataManager mockDataManager;
  @Mock private NRTReplicaNode mockReplicaNode;
  @Mock private CopyJob.OnceDone mockOnceDone;

  private NrtPushRemoteCopyJobManager copyJobManager;

  @Before
  public void setUp() {
    copyJobManager =
        new NrtPushRemoteCopyJobManager(TEST_INDEX_NAME, mockDataManager, mockReplicaNode);
  }

  @Test
  public void testNewCopyJob_withFiles_noMetadata() throws IOException {
    Map<String, FileMetaData> files =
        Map.of("file1", new FileMetaData(new byte[0], new byte[0], 1, 0));

    try {
      copyJobManager.newCopyJob("test", files, null, false, mockOnceDone);
      fail("Expected IOException when merge metadata is not set");
    } catch (IOException e) {
      assertTrue(e.getMessage().contains("Missing S3 metadata for merge precopy"));
    }
  }

  @Test
  public void testNewCopyJob_withFiles_success() throws IOException {
    Map<String, FileMetaData> files =
        Map.of("file1", new FileMetaData(new byte[0], new byte[0], 1, 0));

    copyJobManager.setMergePreCopyMetadata("testPrimaryId", "20260805120000");

    CopyJob copyJob = copyJobManager.newCopyJob("test", files, null, false, mockOnceDone);

    assertNotNull(copyJob);
    assertTrue(copyJob instanceof RemoteCopyJob);
  }

  @Test
  public void testNewCopyJob_success() throws IOException {
    NrtPointState pointState = createTestPointState();
    Instant timestamp = Instant.now();
    NrtDataManager.PointStateWithTimestamp pointStateWithTimestamp =
        new NrtDataManager.PointStateWithTimestamp(pointState, timestamp);

    when(mockDataManager.getTargetPointState(null)).thenReturn(pointStateWithTimestamp);
    // test point state is version 1, newer than both the searching and in progress versions
    when(mockReplicaNode.hasSearcherManager()).thenReturn(true);
    when(mockReplicaNode.getCurrentSearchingVersion()).thenReturn(0L);
    when(mockReplicaNode.getCurrentCopyVersion()).thenReturn(-1L);

    CopyJob copyJob = copyJobManager.newCopyJob("test_reason", null, null, true, mockOnceDone);

    assertNotNull(copyJob);
    assertTrue(copyJob instanceof RemoteCopyJob);

    RemoteCopyJob remoteCopyJob = (RemoteCopyJob) copyJob;
    assertEquals(pointState, remoteCopyJob.getPointState());
    assertEquals(timestamp, remoteCopyJob.getPointStateTimestamp());

    verify(mockDataManager).getTargetPointState(null);
  }

  @Test
  public void testNewCopyJob_remoteVersionSameAsCurrent() throws IOException {
    // test point state is version 1
    assertStaleRemoteVersionSkipped(1, -1);
  }

  @Test
  public void testNewCopyJob_remoteVersionOlderThanCurrent() throws IOException {
    assertStaleRemoteVersionSkipped(2, -1);
  }

  /** A second notification while S3 still has the version being copied must not restart it. */
  @Test
  public void testNewCopyJob_remoteVersionSameAsInProgressCopy() throws IOException {
    assertStaleRemoteVersionSkipped(0, 1);
  }

  /** S3 has a newer version than the one being copied, so a job is created to replace that copy. */
  @Test
  public void testNewCopyJob_remoteVersionNewerThanInProgressCopy() throws IOException {
    NrtPointState pointState = createTestPointState(3);
    when(mockDataManager.getTargetPointState(null))
        .thenReturn(new NrtDataManager.PointStateWithTimestamp(pointState, Instant.now()));
    when(mockReplicaNode.hasSearcherManager()).thenReturn(true);
    when(mockReplicaNode.getCurrentSearchingVersion()).thenReturn(1L);
    when(mockReplicaNode.getCurrentCopyVersion()).thenReturn(2L);

    CopyJob copyJob = copyJobManager.newCopyJob("test_reason", null, null, true, mockOnceDone);

    assertEquals(pointState, ((RemoteCopyJob) copyJob).getPointState());
  }

  /** S3 is newer than the searching version, but not than the copy in progress. */
  @Test
  public void testNewCopyJob_remoteVersionBetweenCurrentAndInProgressCopy() throws IOException {
    when(mockDataManager.getTargetPointState(null))
        .thenReturn(
            new NrtDataManager.PointStateWithTimestamp(createTestPointState(2), Instant.now()));
    when(mockReplicaNode.hasSearcherManager()).thenReturn(true);
    when(mockReplicaNode.getCurrentSearchingVersion()).thenReturn(1L);
    when(mockReplicaNode.getCurrentCopyVersion()).thenReturn(3L);

    try {
      copyJobManager.newCopyJob("test_reason", null, null, true, mockOnceDone);
      fail("Expected NodeCommunicationException for S3 version older than in progress copy");
    } catch (NodeCommunicationException e) {
      assertTrue(e.getMessage().contains("S3 point state version 2 is not newer"));
    }
  }

  /** ReplicaNode.start() can sync on startup before the searcher manager exists. */
  @Test
  public void testNewCopyJob_startupSyncNoSearcherManager() throws IOException {
    NrtPointState pointState = createTestPointState();
    when(mockDataManager.getTargetPointState(null))
        .thenReturn(new NrtDataManager.PointStateWithTimestamp(pointState, Instant.now()));
    when(mockReplicaNode.hasSearcherManager()).thenReturn(false);

    CopyJob copyJob = copyJobManager.newCopyJob("sync on startup", null, null, true, mockOnceDone);

    assertEquals(pointState, ((RemoteCopyJob) copyJob).getPointState());
    verify(mockReplicaNode, never()).getCurrentSearchingVersion();
  }

  private void assertStaleRemoteVersionSkipped(long currentVersion, long copyVersion)
      throws IOException {
    when(mockDataManager.getTargetPointState(null))
        .thenReturn(
            new NrtDataManager.PointStateWithTimestamp(createTestPointState(), Instant.now()));
    when(mockReplicaNode.hasSearcherManager()).thenReturn(true);
    when(mockReplicaNode.getCurrentSearchingVersion()).thenReturn(currentVersion);
    when(mockReplicaNode.getCurrentCopyVersion()).thenReturn(copyVersion);
    double skipsBefore = NrtMetrics.nrtPointStaleSkip.labelValues(TEST_INDEX_NAME).get();

    try {
      copyJobManager.newCopyJob("test_reason", null, null, true, mockOnceDone);
      fail("Expected NodeCommunicationException for stale S3 point state");
    } catch (NodeCommunicationException e) {
      assertTrue(e.getMessage().contains("S3 point state version 1 is not newer"));
    }
    assertEquals(
        skipsBefore + 1, NrtMetrics.nrtPointStaleSkip.labelValues(TEST_INDEX_NAME).get(), 0);
  }

  @Test
  public void testNewCopyJob_nullPointState() throws IOException {
    NrtDataManager.PointStateWithTimestamp pointStateWithTimestamp =
        new NrtDataManager.PointStateWithTimestamp(null, null);

    when(mockDataManager.getTargetPointState(null)).thenReturn(pointStateWithTimestamp);

    try {
      copyJobManager.newCopyJob("test_reason", null, null, true, mockOnceDone);
      fail("Expected IOException when point state is null");
    } catch (IOException e) {
      assertEquals("No point state available from S3", e.getMessage());
    }
  }

  @Test
  public void testFinishNRTCopy_success() throws IOException {
    RemoteCopyJob mockRemoteCopyJob = mock(RemoteCopyJob.class);
    NrtPointState pointState = createTestPointState();
    Instant timestamp = Instant.now();

    when(mockRemoteCopyJob.getFailed()).thenReturn(false);
    when(mockRemoteCopyJob.getPointState()).thenReturn(pointState);
    when(mockRemoteCopyJob.getPointStateTimestamp()).thenReturn(timestamp);

    copyJobManager.finishNRTCopy(mockRemoteCopyJob);

    verify(mockDataManager).setLastPointState(pointState, timestamp);
  }

  @Test
  public void testFinishNRTCopy_failed() throws IOException {
    RemoteCopyJob mockRemoteCopyJob = mock(RemoteCopyJob.class);
    when(mockRemoteCopyJob.getFailed()).thenReturn(true);

    copyJobManager.finishNRTCopy(mockRemoteCopyJob);

    verify(mockDataManager, never()).setLastPointState(any(), any());
  }

  @Test
  public void testFinishNRTCopy_wrongCopyJobType() throws IOException {
    CopyJob mockCopyJob = mock(CopyJob.class);
    when(mockCopyJob.getFailed()).thenReturn(false);

    try {
      copyJobManager.finishNRTCopy(mockCopyJob);
      fail("Expected IllegalArgumentException for wrong copy job type");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Expected copyJob to be instance of RemoteCopyJob"));
    }
  }

  private NrtPointState createTestPointState() {
    return createTestPointState(1);
  }

  private NrtPointState createTestPointState(long version) {
    long gen = 3;
    byte[] infosBytes = new byte[] {1, 2, 3, 4, 5};
    long primaryGen = 5;
    Set<String> completedMergeFiles = Set.of("file1");
    String primaryId = "testPrimaryId";

    FileMetaData fileMetaData =
        new FileMetaData(new byte[] {6, 7, 8}, new byte[] {0, 10, 11}, 10, 25);
    NrtFileMetaData nrtFileMetaData =
        new NrtFileMetaData(
            new byte[] {6, 7, 8}, new byte[] {0, 10, 11}, 10, 25, "primaryId2", "timeString");

    CopyState copyState =
        new CopyState(
            Map.of("file3", fileMetaData),
            version,
            gen,
            infosBytes,
            completedMergeFiles,
            primaryGen,
            null);

    return new NrtPointState(copyState, Map.of("file3", nrtFileMetaData), primaryId);
  }
}
