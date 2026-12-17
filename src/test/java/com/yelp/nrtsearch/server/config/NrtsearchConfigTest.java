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
package com.yelp.nrtsearch.server.config;

import static org.junit.Assert.*;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import com.google.protobuf.DoubleValue;
import com.google.protobuf.Int32Value;
import com.yelp.nrtsearch.server.grpc.IndexLiveSettings;
import com.yelp.nrtsearch.server.grpc.NrtsearchServer;
import com.yelp.nrtsearch.server.grpc.ReplicationServerClient;
import com.yelp.nrtsearch.server.index.DirectoryFactory;
import io.grpc.ServerBuilder;
import java.io.ByteArrayInputStream;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.store.IOContext;
import org.junit.Test;

public class NrtsearchConfigTest {

  private NrtsearchConfig getForConfig(String config) {
    return new NrtsearchConfig(new ByteArrayInputStream(config.getBytes()));
  }

  @Test
  public void testGetsHostName() {
    String config = String.join("\n", "nodeName: \"server_foo\"", "hostName: my_host_name");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals("my_host_name", luceneConfig.getHostName());
  }

  @Test
  public void testGetEnvHostName() {
    String config = String.join("\n", "nodeName: \"server_foo\"", "hostName: ${CUSTOM_HOST}");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals("my_custom_host", luceneConfig.getHostName());
  }

  @Test
  public void testGetMultiEnvHostName() {
    String config =
        String.join("\n", "nodeName: \"server_foo\"", "hostName: my_${VAR1}_${VAR2}_${VAR1}_host");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals("my_v1_v2_v1_host", luceneConfig.getHostName());
  }

  @Test
  public void testMissingEnvHostName() {
    String config =
        String.join("\n", "nodeName: \"server_foo\"", "hostName: my_${VAR4}_${VAR3}_${VAR4}_host");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals("my__v3__host", luceneConfig.getHostName());
  }

  @Test
  public void testDefaultDiscoveryFileUpdateInterval() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(
        ReplicationServerClient.FILE_UPDATE_INTERVAL_MS,
        luceneConfig.getDiscoveryFileUpdateIntervalMs());
  }

  @Test
  public void testSetDiscoveryFileUpdateInterval() {
    String config =
        String.join("\n", "nodeName: \"server_foo\"", "discoveryFileUpdateIntervalMs: 100");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(100, luceneConfig.getDiscoveryFileUpdateIntervalMs());
  }

  @Test
  public void testReplicationDeadlines_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(
        NrtsearchConfig.DEFAULT_NEW_NRT_POINT_DEADLINE_MS, luceneConfig.getNewNRTPointDeadlineMs());
    assertEquals(
        NrtsearchConfig.DEFAULT_REPLICATION_RPC_DEADLINE_MS,
        luceneConfig.getReplicationRpcDeadlineMs());
  }

  @Test
  public void testReplicationDeadlines_set() {
    String config = String.join("\n", "newNRTPointDeadlineMs: 5000", "replicationRpcDeadlineMs: 0");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(5000L, luceneConfig.getNewNRTPointDeadlineMs());
    assertEquals(0L, luceneConfig.getReplicationRpcDeadlineMs());
  }

  @Test
  public void testInitialSyncPrimaryWaitMs_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(
        NrtsearchConfig.DEFAULT_INITIAL_SYNC_PRIMARY_WAIT_MS,
        luceneConfig.getInitialSyncPrimaryWaitMs());
  }

  @Test
  public void testInitialSyncPrimaryWaitMs_set() {
    String config = "initialSyncPrimaryWaitMs: 100";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(100L, luceneConfig.getInitialSyncPrimaryWaitMs());
  }

  @Test
  public void testInitialSyncMaxTimeMs_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(
        NrtsearchConfig.DEFAULT_INITIAL_SYNC_MAX_TIME_MS, luceneConfig.getInitialSyncMaxTimeMs());
  }

  @Test
  public void testInitialSyncMaxTimeMs_set() {
    String config = "initialSyncMaxTimeMs: 100";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(100L, luceneConfig.getInitialSyncMaxTimeMs());
  }

  @Test
  public void testMaxS3ClientRetries_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(
        NrtsearchConfig.DEFAULT_MAX_S3_CLIENT_RETRIES, luceneConfig.getMaxS3ClientRetries());
  }

  @Test
  public void testMaxS3ClientRetries_set() {
    String config = "maxS3ClientRetries: 10";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(10, luceneConfig.getMaxS3ClientRetries());
  }

  @Test
  public void testLiveSettingsOverride_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(
        IndexLiveSettings.newBuilder().build(), luceneConfig.getLiveSettingsOverride("test_index"));
  }

  @Test
  public void testLiveSettingsOverride_set() {
    String config =
        String.join(
            "\n",
            "indexLiveSettingsOverrides:",
            "  test_index:",
            "    sliceMaxDocs: 1",
            "    virtualShards: 100",
            "  test_index_2:",
            "    defaultSearchTimeoutSec: 10.25",
            "    segmentsPerTier: 30");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(
        IndexLiveSettings.newBuilder()
            .setSliceMaxDocs(Int32Value.newBuilder().setValue(1).build())
            .setVirtualShards(Int32Value.newBuilder().setValue(100).build())
            .build(),
        luceneConfig.getLiveSettingsOverride("test_index"));
    assertEquals(
        IndexLiveSettings.newBuilder()
            .setDefaultSearchTimeoutSec(DoubleValue.newBuilder().setValue(10.25).build())
            .setSegmentsPerTier(Int32Value.newBuilder().setValue(30).build())
            .build(),
        luceneConfig.getLiveSettingsOverride("test_index_2"));
    assertEquals(
        IndexLiveSettings.newBuilder().build(),
        luceneConfig.getLiveSettingsOverride("test_index_3"));
  }

  @Test
  public void testLowPriorityCopyPercentage_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(0, luceneConfig.getLowPriorityCopyPercentage());
  }

  @Test
  public void testLowPriorityCopyPercentage_set() {
    String config = "lowPriorityCopyPercentage: 10";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(10, luceneConfig.getLowPriorityCopyPercentage());
  }

  @Test
  public void testVerifyReplicationIndexId_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertTrue(luceneConfig.getVerifyReplicationIndexId());
  }

  @Test
  public void testVerifyReplicationIndexId_set() {
    String config = "verifyReplicationIndexId: false";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertFalse(luceneConfig.getVerifyReplicationIndexId());
  }

  @Test
  public void testMMapGrouping_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(DirectoryFactory.MMapGrouping.SEGMENT, luceneConfig.getMMapGrouping());
  }

  @Test
  public void testMMapGrouping_set() {
    String config = "mmapGrouping: NONE";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(DirectoryFactory.MMapGrouping.NONE, luceneConfig.getMMapGrouping());
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testGetPreloadConfig_deprecated() {
    String config =
        String.join(
            "\n",
            "pageCache:",
            "  rules:",
            "    - files: [\"*.tip\"]",
            "      action: PRELOAD",
            "  indices:",
            "    hot_index:",
            "      rules:",
            "        - files: [\"*\"]",
            "          action: PRELOAD");
    NrtsearchConfig luceneConfig = getForConfig(config);
    // global rules only
    IndexPreloadConfig preloadConfig = luceneConfig.getPreloadConfig();
    assertTrue(preloadConfig.preloadPredicate().test("_0_Lucene104_0.tip", IOContext.DEFAULT));
    assertFalse(preloadConfig.preloadPredicate().test("_0.fdt", IOContext.DEFAULT));
    // index rules are included by the index specific getter
    assertTrue(
        luceneConfig
            .getPreloadConfig("hot_index")
            .preloadPredicate()
            .test("_0.fdt", IOContext.DEFAULT));
  }

  @Test
  public void testGetPreloadConfig_legacy() {
    @SuppressWarnings("deprecation")
    IndexPreloadConfig preloadConfig =
        getForConfig("preload:\n  enabled: true\n  extensions: [dvd]").getPreloadConfig();
    assertTrue(preloadConfig.preloadPredicate().test("_0_Lucene90_0.dvd", IOContext.DEFAULT));
    assertFalse(preloadConfig.preloadPredicate().test("_0.fdt", IOContext.DEFAULT));
  }

  @Test
  public void testMMapReadAdvice_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(DirectoryFactory.MMapReadAdvice.NONE, luceneConfig.getMMapReadAdvice());
  }

  @Test
  public void testMMapReadAdvice_set() {
    String config = "mmapReadAdvice: BY_CONTEXT";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(DirectoryFactory.MMapReadAdvice.BY_CONTEXT, luceneConfig.getMMapReadAdvice());
  }

  @Test
  public void testMMapReadAdvice_invalid() {
    String config = "mmapReadAdvice: RANDOM";
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> getForConfig(config));
    assertEquals("Invalid MMapReadAdvice: RANDOM", e.getMessage());
  }

  @Test
  public void testDefaultMaxClauseCount() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(1024, luceneConfig.getMaxClauseCount());
  }

  @Test
  public void testCustomMaxClauseCount() {
    String config = "maxClauseCount: 2048";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(2048, luceneConfig.getMaxClauseCount());
  }

  @Test
  public void testRequireIdField_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertTrue(luceneConfig.getRequireIdField());
  }

  @Test
  public void testRequireIdField_set() {
    String config = "requireIdField: false";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertFalse(luceneConfig.getRequireIdField());
  }

  @Test
  public void testS3RefreshUpload_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertFalse(luceneConfig.getS3RefreshUpload());
  }

  @Test
  public void testS3RefreshUpload_set() {
    String config = "s3RefreshUpload: true";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertTrue(luceneConfig.getS3RefreshUpload());
  }

  @Test
  public void testS3ReplicaRefreshDownload_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertFalse(luceneConfig.getS3ReplicaRefreshDownload());
  }

  @Test
  public void testS3ReplicaRefreshDownload_set() {
    String config = "s3ReplicaRefreshDownload: true";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertTrue(luceneConfig.getS3ReplicaRefreshDownload());
  }

  @Test
  public void testS3RefreshNotifyAfterUpload_default() {
    String config = "nodeName: \"server_foo\"";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertFalse(luceneConfig.getS3RefreshNotifyAfterUpload());
  }

  @Test
  public void testS3RefreshNotifyAfterUpload_set() {
    String config = "s3RefreshNotifyAfterUpload: true";
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertTrue(luceneConfig.getS3RefreshNotifyAfterUpload());
  }

  @Test
  public void testGetIngestionPluginConfigs() {
    String config =
        String.join(
            "\n",
            "nodeName: \"server_foo\"",
            "plugins:",
            "  - kafka-plugin",
            "  - s3-plugin",
            "pluginConfigs:",
            "  ingestion:",
            "    kafka:",
            "      topic: \"my-topic\"",
            "      autoCommitEnabled: false",
            "    s3:",
            "      bucket: \"my-bucket\"");

    NrtsearchConfig luceneConfig = getForConfig(config);
    Map<String, Map<String, Object>> ingestionConfigs = luceneConfig.getIngestionPluginConfigs();

    assertEquals("my-topic", ingestionConfigs.get("kafka").get("topic"));
    assertEquals("my-bucket", ingestionConfigs.get("s3").get("bucket"));
  }

  @Test
  public void testMissingIngestionConfigReturnsEmptyMap() {
    String config = String.join("\n", "nodeName: \"server_foo\"", "plugins:", "  - kafka-plugin");

    NrtsearchConfig luceneConfig = getForConfig(config);
    Map<String, Map<String, Object>> ingestionConfigs = luceneConfig.getIngestionPluginConfigs();

    assertTrue(ingestionConfigs.isEmpty());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testInvalidIngestionConfigThrows() {
    String config =
        String.join(
            "\n", "nodeName: \"server_foo\"", "pluginConfigs:", "  ingestion:", "    - kafka");

    NrtsearchConfig luceneConfig = getForConfig(config);
    luceneConfig.getIngestionPluginConfigs(); // should throw
  }

  private void assertHighAvailabilityInvalid(String message, String... lines) {
    String config =
        String.join("\n", String.join("\n", lines), "highAvailability:", "  enabled: true");
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> getForConfig(config));
    assertTrue(e.getMessage(), e.getMessage().contains(message));
  }

  @Test
  public void testHighAvailabilityNeedsNodeName() {
    assertHighAvailabilityInvalid("nodeName", "nodeName: main", "hostName: host-a");
    assertHighAvailabilityInvalid("nodeName", "nodeName: \"  \"", "hostName: host-a");
    // An unset ${VAR} is substituted with an empty string
    assertHighAvailabilityInvalid("nodeName", "nodeName: ${VAR4}", "hostName: host-a");
  }

  @Test
  public void testHighAvailabilityNeedsHostName() {
    // hostName left unset falls back to the default localhost
    assertHighAvailabilityInvalid("hostName", "nodeName: \"server_foo\"");
    assertHighAvailabilityInvalid("hostName", "nodeName: \"server_foo\"", "hostName: \"\"");
  }

  @Test
  public void testReplicationPermitKeepAliveTimeDefault() {
    NrtsearchConfig luceneConfig = getForConfig("nodeName: \"server_foo\"");
    assertEquals(
        NrtsearchConfig.DEFAULT_REPLICATION_PERMIT_KEEP_ALIVE_TIME_SEC,
        luceneConfig.getReplicationPermitKeepAliveTimeSec());
    assertEquals(30, luceneConfig.getReplicationPermitKeepAliveTimeSec());
  }

  @Test
  public void testReplicationPermitKeepAliveTimeOverride() {
    String config =
        String.join("\n", "nodeName: \"server_foo\"", "replicationPermitKeepAliveTimeSec: 45");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertEquals(45, luceneConfig.getReplicationPermitKeepAliveTimeSec());
  }

  @Test
  public void testReplicationPermitKeepAliveTimeInvalid() {
    for (String value : new String[] {"0", "-1"}) {
      String config =
          String.join(
              "\n", "nodeName: \"server_foo\"", "replicationPermitKeepAliveTimeSec: " + value);
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> getForConfig(config));
      assertTrue(e.getMessage(), e.getMessage().contains("replicationPermitKeepAliveTimeSec"));
    }
  }

  /**
   * The replica must permit pings at least as often as the primary sends them, otherwise it answers
   * with GOAWAY ENHANCE_YOUR_CALM "too_many_pings".
   */
  @Test
  public void testDefaultPermitKeepAliveTimeWithinClientKeepAliveTime() {
    assertTrue(
        NrtsearchConfig.DEFAULT_REPLICATION_PERMIT_KEEP_ALIVE_TIME_SEC
            <= ReplicationServerClient.REPLICATION_KEEP_ALIVE_TIME_SEC);
  }

  @Test
  @SuppressWarnings("rawtypes")
  public void testConfigureReplicationServerDefault() {
    ServerBuilder builder = mock(ServerBuilder.class, RETURNS_SELF);
    NrtsearchConfig luceneConfig = getForConfig("nodeName: \"server_foo\"");
    assertSame(builder, NrtsearchServer.configureReplicationServer(builder, luceneConfig));
    verify(builder).permitKeepAliveTime(30, TimeUnit.SECONDS);
    verify(builder).permitKeepAliveWithoutCalls(true);
    verifyNoMoreInteractions(builder);
  }

  @Test
  @SuppressWarnings("rawtypes")
  public void testConfigureReplicationServerOverride() {
    ServerBuilder builder = mock(ServerBuilder.class, RETURNS_SELF);
    String config =
        String.join("\n", "nodeName: \"server_foo\"", "replicationPermitKeepAliveTimeSec: 45");
    NrtsearchConfig luceneConfig = getForConfig(config);
    assertSame(builder, NrtsearchServer.configureReplicationServer(builder, luceneConfig));
    verify(builder).permitKeepAliveTime(45, TimeUnit.SECONDS);
    verify(builder).permitKeepAliveWithoutCalls(true);
    verifyNoMoreInteractions(builder);
  }
}
