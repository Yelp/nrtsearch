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

import com.google.inject.Inject;
import com.google.protobuf.util.JsonFormat;
import com.yelp.nrtsearch.server.grpc.IndexLiveSettings;
import com.yelp.nrtsearch.server.grpc.ReplicationServerClient;
import com.yelp.nrtsearch.server.index.DirectoryFactory;
import com.yelp.nrtsearch.server.utils.JsonUtils;
import com.yelp.nrtsearch.server.warming.WarmerConfig;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class NrtsearchConfig {
  private static final Pattern ENV_VAR_PATTERN = Pattern.compile("\\$\\{([A-Za-z0-9_]+)}");

  private static final long AS_LARGE_AS_INFINITE = TimeUnit.DAYS.toSeconds(1000L);
  public static final Path DEFAULT_USER_DIR =
      Paths.get(System.getProperty("user.home"), "lucene", "server");
  public static final Path DEFAULT_STATE_DIR =
      Paths.get(DEFAULT_USER_DIR.toString(), "default_state");
  public static final Path DEFAULT_INDEX_DIR =
      Paths.get(DEFAULT_USER_DIR.toString(), "default_index");
  private static final String DEFAULT_BUCKET_NAME = "DEFAULT_REMOTE_BUCKET";
  static final int DEFAULT_MAX_S3_CLIENT_RETRIES = 20;
  private static final String DEFAULT_HOSTNAME = "localhost";
  private static final int DEFAULT_PORT = 50051;
  private static final int DEFAULT_REPLICATION_PORT = 50052;
  private static final String DEFAULT_NODE_NAME = "main";
  // buckets represent number of requests completed in "less than" seconds
  private static final double[] DEFAULT_METRICS_BUCKETS =
      new double[] {.005, .01, .025, .05, .075, .1, .25, .5, .75, 1, 2.5, 5, 7.5, 10};
  private static final int DEFAULT_INTERVAL_MS = 1000 * 10;
  private static final int DEFAULT_MAX_CONCURRENT_CALLS_REPLICATION = -1;
  private static final List<String> DEFAULT_PLUGINS = Collections.emptyList();
  private static final Path DEFAULT_PLUGIN_SEARCH_PATH =
      Paths.get(DEFAULT_USER_DIR.toString(), "plugins");
  private static final String DEFAULT_SERVICE_NAME = "nrtsearch-generic";
  static final long DEFAULT_INITIAL_SYNC_PRIMARY_WAIT_MS = 30000;
  static final long DEFAULT_INITIAL_SYNC_MAX_TIME_MS = 600000; // 10m
  static final long DEFAULT_NEW_NRT_POINT_DEADLINE_MS = 30000; // 30s
  static final long DEFAULT_REPLICATION_RPC_DEADLINE_MS = 10000; // 10s
  // Below the primary's 60s client keepalive time to leave headroom for timer jitter.
  public static final int DEFAULT_REPLICATION_PERMIT_KEEP_ALIVE_TIME_SEC = 30;
  private static final int DEFAULT_MAX_CLAUSE_COUNT = 1024;
  private final int port;
  private final int replicationPort;
  private final int replicaReplicationPortPingInterval;
  private final int maxConcurrentCallsPerConnectionForReplication;
  private final String nodeName;
  private final String hostName;
  private final String stateDir;
  private final String indexDir;
  private final String botoCfgPath;
  private final String bucketName;
  private final int maxS3ClientRetries;
  private final double[] metricsBuckets;
  private final String[] plugins;
  private final List<String> pluginSearchPath;
  private final String serviceName;
  private final ThreadPoolConfiguration threadPoolConfiguration;
  private final PageCachePolicyConfig pageCachePolicyConfig;
  private final QueryCacheConfig queryCacheConfig;
  private final WarmerConfig warmerConfig;
  private final boolean virtualSharding;
  private final boolean decInitialCommit;
  private final boolean syncInitialNrtPoint;
  private final long initialSyncPrimaryWaitMs;
  private final long initialSyncMaxTimeMs;
  private final boolean indexVerbose;
  private final FileCopyConfig fileCopyConfig;
  private final ScriptCacheConfig scriptCacheConfig;
  private final boolean deadlineCancellation;
  private final int maxClauseCount;
  private final StateConfig stateConfig;
  private final IndexStartConfig indexStartConfig;
  private final int discoveryFileUpdateIntervalMs;
  private final boolean filterIncompatibleSegmentReaders;
  private final Map<String, IndexLiveSettings> indexLiveSettingsOverrides;
  private final boolean useSeparateCommitExecutor;

  private final YamlConfigReader configReader;
  private final long maxConnectionAgeForReplication;
  private final long maxConnectionAgeGraceForReplication;
  private final boolean savePluginBeforeUnzip;

  private final boolean enableGlobalBucketAccess;
  private final int lowPriorityCopyPercentage;
  private final boolean verifyReplicationIndexId;
  private final boolean useKeepAliveForReplication;
  private final int replicationPermitKeepAliveTimeSec;
  private final long newNRTPointDeadlineMs;
  private final long replicationRpcDeadlineMs;
  private final DirectoryFactory.MMapGrouping mmapGrouping;
  private final DirectoryFactory.MMapReadAdvice mmapReadAdvice;
  private final boolean requireIdField;
  private final boolean s3RefreshUpload;
  private final boolean s3ReplicaRefreshDownload;
  private final boolean s3RefreshNotifyAfterUpload;
  private final IsolatedReplicaConfig isolatedReplicaConfig;
  private final SecurityConfig securityConfig;
  private final HighAvailabilityConfig highAvailabilityConfig;

  @Inject
  public NrtsearchConfig(InputStream yamlStream) {
    configReader = new YamlConfigReader(yamlStream);

    port = configReader.getInteger("port", DEFAULT_PORT);
    replicationPort = configReader.getInteger("replicationPort", DEFAULT_REPLICATION_PORT);
    replicaReplicationPortPingInterval =
        configReader.getInteger("replicaReplicationPortPingInterval", DEFAULT_INTERVAL_MS);
    maxConcurrentCallsPerConnectionForReplication =
        configReader.getInteger(
            "maxConcurrentCallsPerConnectionForReplication",
            DEFAULT_MAX_CONCURRENT_CALLS_REPLICATION);
    maxConnectionAgeForReplication =
        configReader.getLong("maxConnectionAgeForReplication", AS_LARGE_AS_INFINITE);
    maxConnectionAgeGraceForReplication =
        configReader.getLong("maxConnectionAgeGraceForReplication", AS_LARGE_AS_INFINITE);
    nodeName = substituteEnvVariables(configReader.getString("nodeName", DEFAULT_NODE_NAME));
    hostName = substituteEnvVariables(configReader.getString("hostName", DEFAULT_HOSTNAME));
    stateDir = configReader.getString("stateDir", DEFAULT_STATE_DIR.toString());
    indexDir = configReader.getString("indexDir", DEFAULT_INDEX_DIR.toString());
    botoCfgPath = configReader.getString("botoCfgPath", null);
    bucketName = configReader.getString("bucketName", DEFAULT_BUCKET_NAME);
    maxS3ClientRetries =
        configReader.getInteger("maxS3ClientRetries", DEFAULT_MAX_S3_CLIENT_RETRIES);
    double[] metricsBuckets;
    try {
      List<Double> bucketList = configReader.getDoubleList("metricsBuckets");
      metricsBuckets = new double[bucketList.size()];
      for (int i = 0; i < bucketList.size(); ++i) {
        metricsBuckets[i] = bucketList.get(i);
      }
    } catch (ConfigKeyNotFoundException e) {
      metricsBuckets = DEFAULT_METRICS_BUCKETS;
    }
    this.metricsBuckets = metricsBuckets;
    plugins = configReader.getStringList("plugins", DEFAULT_PLUGINS).toArray(new String[0]);
    pluginSearchPath =
        configReader.get(
            "pluginSearchPath",
            NrtsearchConfig::getPluginSearchPath,
            List.of(DEFAULT_PLUGIN_SEARCH_PATH.toString()));
    serviceName = configReader.getString("serviceName", DEFAULT_SERVICE_NAME);
    pageCachePolicyConfig = PageCachePolicyConfig.fromConfig(configReader);
    queryCacheConfig = QueryCacheConfig.fromConfig(configReader);
    warmerConfig = WarmerConfig.fromConfig(configReader);
    virtualSharding = configReader.getBoolean("virtualSharding", false);
    decInitialCommit = configReader.getBoolean("decInitialCommit", true);
    syncInitialNrtPoint = configReader.getBoolean("syncInitialNrtPoint", true);
    initialSyncPrimaryWaitMs =
        configReader.getLong("initialSyncPrimaryWaitMs", DEFAULT_INITIAL_SYNC_PRIMARY_WAIT_MS);
    initialSyncMaxTimeMs =
        configReader.getLong("initialSyncMaxTimeMs", DEFAULT_INITIAL_SYNC_MAX_TIME_MS);
    indexVerbose = configReader.getBoolean("indexVerbose", false);
    fileCopyConfig = FileCopyConfig.fromConfig(configReader);
    threadPoolConfiguration = new ThreadPoolConfiguration(configReader);
    scriptCacheConfig = ScriptCacheConfig.fromConfig(configReader);
    deadlineCancellation = configReader.getBoolean("deadlineCancellation", true);
    stateConfig = StateConfig.fromConfig(configReader);
    indexStartConfig = IndexStartConfig.fromConfig(configReader);
    maxClauseCount = configReader.getInteger("maxClauseCount", DEFAULT_MAX_CLAUSE_COUNT);
    discoveryFileUpdateIntervalMs =
        configReader.getInteger(
            "discoveryFileUpdateIntervalMs", ReplicationServerClient.FILE_UPDATE_INTERVAL_MS);
    filterIncompatibleSegmentReaders =
        configReader.getBoolean("filterIncompatibleSegmentReaders", false);
    savePluginBeforeUnzip = configReader.getBoolean("savePluginBeforeUnzip", false);
    enableGlobalBucketAccess = configReader.getBoolean("enableGlobalBucketAccess", false);
    lowPriorityCopyPercentage = configReader.getInteger("lowPriorityCopyPercentage", 0);
    verifyReplicationIndexId = configReader.getBoolean("verifyReplicationIndexId", true);
    useKeepAliveForReplication = configReader.getBoolean("useKeepAliveForReplication", false);
    replicationPermitKeepAliveTimeSec =
        configReader.getInteger(
            "replicationPermitKeepAliveTimeSec", DEFAULT_REPLICATION_PERMIT_KEEP_ALIVE_TIME_SEC);
    if (replicationPermitKeepAliveTimeSec <= 0) {
      throw new IllegalArgumentException(
          "replicationPermitKeepAliveTimeSec must be > 0, got: "
              + replicationPermitKeepAliveTimeSec);
    }
    newNRTPointDeadlineMs =
        configReader.getLong("newNRTPointDeadlineMs", DEFAULT_NEW_NRT_POINT_DEADLINE_MS);
    replicationRpcDeadlineMs =
        configReader.getLong("replicationRpcDeadlineMs", DEFAULT_REPLICATION_RPC_DEADLINE_MS);
    mmapGrouping =
        configReader.get(
            "mmapGrouping",
            o -> DirectoryFactory.parseMMapGrouping(o.toString()),
            DirectoryFactory.MMapGrouping.SEGMENT);
    mmapReadAdvice =
        configReader.get(
            "mmapReadAdvice",
            o -> DirectoryFactory.parseMMapReadAdvice(o.toString()),
            DirectoryFactory.MMapReadAdvice.NONE);
    useSeparateCommitExecutor = configReader.getBoolean("useSeparateCommitExecutor", false);
    requireIdField = configReader.getBoolean("requireIdField", true);
    s3RefreshUpload = configReader.getBoolean("s3RefreshUpload", false);
    s3ReplicaRefreshDownload = configReader.getBoolean("s3ReplicaRefreshDownload", false);
    s3RefreshNotifyAfterUpload = configReader.getBoolean("s3RefreshNotifyAfterUpload", false);
    isolatedReplicaConfig = IsolatedReplicaConfig.fromConfig(configReader);
    securityConfig = SecurityConfig.fromConfig(configReader);
    highAvailabilityConfig = HighAvailabilityConfig.fromConfig(configReader);
    if (highAvailabilityConfig.isEnabled()) {
      checkHighAvailabilityIdentity(nodeName, hostName);
    }

    List<String> indicesWithOverrides = configReader.getKeysOrEmpty("indexLiveSettingsOverrides");
    Map<String, IndexLiveSettings> liveSettingsMap = new HashMap<>();
    for (String index : indicesWithOverrides) {
      IndexLiveSettings liveSettings =
          configReader.get(
              "indexLiveSettingsOverrides." + index,
              obj -> {
                try {
                  String jsonStr = JsonUtils.objectToJsonStr(obj);
                  IndexLiveSettings.Builder liveSettingsBuilder = IndexLiveSettings.newBuilder();
                  JsonFormat.parser().ignoringUnknownFields().merge(jsonStr, liveSettingsBuilder);
                  return liveSettingsBuilder.build();
                } catch (IOException e) {
                  throw new RuntimeException(e);
                }
              },
              IndexLiveSettings.newBuilder().build());
      liveSettingsMap.put(index, liveSettings);
    }
    indexLiveSettingsOverrides = Collections.unmodifiableMap(liveSettingsMap);
  }

  public ThreadPoolConfiguration getThreadPoolConfiguration() {
    return threadPoolConfiguration;
  }

  public int getPort() {
    return port;
  }

  public String getServiceName() {
    return serviceName;
  }

  public int getReplicationPort() {
    return replicationPort;
  }

  public int getMaxConcurrentCallsPerConnectionForReplication() {
    return maxConcurrentCallsPerConnectionForReplication;
  }

  public String getNodeName() {
    return nodeName;
  }

  public String getStateDir() {
    return stateDir;
  }

  public String getIndexDir() {
    return indexDir;
  }

  public String getHostName() {
    return hostName;
  }

  public String getBotoCfgPath() {
    return botoCfgPath;
  }

  public String getBucketName() {
    return bucketName;
  }

  /** Get max number of retries to configure for s3 client. If <= 0, use client default. */
  public int getMaxS3ClientRetries() {
    return maxS3ClientRetries;
  }

  public double[] getMetricsBuckets() {
    return metricsBuckets;
  }

  public int getReplicaReplicationPortPingInterval() {
    return replicaReplicationPortPingInterval;
  }

  public String[] getPlugins() {
    return this.plugins;
  }

  public List<String> getPluginSearchPath() {
    return this.pluginSearchPath;
  }

  /**
   * Get the preload config for indices without index specific page cache rules.
   *
   * @return preload config for the global page cache rules
   * @deprecated use {@link #getPreloadConfig(String)}, which includes index specific rules
   */
  @Deprecated
  public IndexPreloadConfig getPreloadConfig() {
    return new IndexPreloadConfig(pageCachePolicyConfig.getGlobalPolicy());
  }

  /**
   * Get the preload config for an index, based on its page cache policy.
   *
   * @param indexName index name
   * @return index preload config
   */
  public IndexPreloadConfig getPreloadConfig(String indexName) {
    return new IndexPreloadConfig(pageCachePolicyConfig.forIndex(indexName));
  }

  public PageCachePolicyConfig getPageCachePolicyConfig() {
    return pageCachePolicyConfig;
  }

  public QueryCacheConfig getQueryCacheConfig() {
    return queryCacheConfig;
  }

  public WarmerConfig getWarmerConfig() {
    return warmerConfig;
  }

  public boolean getVirtualSharding() {
    return virtualSharding;
  }

  public boolean getDecInitialCommit() {
    return decInitialCommit;
  }

  public boolean getSyncInitialNrtPoint() {
    return syncInitialNrtPoint;
  }

  public long getInitialSyncPrimaryWaitMs() {
    return initialSyncPrimaryWaitMs;
  }

  public long getInitialSyncMaxTimeMs() {
    return initialSyncMaxTimeMs;
  }

  public boolean getIndexVerbose() {
    return indexVerbose;
  }

  public FileCopyConfig getFileCopyConfig() {
    return fileCopyConfig;
  }

  public YamlConfigReader getConfigReader() {
    return configReader;
  }

  public ScriptCacheConfig getScriptCacheConfig() {
    return scriptCacheConfig;
  }

  public boolean getDeadlineCancellation() {
    return deadlineCancellation;
  }

  public StateConfig getStateConfig() {
    return stateConfig;
  }

  public int getMaxClauseCount() {
    return maxClauseCount;
  }

  public IndexStartConfig getIndexStartConfig() {
    return indexStartConfig;
  }

  public int getDiscoveryFileUpdateIntervalMs() {
    return discoveryFileUpdateIntervalMs;
  }

  public boolean getFilterIncompatibleSegmentReaders() {
    return filterIncompatibleSegmentReaders;
  }

  public boolean getSavePluginBeforeUnzip() {
    return savePluginBeforeUnzip;
  }

  public boolean getEnableGlobalBucketAccess() {
    return enableGlobalBucketAccess;
  }

  public int getLowPriorityCopyPercentage() {
    return lowPriorityCopyPercentage;
  }

  public boolean getVerifyReplicationIndexId() {
    return verifyReplicationIndexId;
  }

  public boolean getUseKeepAliveForReplication() {
    return useKeepAliveForReplication;
  }

  /**
   * Get the minimum keepalive ping interval, in seconds, that the replication server permits from
   * clients. Pings arriving more often than this are answered with GOAWAY ENHANCE_YOUR_CALM
   * "too_many_pings". Must be <= the primary's client keepalive time ({@link
   * ReplicationServerClient#REPLICATION_KEEP_ALIVE_TIME_SEC}).
   */
  public int getReplicationPermitKeepAliveTimeSec() {
    return replicationPermitKeepAliveTimeSec;
  }

  /**
   * Get the deadline for the primary to notify a replica of a new NRT point, <= 0 means no
   * deadline. Replicas that exceed the deadline are dropped by the primary, and re-register through
   * their keep alive thread. This must be larger than {@link #getReplicationRpcDeadlineMs()}, since
   * the replica fetches the copy state from the primary while handling the request.
   */
  public long getNewNRTPointDeadlineMs() {
    return newNRTPointDeadlineMs;
  }

  /**
   * Get the deadline for unary replication rpcs a replica makes to the primary (addReplicas,
   * getConnectedNodes, recvCopyState), <= 0 means no deadline.
   */
  public long getReplicationRpcDeadlineMs() {
    return replicationRpcDeadlineMs;
  }

  public DirectoryFactory.MMapGrouping getMMapGrouping() {
    return mmapGrouping;
  }

  public DirectoryFactory.MMapReadAdvice getMMapReadAdvice() {
    return mmapReadAdvice;
  }

  public IndexLiveSettings getLiveSettingsOverride(String indexName) {
    return indexLiveSettingsOverrides.getOrDefault(
        indexName, IndexLiveSettings.newBuilder().build());
  }

  public boolean getUseSeparateCommitExecutor() {
    return useSeparateCommitExecutor;
  }

  public boolean getRequireIdField() {
    return requireIdField;
  }

  public boolean getS3RefreshUpload() {
    return s3RefreshUpload;
  }

  public boolean getS3ReplicaRefreshDownload() {
    return s3ReplicaRefreshDownload;
  }

  /**
   * Get if the primary should notify replicas of a new NRT point only after it is uploaded to S3.
   * This is needed when replicas use s3ReplicaRefreshDownload, and requires s3RefreshUpload.
   */
  public boolean getS3RefreshNotifyAfterUpload() {
    return s3RefreshNotifyAfterUpload;
  }

  public IsolatedReplicaConfig getIsolatedReplicaConfig() {
    return isolatedReplicaConfig;
  }

  public SecurityConfig getSecurityConfig() {
    return securityConfig;
  }

  public HighAvailabilityConfig getHighAvailabilityConfig() {
    return highAvailabilityConfig;
  }

  /**
   * With high availability on, other processes find this one by its nodeName and hostName, so
   * neither may be blank (an unset {@code ${VAR}} is blank) or the default.
   */
  private static void checkHighAvailabilityIdentity(String nodeName, String hostName) {
    if (nodeName.isBlank() || DEFAULT_NODE_NAME.equals(nodeName)) {
      throw new IllegalArgumentException(
          "High availability requires a nodeName unique to each process; it must not be blank"
              + " or the default \""
              + DEFAULT_NODE_NAME
              + "\"");
    }
    if (hostName.isBlank() || DEFAULT_HOSTNAME.equals(hostName)) {
      throw new IllegalArgumentException(
          "High availability requires a hostName other processes can reach; it must not be"
              + " blank or the default \""
              + DEFAULT_HOSTNAME
              + "\"");
    }
  }

  /**
   * Substitute all sub strings of the form ${FOO} with the environment variable value env[FOO].
   * Variable names may only contain letters, numbers, and underscores. If a variable is not present
   * in the environment, it is substituted with an empty string.
   *
   * @param s string to make substitutions
   */
  private String substituteEnvVariables(String s) {
    String result = s;
    Matcher matcher = ENV_VAR_PATTERN.matcher(s);
    Set<String> foundVars = null;
    while (matcher.find()) {
      if (foundVars == null) {
        foundVars = new HashSet<>();
      }
      foundVars.add(matcher.group(1));
    }

    if (foundVars == null) {
      return result;
    }

    for (String envVar : foundVars) {
      String envStr = System.getenv(envVar);
      if (envStr == null) {
        envStr = "";
      }
      result = result.replaceAll("\\$\\{" + envVar + "}", envStr);
    }
    return result;
  }

  public long getMaxConnectionAgeForReplication() {
    return maxConnectionAgeForReplication;
  }

  public long getMaxConnectionAgeGraceForReplication() {
    return maxConnectionAgeGraceForReplication;
  }

  private static List<String> getPluginSearchPath(Object o) {
    List<String> paths = new ArrayList<>();
    if (o instanceof List<?> list) {
      for (Object item : list) {
        paths.add(item.toString());
      }
    } else {
      paths.add(o.toString());
    }
    return paths;
  }

  public Map<String, Map<String, Object>> getIngestionPluginConfigs() {
    try {
      return configReader.get(
          "pluginConfigs.ingestion",
          obj -> JsonUtils.convertValue(obj, IngestionPluginConfigs.class).getPluginConfigs());
    } catch (ConfigKeyNotFoundException e) {
      return Collections.emptyMap();
    }
  }
}
