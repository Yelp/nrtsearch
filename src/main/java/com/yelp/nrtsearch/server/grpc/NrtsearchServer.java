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

import static com.yelp.nrtsearch.server.grpc.ReplicationServerClient.MAX_MESSAGE_BYTES_SIZE;

import com.google.api.HttpBody;
import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.protobuf.Any;
import com.google.protobuf.Empty;
import com.google.protobuf.util.JsonFormat;
import com.yelp.nrtsearch.server.analysis.AnalyzerCreator;
import com.yelp.nrtsearch.server.auth.AuthInterceptor;
import com.yelp.nrtsearch.server.concurrent.ExecutorFactory;
import com.yelp.nrtsearch.server.concurrent.LoggingUncaughtExceptionHandler;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.config.QueryCacheConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig.TlsConfig;
import com.yelp.nrtsearch.server.custom.request.CustomRequestProcessor;
import com.yelp.nrtsearch.server.field.FieldDefCreator;
import com.yelp.nrtsearch.server.handler.AddDocumentHandler;
import com.yelp.nrtsearch.server.handler.AddReplicaHandler;
import com.yelp.nrtsearch.server.handler.BackupWarmingQueriesHandler;
import com.yelp.nrtsearch.server.handler.CommitHandler;
import com.yelp.nrtsearch.server.handler.CopyFilesHandler;
import com.yelp.nrtsearch.server.handler.CreateIndexHandler;
import com.yelp.nrtsearch.server.handler.CreateSnapshotHandler;
import com.yelp.nrtsearch.server.handler.CustomHandler;
import com.yelp.nrtsearch.server.handler.DeleteAllDocumentsHandler;
import com.yelp.nrtsearch.server.handler.DeleteByQueryHandler;
import com.yelp.nrtsearch.server.handler.DeleteDocumentsHandler;
import com.yelp.nrtsearch.server.handler.DeleteIndexHandler;
import com.yelp.nrtsearch.server.handler.ForceMergeDeletesHandler;
import com.yelp.nrtsearch.server.handler.ForceMergeHandler;
import com.yelp.nrtsearch.server.handler.GetAllSnapshotIndexGenHandler;
import com.yelp.nrtsearch.server.handler.GetNodesInfoHandler;
import com.yelp.nrtsearch.server.handler.GetStateHandler;
import com.yelp.nrtsearch.server.handler.GlobalStateHandler;
import com.yelp.nrtsearch.server.handler.Handler;
import com.yelp.nrtsearch.server.handler.IndexStateHandler;
import com.yelp.nrtsearch.server.handler.IndicesHandler;
import com.yelp.nrtsearch.server.handler.LiveSettingsHandler;
import com.yelp.nrtsearch.server.handler.LiveSettingsV2Handler;
import com.yelp.nrtsearch.server.handler.MetricsHandler;
import com.yelp.nrtsearch.server.handler.NewNRTPointHandler;
import com.yelp.nrtsearch.server.handler.NodeInfoHandler;
import com.yelp.nrtsearch.server.handler.ReadyHandler;
import com.yelp.nrtsearch.server.handler.RecvCopyStateHandler;
import com.yelp.nrtsearch.server.handler.RecvRawFileHandler;
import com.yelp.nrtsearch.server.handler.RecvRawFileV2Handler;
import com.yelp.nrtsearch.server.handler.RefreshHandler;
import com.yelp.nrtsearch.server.handler.RegisterFieldsHandler;
import com.yelp.nrtsearch.server.handler.ReleaseSnapshotHandler;
import com.yelp.nrtsearch.server.handler.ReloadStateHandler;
import com.yelp.nrtsearch.server.handler.ReplicaCurrentSearchingVersionHandler;
import com.yelp.nrtsearch.server.handler.SearchHandler;
import com.yelp.nrtsearch.server.handler.SearchV2Handler;
import com.yelp.nrtsearch.server.handler.SendRawFileHandler;
import com.yelp.nrtsearch.server.handler.SettingsHandler;
import com.yelp.nrtsearch.server.handler.SettingsV2Handler;
import com.yelp.nrtsearch.server.handler.StartIndexHandler;
import com.yelp.nrtsearch.server.handler.StartIndexV2Handler;
import com.yelp.nrtsearch.server.handler.StatsHandler;
import com.yelp.nrtsearch.server.handler.StatusHandler;
import com.yelp.nrtsearch.server.handler.StopIndexHandler;
import com.yelp.nrtsearch.server.handler.UpdateFieldsHandler;
import com.yelp.nrtsearch.server.handler.WriteNRTPointHandler;
import com.yelp.nrtsearch.server.handler.stream.SearchStreamHandler;
import com.yelp.nrtsearch.server.highlights.HighlighterService;
import com.yelp.nrtsearch.server.ingestion.IngestionPluginUtils;
import com.yelp.nrtsearch.server.ingestion.Ingestor;
import com.yelp.nrtsearch.server.lease.PrimaryLeaseCreator;
import com.yelp.nrtsearch.server.logging.HitsLoggerCreator;
import com.yelp.nrtsearch.server.modules.NrtsearchModule;
import com.yelp.nrtsearch.server.monitoring.AuthMetrics;
import com.yelp.nrtsearch.server.monitoring.BootstrapMetrics;
import com.yelp.nrtsearch.server.monitoring.Configuration;
import com.yelp.nrtsearch.server.monitoring.DeadlineMetrics;
import com.yelp.nrtsearch.server.monitoring.DirSizeCollector;
import com.yelp.nrtsearch.server.monitoring.IndexMetrics;
import com.yelp.nrtsearch.server.monitoring.IndexingMetrics;
import com.yelp.nrtsearch.server.monitoring.MergeSchedulerCollector;
import com.yelp.nrtsearch.server.monitoring.NrtMetrics;
import com.yelp.nrtsearch.server.monitoring.NrtsearchMonitoringServerInterceptor;
import com.yelp.nrtsearch.server.monitoring.ProcStatCollector;
import com.yelp.nrtsearch.server.monitoring.QueryCacheCollector;
import com.yelp.nrtsearch.server.monitoring.S3ClientMetrics;
import com.yelp.nrtsearch.server.monitoring.S3DownloadStreamWrapper;
import com.yelp.nrtsearch.server.monitoring.SearchResponseCollector;
import com.yelp.nrtsearch.server.monitoring.ThreadPoolCollector;
import com.yelp.nrtsearch.server.monitoring.ThreadPoolCollector.RejectionCounterWrapper;
import com.yelp.nrtsearch.server.monitoring.TlsMetrics;
import com.yelp.nrtsearch.server.monitoring.WarmingMetrics;
import com.yelp.nrtsearch.server.plugins.IngestionPlugin;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.PluginsService;
import com.yelp.nrtsearch.server.remote.FileCompressorCreator;
import com.yelp.nrtsearch.server.remote.RemoteBackend;
import com.yelp.nrtsearch.server.rescore.RescorerCreator;
import com.yelp.nrtsearch.server.script.ScriptService;
import com.yelp.nrtsearch.server.search.FetchTaskCreator;
import com.yelp.nrtsearch.server.search.cache.NrtQueryCache;
import com.yelp.nrtsearch.server.search.collectors.CollectorCreator;
import com.yelp.nrtsearch.server.search.multiretriever.blender.BlenderCreator;
import com.yelp.nrtsearch.server.security.CredentialSource;
import com.yelp.nrtsearch.server.security.CredentialSource.Port;
import com.yelp.nrtsearch.server.security.FileCredentialSource;
import com.yelp.nrtsearch.server.similarity.SimilarityCreator;
import com.yelp.nrtsearch.server.state.GlobalState;
import com.yelp.nrtsearch.tools.cli.VersionProvider;
import io.grpc.BindableService;
import io.grpc.Grpc;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerCredentials;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.TlsServerCredentials;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.ProtoReflectionService;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import io.grpc.stub.StreamObserver;
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.io.File;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.QueryCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;

/** Server that manages startup/shutdown of a {@code NrtsearchServer} server. */
public class NrtsearchServer {
  private static final Logger logger = LoggerFactory.getLogger(NrtsearchServer.class.getName());
  private final RemoteBackend remoteBackend;
  private final PrometheusRegistry prometheusRegistry;
  private final PluginsService pluginsService;
  private final ExecutorFactory executorFactory;

  private Server server;
  private Server replicationServer;
  private LuceneServerImpl serverImpl;
  private CredentialSource credentialSource;
  private AuthInterceptor authInterceptor;
  private final NrtsearchConfig configuration;

  @Inject
  public NrtsearchServer(
      NrtsearchConfig configuration,
      RemoteBackend remoteBackend,
      PrometheusRegistry prometheusRegistry,
      ExecutorFactory executorFactory) {
    this.configuration = configuration;
    this.remoteBackend = remoteBackend;
    this.prometheusRegistry = prometheusRegistry;
    this.executorFactory = executorFactory;
    this.pluginsService = new PluginsService(configuration, remoteBackend, prometheusRegistry);
  }

  @VisibleForTesting
  @SuppressWarnings("deprecation")
  public void start() throws IOException {
    long startNs = System.nanoTime();
    List<Plugin> plugins = pluginsService.loadPlugins();
    credentialSource = createCredentialSource(configuration.getSecurityConfig());
    authInterceptor = createAuthInterceptor();

    serverImpl =
        new LuceneServerImpl(
            configuration, remoteBackend, prometheusRegistry, executorFactory, plugins);
    GlobalState globalState = serverImpl.getGlobalState();

    registerMetrics(globalState);

    if (configuration.getSecurityConfig().replicationTls().isPresent()) {
      // Set before the replication server starts, since that lets indices start.
      globalState.setReplicationChannelCredentials(
          credentialSource.channelCredentials(Port.REPLICATION));
      replicationServer = buildTlsReplicationServer(globalState).start();
    } else if (configuration.getMaxConcurrentCallsPerConnectionForReplication() != -1) {
      replicationServer =
          configureReplicationServer(
                  NettyServerBuilder.forPort(configuration.getReplicationPort()), configuration)
              .addService(
                  new ReplicationServerImpl(
                      globalState, configuration.getVerifyReplicationIndexId()))
              .executor(executorFactory.getExecutor(ExecutorFactory.ExecutorType.REPLICATIONSERVER))
              .maxInboundMessageSize(MAX_MESSAGE_BYTES_SIZE)
              .maxConcurrentCallsPerConnection(
                  configuration.getMaxConcurrentCallsPerConnectionForReplication())
              .maxConnectionAge(configuration.getMaxConnectionAgeForReplication(), TimeUnit.SECONDS)
              .maxConnectionAgeGrace(
                  configuration.getMaxConnectionAgeGraceForReplication(), TimeUnit.SECONDS)
              .build()
              .start();
    } else {
      replicationServer =
          configureReplicationServer(
                  ServerBuilder.forPort(configuration.getReplicationPort()), configuration)
              .addService(
                  new ReplicationServerImpl(
                      globalState, configuration.getVerifyReplicationIndexId()))
              .executor(executorFactory.getExecutor(ExecutorFactory.ExecutorType.REPLICATIONSERVER))
              .maxInboundMessageSize(MAX_MESSAGE_BYTES_SIZE)
              .build()
              .start();
    }
    logger.info(
        "Server started, listening on "
            + configuration.getReplicationPort()
            + " for replication messages");

    // Inform global state that the replication server is started, and it is safe to start indices
    globalState.replicationStarted(replicationServer.getPort());

    NrtsearchMonitoringServerInterceptor monitoringInterceptor =
        NrtsearchMonitoringServerInterceptor.create(
            Configuration.allMetrics()
                .withLatencyBuckets(configuration.getMetricsBuckets())
                .withPrometheusRegistry(prometheusRegistry));
    /* The port on which the server should run */
    GrpcServerExecutorSupplier executorSupplier = new GrpcServerExecutorSupplier(executorFactory);
    server =
        clientServerBuilder()
            // The last interceptor is invoked first
            .addService(luceneService(monitoringInterceptor))
            .addService(withAuth(ProtoReflectionServiceV1.newInstance()))
            .addService(withAuth(ProtoReflectionService.newInstance()))
            // Set executor supplier to use different thread pool for metrics method
            .callExecutor(executorSupplier)
            // We still need this executor to run tasks before the point when executorSupplier can
            // be called (https://github.com/grpc/grpc-java/issues/8274)
            .executor(executorSupplier.getGrpcExecutor())
            .maxInboundMessageSize(MAX_MESSAGE_BYTES_SIZE)
            .compressorRegistry(LuceneServerStubBuilder.COMPRESSOR_REGISTRY)
            .decompressorRegistry(LuceneServerStubBuilder.DECOMPRESSOR_REGISTRY)
            .build()
            .start();
    logger.info("Server started, listening on " + configuration.getPort() + " for messages");
    BootstrapMetrics.nrtsearchBootstrapTimer.set((System.nanoTime() - startNs) / 1_000_000_000.0);
  }

  @VisibleForTesting
  public void stop() {
    // Stop ingestion first, so ingestor threads don't outlive the server or write during shutdown.
    if (serverImpl != null) {
      serverImpl.stopIngestors();
    }
    if (server != null) {
      server.shutdown();
    }
    if (replicationServer != null) {
      replicationServer.shutdown();
    }
    if (credentialSource != null) {
      credentialSource.close();
    }
    pluginsService.shutdown();
  }

  /**
   * @return source for the ports with TLS, or null if every port is plaintext, so plaintext servers
   *     run none of this code
   */
  static CredentialSource createCredentialSource(SecurityConfig config) throws IOException {
    if (config.tls().isEmpty() && config.replicationTls().isEmpty() && config.auth().isEmpty()) {
      return null;
    }
    if (!"file".equals(config.credentialSource())) {
      throw new IllegalArgumentException("Unknown credentialSource: " + config.credentialSource());
    }
    try {
      return new FileCredentialSource(config);
    } catch (GeneralSecurityException e) {
      throw new IOException("Invalid TLS certificate or key", e);
    }
  }

  /** Without security.auth this returns null, and the client port is built as before. */
  private AuthInterceptor createAuthInterceptor() {
    SecurityConfig security = configuration.getSecurityConfig();
    if (security.auth().isEmpty()) {
      return null;
    }
    if (security.tls().isEmpty()) {
      logger.warn(
          "security.auth is enabled without security.tls, so API keys are sent in plaintext");
    }
    return new AuthInterceptor(credentialSource, security.auth().get().unauthenticatedMethods());
  }

  /** The LuceneServer service, with the auth interceptor when security.auth is set. */
  private ServerServiceDefinition luceneService(
      NrtsearchMonitoringServerInterceptor monitoringInterceptor) {
    // The last interceptor is invoked first: monitoring sees every call, including rejected ones.
    if (authInterceptor == null) {
      return ServerInterceptors.intercept(
          serverImpl, new NrtsearchHeaderInterceptor(), monitoringInterceptor);
    }
    return ServerInterceptors.intercept(
        serverImpl, authInterceptor, new NrtsearchHeaderInterceptor(), monitoringInterceptor);
  }

  /** Requires a known caller for the service when security.auth is set. */
  private ServerServiceDefinition withAuth(BindableService service) {
    return authInterceptor == null
        ? service.bindService()
        : ServerInterceptors.intercept(service, authInterceptor);
  }

  /** Same settings as the plaintext replication server in start(), with mTLS. */
  private Server buildTlsReplicationServer(GlobalState globalState) {
    ServerCredentials credentials =
        TlsServerCredentials.newBuilder()
            .keyManager(credentialSource.keyManager(Port.REPLICATION))
            .trustManager(credentialSource.trustManager(Port.REPLICATION).orElseThrow())
            .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
            .build();
    if (configuration.getMaxConcurrentCallsPerConnectionForReplication() != -1) {
      return configureReplicationServer(
              NettyServerBuilder.forPort(configuration.getReplicationPort(), credentials),
              configuration)
          .addService(
              new ReplicationServerImpl(globalState, configuration.getVerifyReplicationIndexId()))
          .executor(executorFactory.getExecutor(ExecutorFactory.ExecutorType.REPLICATIONSERVER))
          .maxInboundMessageSize(MAX_MESSAGE_BYTES_SIZE)
          .maxConcurrentCallsPerConnection(
              configuration.getMaxConcurrentCallsPerConnectionForReplication())
          .maxConnectionAge(configuration.getMaxConnectionAgeForReplication(), TimeUnit.SECONDS)
          .maxConnectionAgeGrace(
              configuration.getMaxConnectionAgeGraceForReplication(), TimeUnit.SECONDS)
          .build();
    }
    return configureReplicationServer(
            Grpc.newServerBuilderForPort(configuration.getReplicationPort(), credentials),
            configuration)
        .addService(
            new ReplicationServerImpl(globalState, configuration.getVerifyReplicationIndexId()))
        .executor(executorFactory.getExecutor(ExecutorFactory.ExecutorType.REPLICATIONSERVER))
        .maxInboundMessageSize(MAX_MESSAGE_BYTES_SIZE)
        .build();
  }

  /**
   * Apply keepalive enforcement settings to a replication server builder. Primaries ping replicas
   * every {@link ReplicationServerClient#REPLICATION_KEEP_ALIVE_TIME_SEC} seconds, including when
   * there are no active calls, when useKeepAliveForReplication is enabled. Without this, the grpc
   * defaults (5 minutes, no pings without calls) cause the server to respond with GOAWAY
   * ENHANCE_YOUR_CALM "too_many_pings", killing in flight replication streams.
   *
   * <p>The builder methods are called for their side effect and the original builder is returned,
   * so this works for both concrete builders (NettyServerBuilder) and wildcard typed builders
   * ({@code ServerBuilder<?>}).
   *
   * @param builder replication server builder
   * @param configuration server configuration
   * @return the same builder
   */
  @VisibleForTesting
  public static <T extends ServerBuilder<?>> T configureReplicationServer(
      T builder, NrtsearchConfig configuration) {
    builder.permitKeepAliveTime(
        configuration.getReplicationPermitKeepAliveTimeSec(), TimeUnit.SECONDS);
    builder.permitKeepAliveWithoutCalls(true);
    return builder;
  }

  /** Plaintext keeps the original builder; TLS only changes how the builder is created. */
  private ServerBuilder<?> clientServerBuilder() {
    Optional<TlsConfig> tls = configuration.getSecurityConfig().tls();
    if (tls.isEmpty()) {
      return ServerBuilder.forPort(configuration.getPort());
    }
    TlsServerCredentials.Builder credentials =
        TlsServerCredentials.newBuilder()
            .keyManager(credentialSource.keyManager(Port.CLIENT))
            .clientAuth(tls.get().clientAuth());
    credentialSource.trustManager(Port.CLIENT).ifPresent(credentials::trustManager);
    return Grpc.newServerBuilderForPort(configuration.getPort(), credentials.build());
  }

  /** Await termination on the main thread since the grpc library uses daemon threads. */
  private void blockUntilShutdown() throws InterruptedException {
    if (server != null) {
      server.awaitTermination();
    }
    if (replicationServer != null) {
      replicationServer.awaitTermination();
    }
    // After awaitTermination: a searchStream RPC only ends via its idle timeout, so stopping the
    // timeout scheduler earlier could keep awaitTermination from ever returning.
    if (serverImpl != null) {
      serverImpl.shutdown();
    }
  }

  /** Register prometheus metrics exposed by /status/metrics */
  private void registerMetrics(GlobalState globalState) {
    // register jvm metrics
    JvmMetrics.builder().register(prometheusRegistry);
    // register thread pool metrics
    prometheusRegistry.register(new ThreadPoolCollector());
    prometheusRegistry.register(RejectionCounterWrapper.rejectionCounter);
    // register bootstrap metrics
    BootstrapMetrics.register(prometheusRegistry);
    List<Port> tlsPorts = new ArrayList<>();
    if (configuration.getSecurityConfig().tls().isPresent()) {
      tlsPorts.add(Port.CLIENT);
    }
    if (configuration.getSecurityConfig().replicationTls().isPresent()) {
      tlsPorts.add(Port.REPLICATION);
    }
    if (!tlsPorts.isEmpty()) {
      TlsMetrics.register(prometheusRegistry, credentialSource, tlsPorts);
    }
    if (configuration.getSecurityConfig().auth().isPresent()) {
      AuthMetrics.register(prometheusRegistry);
    }
    // register nrt metrics
    NrtMetrics.register(prometheusRegistry);
    // register index metrics
    IndexMetrics.register(prometheusRegistry);
    // register query cache metrics
    prometheusRegistry.register(new QueryCacheCollector());
    // register deadline cancellation metrics
    DeadlineMetrics.register(prometheusRegistry);
    // register warming guardrail metrics
    WarmingMetrics.register(prometheusRegistry);
    // register directory size metrics
    prometheusRegistry.register(new DirSizeCollector(globalState));
    prometheusRegistry.register(new ProcStatCollector());
    prometheusRegistry.register(new MergeSchedulerCollector(globalState));
    prometheusRegistry.register(new SearchResponseCollector(globalState));
    // register Indexing metrics such as individual addDocument, updateDocValue latencies and qps
    IndexingMetrics.register(prometheusRegistry);
    S3DownloadStreamWrapper.register(prometheusRegistry);
    S3ClientMetrics.register(prometheusRegistry);
  }

  /** Main launches the server from the command line. */
  public static void main(String[] args) {
    System.exit(new CommandLine(new NrtsearchServerCommand()).execute(args));
  }

  @CommandLine.Command(
      name = "nrtsearch_server",
      mixinStandardHelpOptions = true,
      versionProvider = VersionProvider.class,
      description = "Start NRT search server")
  public static class NrtsearchServerCommand implements Callable<Integer> {
    @CommandLine.Parameters(
        arity = "0..1",
        paramLabel = "server_yaml_config_file",
        description =
            "Optional yaml config file. Defaults to <resources>/nrtsearch_default_config.yaml")
    private File optionalConfigFile;

    public Optional<File> maybeConfigFile() {
      return Optional.ofNullable(optionalConfigFile);
    }

    @Override
    public Integer call() throws Exception {
      Thread.setDefaultUncaughtExceptionHandler(LoggingUncaughtExceptionHandler.getInstance());
      NrtsearchServer server;
      try {
        Injector injector = Guice.createInjector(new NrtsearchModule(this));
        server = injector.getInstance(NrtsearchServer.class);
        server.start();

        Runtime.getRuntime()
            .addShutdownHook(
                new Thread(
                    () -> {
                      // Use stderr here since the logger may have been reset by its JVM shutdown
                      // hook.
                      logger.error("*** shutting down gRPC server since JVM is shutting down");
                      server.stop();
                      logger.error("*** server shut down");
                    }));
      } catch (Throwable t) {
        logger.error("Uncaught exception", t);
        throw t;
      }
      server.blockUntilShutdown();
      return 0;
    }
  }

  static class LuceneServerImpl extends LuceneServerGrpc.LuceneServerImplBase {
    private final JsonFormat.Printer protoMessagePrinter =
        JsonFormat.printer().omittingInsignificantWhitespace();
    private final GlobalState globalState;
    private static final Duration INGESTOR_STOP_TIMEOUT = Duration.ofSeconds(10);
    private final List<Ingestor> ingestors = new ArrayList<>();

    private final AddDocumentHandler addDocumentHandler;
    private final BackupWarmingQueriesHandler backupWarmingQueriesHandler;
    private final CommitHandler commitHandler;
    private final CreateIndexHandler createIndexHandler;
    private final CreateSnapshotHandler createSnapshotHandler;
    private final CustomHandler customHandler;
    private final DeleteAllDocumentsHandler deleteAllDocumentsHandler;
    private final DeleteByQueryHandler deleteByQueryHandler;
    private final DeleteDocumentsHandler deleteDocumentsHandler;
    private final DeleteIndexHandler deleteIndexHandler;
    private final ForceMergeDeletesHandler forceMergeDeletesHandler;
    private final ForceMergeHandler forceMergeHandler;
    private final GetAllSnapshotIndexGenHandler getAllSnapshotIndexGenHandler;
    private final GetStateHandler getStateHandler;
    private final GlobalStateHandler globalStateHandler;
    private final IndexStateHandler indexStateHandler;
    private final IndicesHandler indicesHandler;
    private final LiveSettingsHandler liveSettingsHandler;
    private final LiveSettingsV2Handler liveSettingsV2Handler;
    private final MetricsHandler metricsHandler;
    private final NodeInfoHandler nodeInfoHandler;
    private final ReadyHandler readyHandler;
    private final RefreshHandler refreshHandler;
    private final RegisterFieldsHandler registerFieldsHandler;
    private final ReleaseSnapshotHandler releaseSnapshotHandler;
    private final ReloadStateHandler reloadStateHandler;
    private final SearchHandler searchHandler;
    private final SearchStreamHandler searchStreamHandler;
    private final SearchV2Handler searchV2Handler;
    private final SettingsHandler settingsHandler;
    private final SettingsV2Handler settingsV2Handler;
    private final StartIndexHandler startIndexHandler;
    private final StartIndexV2Handler startIndexV2Handler;
    private final StatsHandler statsHandler;
    private final StatusHandler statusHandler;
    private final StopIndexHandler stopIndexHandler;
    private final UpdateFieldsHandler updateFieldsHandler;

    /**
     * Constructor used with newer state handling. Defers initialization of global state until after
     * extendable components.
     *
     * @param configuration server configuration
     * @param remoteBackend backend for persistent remote storage
     * @param prometheusRegistry metrics collector registry
     * @param executorFactory executor factory
     * @param plugins loaded plugins
     * @throws IOException
     */
    LuceneServerImpl(
        NrtsearchConfig configuration,
        RemoteBackend remoteBackend,
        PrometheusRegistry prometheusRegistry,
        ExecutorFactory executorFactory,
        List<Plugin> plugins)
        throws IOException {

      checkHighAvailabilityAvailable(configuration);
      DeadlineUtils.setCancellationEnabled(configuration.getDeadlineCancellation());

      initQueryCache(configuration);
      initMaxClauseCount(configuration);
      initExtendableComponents(configuration, plugins);

      this.globalState = GlobalState.createState(configuration, remoteBackend, executorFactory);

      // Initialize handlers
      initIngestionPlugin(globalState, plugins);
      addDocumentHandler = new AddDocumentHandler(globalState);
      backupWarmingQueriesHandler = new BackupWarmingQueriesHandler(globalState);
      commitHandler = new CommitHandler(globalState);
      createIndexHandler = new CreateIndexHandler(globalState);
      createSnapshotHandler = new CreateSnapshotHandler(globalState);
      customHandler = new CustomHandler(globalState);
      deleteAllDocumentsHandler = new DeleteAllDocumentsHandler(globalState);
      deleteByQueryHandler = new DeleteByQueryHandler(globalState);
      deleteDocumentsHandler = new DeleteDocumentsHandler(globalState);
      deleteIndexHandler = new DeleteIndexHandler(globalState);
      forceMergeDeletesHandler = new ForceMergeDeletesHandler(globalState);
      forceMergeHandler = new ForceMergeHandler(globalState);
      getAllSnapshotIndexGenHandler = new GetAllSnapshotIndexGenHandler(globalState);
      getStateHandler = new GetStateHandler(globalState);
      globalStateHandler = new GlobalStateHandler(globalState);
      indexStateHandler = new IndexStateHandler(globalState);
      indicesHandler = new IndicesHandler(globalState);
      liveSettingsHandler = new LiveSettingsHandler(globalState);
      liveSettingsV2Handler = new LiveSettingsV2Handler(globalState);
      metricsHandler = new MetricsHandler(prometheusRegistry);
      nodeInfoHandler = new NodeInfoHandler(globalState);
      readyHandler = new ReadyHandler(globalState);
      refreshHandler = new RefreshHandler(globalState);
      registerFieldsHandler = new RegisterFieldsHandler(globalState);
      releaseSnapshotHandler = new ReleaseSnapshotHandler(globalState);
      reloadStateHandler = new ReloadStateHandler(globalState);
      searchHandler = new SearchHandler(globalState);
      searchStreamHandler = new SearchStreamHandler(globalState);
      searchV2Handler = new SearchV2Handler(globalState, searchHandler);
      settingsHandler = new SettingsHandler(globalState);
      settingsV2Handler = new SettingsV2Handler(globalState);
      startIndexHandler = new StartIndexHandler(globalState);
      startIndexV2Handler = new StartIndexV2Handler(globalState);
      statsHandler = new StatsHandler(globalState);
      statusHandler = new StatusHandler();
      stopIndexHandler = new StopIndexHandler(globalState);
      updateFieldsHandler = new UpdateFieldsHandler(globalState);
    }

    /**
     * Stop the ingestors started by ingestion plugins, in parallel. Waits at most {@link
     * #INGESTOR_STOP_TIMEOUT} in total, so a slow or hung ingestor can't block shutdown, and a
     * failure doesn't stop the others. A stop() still running at the deadline isn't interrupted.
     */
    void stopIngestors() {
      if (ingestors.isEmpty()) {
        return;
      }
      ExecutorService stopper =
          Executors.newCachedThreadPool(
              r -> {
                Thread t = new Thread(r, "ingestor-stop");
                t.setDaemon(true);
                return t;
              });
      List<Future<?>> stops = new ArrayList<>();
      for (Ingestor ingestor : ingestors) {
        stops.add(
            stopper.submit(
                () -> {
                  ingestor.stop();
                  return null;
                }));
      }
      long deadline = System.nanoTime() + INGESTOR_STOP_TIMEOUT.toNanos();
      try {
        for (Future<?> stop : stops) {
          try {
            stop.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
          } catch (TimeoutException e) {
            logger.warn(
                "Ingestor didn't stop within {}; continuing shutdown", INGESTOR_STOP_TIMEOUT);
          } catch (ExecutionException e) {
            logger.warn("Failed to stop ingestor", e.getCause());
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } finally {
        // Don't interrupt a slow stop(): that could interrupt index writes. Its daemon thread ends
        // with the JVM, as ingestion threads always have.
        stopper.shutdown();
      }
    }

    /** Release resources held by handlers that own background threads. */
    void shutdown() {
      searchStreamHandler.shutdown();
    }

    private void initIngestionPlugin(GlobalState globalState, List<Plugin> plugins)
        throws IOException {
      for (Plugin plugin : plugins) {
        if (plugin instanceof IngestionPlugin ingestionPlugin) {
          ingestors.add(IngestionPluginUtils.initializeAndStart(ingestionPlugin, globalState));
        }
      }
    }

    @VisibleForTesting
    static void initQueryCache(NrtsearchConfig configuration) {
      QueryCacheConfig cacheConfig = configuration.getQueryCacheConfig();
      QueryCache queryCache = null;
      if (cacheConfig.getEnabled()) {
        queryCache =
            new NrtQueryCache(
                cacheConfig.getMaxQueries(),
                cacheConfig.getMaxMemoryBytes(),
                cacheConfig.getLeafPredicate(),
                cacheConfig.getSkipCacheFactor());
      }
      IndexSearcher.setDefaultQueryCache(queryCache);
    }

    /**
     * High availability indexing is still being built, so refuse to start with it enabled rather
     * than run part of it.
     *
     * @param configuration server configuration
     * @throws IllegalStateException if {@code highAvailability.enabled} is true
     */
    private static void checkHighAvailabilityAvailable(NrtsearchConfig configuration) {
      // TODO(HA task 1.2): remove this gate when the built-in S3 lease and lease elector are added
      if (configuration.getHighAvailabilityConfig().isEnabled()) {
        throw new IllegalStateException("High availability is not available in this build yet");
      }
    }

    @VisibleForTesting
    static void initMaxClauseCount(NrtsearchConfig configuration) {
      IndexSearcher.setMaxClauseCount(configuration.getMaxClauseCount());
    }

    private void initExtendableComponents(NrtsearchConfig configuration, List<Plugin> plugins) {
      // this block should be in alphabetical order
      AnalyzerCreator.initialize(configuration, plugins);
      BlenderCreator.initialize(configuration, plugins);
      CollectorCreator.initialize(configuration, plugins);
      CustomRequestProcessor.initialize(configuration, plugins);
      FetchTaskCreator.initialize(configuration, plugins);
      FieldDefCreator.initialize(configuration, plugins);
      FileCompressorCreator.initialize(configuration, plugins);
      HighlighterService.initialize(configuration, plugins);
      HitsLoggerCreator.initialize(configuration, plugins);
      PrimaryLeaseCreator.initialize(configuration, plugins);
      RescorerCreator.initialize(configuration, plugins);
      ScriptService.initialize(configuration, plugins);
      SimilarityCreator.initialize(configuration, plugins);
    }

    /** Get the global cluster state. */
    public GlobalState getGlobalState() {
      return globalState;
    }

    @Override
    public void createIndex(
        CreateIndexRequest req, StreamObserver<CreateIndexResponse> responseObserver) {
      Handler.handleUnaryRequest("createIndex", req, responseObserver, createIndexHandler);
    }

    @Override
    public void liveSettings(
        LiveSettingsRequest req, StreamObserver<LiveSettingsResponse> responseObserver) {
      Handler.handleUnaryRequest("liveSettings", req, responseObserver, liveSettingsHandler);
    }

    @Override
    public void liveSettingsV2(
        LiveSettingsV2Request req, StreamObserver<LiveSettingsV2Response> responseObserver) {
      Handler.handleUnaryRequest("liveSettingsV2", req, responseObserver, liveSettingsV2Handler);
    }

    @Override
    public void registerFields(
        FieldDefRequest fieldDefRequest, StreamObserver<FieldDefResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "registerFields", fieldDefRequest, responseObserver, registerFieldsHandler);
    }

    @Override
    public void updateFields(
        FieldDefRequest fieldDefRequest, StreamObserver<FieldDefResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "updateFields", fieldDefRequest, responseObserver, updateFieldsHandler);
    }

    @Override
    public void settings(
        SettingsRequest settingsRequest, StreamObserver<SettingsResponse> responseObserver) {
      Handler.handleUnaryRequest("settings", settingsRequest, responseObserver, settingsHandler);
    }

    @Override
    public void settingsV2(
        SettingsV2Request settingsRequest, StreamObserver<SettingsV2Response> responseObserver) {
      Handler.handleUnaryRequest(
          "settingsV2", settingsRequest, responseObserver, settingsV2Handler);
    }

    @Override
    public void startIndex(
        StartIndexRequest startIndexRequest, StreamObserver<StartIndexResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "startIndex", startIndexRequest, responseObserver, startIndexHandler);
    }

    @Override
    public void startIndexV2(
        StartIndexV2Request startIndexRequest,
        StreamObserver<StartIndexResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "startIndexV2", startIndexRequest, responseObserver, startIndexV2Handler);
    }

    @Override
    public StreamObserver<AddDocumentRequest> addDocuments(
        StreamObserver<AddDocumentResponse> responseObserver) {
      return addDocumentHandler.handle(responseObserver);
    }

    @Override
    public void refresh(
        RefreshRequest refreshRequest,
        StreamObserver<RefreshResponse> refreshResponseStreamObserver) {
      Handler.handleUnaryRequest(
          "refresh", refreshRequest, refreshResponseStreamObserver, refreshHandler);
    }

    @Override
    public void commit(
        CommitRequest commitRequest, StreamObserver<CommitResponse> commitResponseStreamObserver) {
      commitHandler.handle(commitRequest, commitResponseStreamObserver);
    }

    @Override
    public void stats(
        StatsRequest statsRequest, StreamObserver<StatsResponse> statsResponseStreamObserver) {
      Handler.handleUnaryRequest("stats", statsRequest, statsResponseStreamObserver, statsHandler);
    }

    @Override
    public void search(
        SearchRequest searchRequest, StreamObserver<SearchResponse> responseObserver) {
      searchHandler.handle(searchRequest, responseObserver);
    }

    @Override
    public void searchV2(
        SearchRequest searchRequest, StreamObserver<Any> searchResponseStreamObserver) {
      searchV2Handler.handle(searchRequest, searchResponseStreamObserver);
    }

    @Override
    public StreamObserver<StreamSearchRequest> searchStream(
        StreamObserver<StreamSearchResponse> responseObserver) {
      return searchStreamHandler.handle(responseObserver);
    }

    @Override
    public void delete(
        AddDocumentRequest addDocumentRequest,
        StreamObserver<AddDocumentResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "delete", addDocumentRequest, responseObserver, deleteDocumentsHandler);
    }

    @Override
    public void deleteByQuery(
        DeleteByQueryRequest deleteByQueryRequest,
        StreamObserver<AddDocumentResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "deleteByQuery", deleteByQueryRequest, responseObserver, deleteByQueryHandler);
    }

    @Override
    public void deleteAll(
        DeleteAllDocumentsRequest deleteAllDocumentsRequest,
        StreamObserver<DeleteAllDocumentsResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "deleteAll", deleteAllDocumentsRequest, responseObserver, deleteAllDocumentsHandler);
    }

    @Override
    public void deleteIndex(
        DeleteIndexRequest deleteIndexRequest,
        StreamObserver<DeleteIndexResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "deleteIndex", deleteIndexRequest, responseObserver, deleteIndexHandler);
    }

    @Override
    public void stopIndex(
        StopIndexRequest stopIndexRequest, StreamObserver<DummyResponse> responseObserver) {
      Handler.handleUnaryRequest("stopIndex", stopIndexRequest, responseObserver, stopIndexHandler);
    }

    @Override
    public void reloadState(
        ReloadStateRequest request, StreamObserver<ReloadStateResponse> responseObserver) {
      Handler.handleUnaryRequest("reloadState", request, responseObserver, reloadStateHandler);
    }

    @Override
    public void status(
        HealthCheckRequest request, StreamObserver<HealthCheckResponse> responseObserver) {
      Handler.handleUnaryRequest("status", request, responseObserver, statusHandler);
    }

    /**
     * Returns a valid response only if all indices in {@link GlobalState} are started or if any
     * index names are provided in {@link ReadyCheckRequest} returns a valid response if those
     * specific indices are started.
     */
    @Override
    public void ready(
        ReadyCheckRequest request, StreamObserver<HealthCheckResponse> responseObserver) {
      Handler.handleUnaryRequest("ready", request, responseObserver, readyHandler);
    }

    @Override
    public void createSnapshot(
        CreateSnapshotRequest createSnapshotRequest,
        StreamObserver<CreateSnapshotResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "createSnapshot", createSnapshotRequest, responseObserver, createSnapshotHandler);
    }

    @Override
    public void releaseSnapshot(
        ReleaseSnapshotRequest releaseSnapshotRequest,
        StreamObserver<ReleaseSnapshotResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "releaseSnapshot", releaseSnapshotRequest, responseObserver, releaseSnapshotHandler);
    }

    @Override
    public void getAllSnapshotIndexGen(
        GetAllSnapshotGenRequest request,
        StreamObserver<GetAllSnapshotGenResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "getAllSnapshotIndexGen", request, responseObserver, getAllSnapshotIndexGenHandler);
    }

    @Override
    public void backupWarmingQueries(
        BackupWarmingQueriesRequest request,
        StreamObserver<BackupWarmingQueriesResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "backupWarmingQueries", request, responseObserver, backupWarmingQueriesHandler);
    }

    @Override
    public void metrics(Empty request, StreamObserver<HttpBody> responseObserver) {
      Handler.handleUnaryRequest("metrics", request, responseObserver, metricsHandler);
    }

    @Override
    public void indices(IndicesRequest request, StreamObserver<IndicesResponse> responseObserver) {
      Handler.handleUnaryRequest("indices", request, responseObserver, indicesHandler);
    }

    @Override
    public void nodeInfo(
        NodeInfoRequest request, StreamObserver<NodeInfoResponse> responseStreamObserver) {
      Handler.handleUnaryRequest("nodeInfo", request, responseStreamObserver, nodeInfoHandler);
    }

    @Override
    public void globalState(
        GlobalStateRequest request, StreamObserver<GlobalStateResponse> responseObserver) {
      Handler.handleUnaryRequest("globalState", request, responseObserver, globalStateHandler);
    }

    @Override
    public void state(StateRequest request, StreamObserver<StateResponse> responseObserver) {
      Handler.handleUnaryRequest("state", request, responseObserver, getStateHandler);
    }

    @Override
    public void indexState(
        IndexStateRequest request, StreamObserver<IndexStateResponse> responseStreamObserver) {
      Handler.handleUnaryRequest("indexState", request, responseStreamObserver, indexStateHandler);
    }

    @Override
    public void forceMerge(
        ForceMergeRequest forceMergeRequest, StreamObserver<ForceMergeResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "forceMerge", forceMergeRequest, responseObserver, forceMergeHandler);
    }

    @Override
    public void forceMergeDeletes(
        ForceMergeDeletesRequest forceMergeRequest,
        StreamObserver<ForceMergeDeletesResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "forceMergeDeletes", forceMergeRequest, responseObserver, forceMergeDeletesHandler);
    }

    @Override
    public void custom(CustomRequest request, StreamObserver<CustomResponse> responseObserver) {
      Handler.handleUnaryRequest("custom", request, responseObserver, customHandler);
    }
  }

  static class ReplicationServerImpl extends ReplicationServerGrpc.ReplicationServerImplBase {
    private final AddReplicaHandler addReplicaHandler;
    private final CopyFilesHandler copyFilesHandler;
    private final GetNodesInfoHandler getNodesInfoHandler;
    private final NewNRTPointHandler newNRTPointHandler;
    private final RecvCopyStateHandler recvCopyStateHandler;
    private final RecvRawFileHandler recvRawFileHandler;
    private final RecvRawFileV2Handler recvRawFileV2Handler;
    private final ReplicaCurrentSearchingVersionHandler replicaCurrentSearchingVersionHandler;
    private final SendRawFileHandler sendRawFileHandler;
    private final WriteNRTPointHandler writeNRTPointHandler;

    public ReplicationServerImpl(GlobalState globalState, boolean verifyIndexId) {

      addReplicaHandler = new AddReplicaHandler(globalState, verifyIndexId);
      copyFilesHandler = new CopyFilesHandler(globalState, verifyIndexId);
      getNodesInfoHandler = new GetNodesInfoHandler(globalState);
      newNRTPointHandler = new NewNRTPointHandler(globalState, verifyIndexId);
      recvCopyStateHandler = new RecvCopyStateHandler(globalState, verifyIndexId);
      recvRawFileHandler = new RecvRawFileHandler(globalState, verifyIndexId);
      recvRawFileV2Handler = new RecvRawFileV2Handler(globalState, verifyIndexId);
      replicaCurrentSearchingVersionHandler =
          new ReplicaCurrentSearchingVersionHandler(globalState);
      sendRawFileHandler = new SendRawFileHandler(globalState);
      writeNRTPointHandler = new WriteNRTPointHandler(globalState);
    }

    @Override
    public void addReplicas(
        AddReplicaRequest addReplicaRequest,
        StreamObserver<AddReplicaResponse> responseStreamObserver) {
      Handler.handleUnaryRequest(
          "addReplicas", addReplicaRequest, responseStreamObserver, addReplicaHandler);
    }

    @Override
    public StreamObserver<RawFileChunk> sendRawFile(
        StreamObserver<TransferStatus> responseObserver) {
      return sendRawFileHandler.handle(responseObserver);
    }

    @Override
    public void recvRawFile(
        FileInfo fileInfoRequest, StreamObserver<RawFileChunk> rawFileChunkStreamObserver) {
      recvRawFileHandler.handle(fileInfoRequest, rawFileChunkStreamObserver);
    }

    @Override
    public StreamObserver<FileInfo> recvRawFileV2(
        StreamObserver<RawFileChunk> rawFileChunkStreamObserver) {
      return recvRawFileV2Handler.handle(rawFileChunkStreamObserver);
    }

    @Override
    public void recvCopyState(
        CopyStateRequest request, StreamObserver<CopyState> responseObserver) {
      Handler.handleUnaryRequest("recvCopyState", request, responseObserver, recvCopyStateHandler);
    }

    @Override
    public void copyFiles(CopyFiles request, StreamObserver<TransferStatus> responseObserver) {
      copyFilesHandler.handle(request, responseObserver);
    }

    @Override
    public void newNRTPoint(NewNRTPoint request, StreamObserver<TransferStatus> responseObserver) {
      Handler.handleUnaryRequest("newNRTPoint", request, responseObserver, newNRTPointHandler);
    }

    @Override
    public void writeNRTPoint(
        IndexName indexNameRequest, StreamObserver<SearcherVersion> responseObserver) {
      Handler.handleUnaryRequest(
          "writeNRTPoint", indexNameRequest, responseObserver, writeNRTPointHandler);
    }

    @Override
    public void getCurrentSearcherVersion(
        IndexName indexNameRequest, StreamObserver<SearcherVersion> responseObserver) {
      Handler.handleUnaryRequest(
          "getCurrentSearcherVersion",
          indexNameRequest,
          responseObserver,
          replicaCurrentSearchingVersionHandler);
    }

    @Override
    public void getConnectedNodes(
        GetNodesRequest getNodesRequest, StreamObserver<GetNodesResponse> responseObserver) {
      Handler.handleUnaryRequest(
          "getConnectedNodes", getNodesRequest, responseObserver, getNodesInfoHandler);
    }
  }
}
