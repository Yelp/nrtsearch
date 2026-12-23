# Standalone Prometheus Metrics HTTP Server

**Status:** Proposed

## Problem

Today the only way to scrape NrtSearch metrics is the gRPC `metrics` RPC, which reaches Prometheus over HTTP through the REST gateway at `/status/metrics`. This has drawbacks:

- `MetricsHandler` takes `google.protobuf.Empty`, so it ignores Prometheus request parameters such as `name[]=` filtering.
- It always returns the Prometheus text format. It ignores the `Accept` header, so OpenMetrics and protobuf are never served, and it never compresses the response.
- Scrapes depend on the grpc-gateway process translating HTTP to gRPC, which adds a moving part and an extra hop.

## Goals

1. An opt-in HTTP server that serves the server's `PrometheusRegistry` on a port and bind address set in config.
2. Full Prometheus exposition: `name[]=` filtering, content negotiation (text, OpenMetrics, protobuf), and gzip.
3. Scrapes stay isolated from search and indexing load, as they are today.
4. Off by default. Existing deployments see no change.

## Non-goals

- TLS or authentication on the metrics port. It is plaintext. Operators limit access with the bind address and network policy.
- Health or status endpoints (`/status`, `/ready`) over plain HTTP.
- Removing or deprecating the gRPC `metrics` RPC or the gateway's `/status/metrics`.

## Design

### Implementation

Use the official `io.prometheus:prometheus-metrics-exporter-httpserver` artifact at the same version as the other Prometheus dependencies (`prometheus` in `gradle/libs.versions.toml`, currently 1.3.1). It is built on the JDK's `com.sun.net.httpserver` and needs no other dependencies. It already implements filtering, content negotiation, gzip and `?debug=`.

```java
HTTPServer.builder()
    .hostname(config.host())
    .port(config.port())
    .registry(prometheusRegistry)
    .executorService(executorFactory.getExecutor(ExecutorFactory.ExecutorType.METRICS))
    .buildAndStart();
```

The exporter serves metrics on `/metrics` and also serves `/` (a landing page) and `/-/healthy`. We accept these rather than subclass it to remove them.

Alternatives considered:

- **Hand-rolled JDK `HttpServer` with `PrometheusTextFormatWriter`.** This would mean reimplementing filtering, negotiation and gzip, which are the gaps this change exists to close.
- **Embedded Jetty or Netty HTTP.** A heavy dependency for one endpoint.

### Configuration

A new top-level `metricsServer` section. The name avoids clashing with the existing `threadPoolConfiguration.metrics.*` and S3 `metrics` keys.

```yaml
metricsServer:
  enabled: false   # opt-in
  host: 0.0.0.0    # bind address
  port: 9090       # 0 binds an ephemeral port (useful in tests)
```

| Property  | Type   | Default   | Description                                 |
|-----------|--------|-----------|---------------------------------------------|
| `enabled` | bool   | `false`   | Start the metrics HTTP server.              |
| `host`    | string | `0.0.0.0` | Address to bind.                            |
| `port`    | int    | `9090`    | Port to bind, 0–65535. 0 picks a free port. |

`MetricsServerConfig.fromConfig(YamlConfigReader)` builds the config, following the `QueryCacheConfig` and `SecurityConfig` pattern. `NrtsearchConfig.getMetricsServerConfig()` exposes it. Validation runs when the config loads: a port outside 0–65535 or a blank host throws `IllegalArgumentException`.

### Lifecycle

- **Start.** In `NrtsearchServer.start()`, start the server right after `registerMetrics(globalState)` and before the replication server. Index startup (restores, warming) begins once replication starts and can take minutes. Starting first lets bootstrap and download metrics be scraped while that runs. Log `Metrics server started, listening on <host>:<port>` with the bound port.
- **Threads.** Requests run on the existing `METRICS` executor, the one gRPC `metrics` calls use, so scrapes keep their isolation from the search and indexing pools.
- **Stop.** In `stop()`, close the metrics server after the gRPC servers shut down and before `credentialSource.close()` and plugin shutdown, so it keeps serving while the rest of the server drains.
- **Failure.** If the port can't be bound, `start()` throws `IOException` and startup fails. An opt-in port that doesn't come up should fail loudly.
- **Testing hook.** A `@VisibleForTesting getMetricsServerPort()` returns the bound port, or -1 when disabled.

### Unchanged

- The gRPC `metrics` RPC, `MetricsHandler`, the gateway's `/status/metrics`, and `metrics` in the default `unauthenticatedMethods`.
- What is registered in `PrometheusRegistry`, including metrics plugins.

## Testing

- `MetricsServerConfigTest`: defaults, explicit values, invalid port (negative, above 65535), blank host.
- `NrtsearchConfigTest`: the `metricsServer` section reaches `getMetricsServerConfig()`.
- A server test with `enabled: true, port: 0`:
  - `GET /metrics` returns 200 and includes `nrt_bootstrap_time`.
  - `GET /metrics?name[]=nrt_bootstrap_time` returns only that metric.
  - `Accept: application/openmetrics-text` gets an OpenMetrics content type.
- A test with the default config checks that no metrics server starts (`getMetricsServerPort()` is -1).

## Documentation

Add a `metricsServer` table to `docs/server_configuration.rst`. It says the port is plaintext, that the bind address should be chosen on purpose, and that the gRPC endpoint still works.
