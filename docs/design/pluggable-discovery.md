# Pluggable Node Discovery

**Status:** Draft

## Problem

nrtsearch supports exactly two discovery mechanisms, hard-coded at every call site:

- **Fixed host/port**: `ManagedChannelBuilder.forAddress`.
- **Discovery file**: a JSON list of `Node`s, re-read on an interval.

They are used in two places:

1. **Clientlib**: `NrtSearchClient.Builder(HostPort | NodeAddressFile)` and `LuceneServerStubBuilder`,
   backed by `NodeAddressesFileNameResolverProvider` / `NodeAddressFileNameResolver`.
2. **Replica → primary**: `indexStartConfig.primaryDiscovery.{host,port,file}` and
   `StartIndexRequest.{primaryAddress,port,primaryDiscoveryFile}`. These are consumed by
   `StartIndexProcessor`, which picks between four `ReplicationServerClient` constructors (two
   modes, each with a plaintext and a TLS version), backed by
   `PrimaryFileNameResolverProvider` / `PrimaryFileNameResolver`.

Adding a new mechanism (Kubernetes, Consul, an internal registry, ...) means changing nrtsearch
itself. The goal is general extensibility: third parties can provide a discovery implementation
without changing nrtsearch, and one implementation works for both clients and replicas.

## Goals

- One nrtsearch-level discovery abstraction, shared by the clientlib and the server.
- Implementations are selected by the scheme of a target URI.
- The server loads implementations through its plugin system. Clientlib users pass them in code.
- The existing host/port and file modes become built-in implementations. Their behavior,
  config keys, proto fields and public APIs keep working.
- gRPC internals (`NameResolver`, `EquivalentAddressGroup`) stay out of the public contract.

## Non-goals

- Any concrete third-party backend (k8s, Consul, ...).
- Role-aware providers. Providers are not told whether they are discovering clients or a primary.
- Weighted or locality-aware load balancing.
- Removing deprecated APIs.

## Design

### 1. Core abstraction (clientlib)

Package: `com.yelp.nrtsearch.clientlib.discovery`. The server already depends on the clientlib,
so both sides share these types.

```java
/** Watches one discovery target and reports the nodes behind it. */
public interface NodeDiscovery extends Closeable {
  /** Called exactly once. The listener may be invoked from any thread. */
  void start(Listener listener);

  @Override
  void close();

  interface Listener {
    /** The full current node set, not a diff. */
    void onNodes(List<Node> nodes);

    /** A temporary failure. The adapter keeps the last good set. */
    void onError(Throwable error);
  }
}

/** Creates NodeDiscovery instances for one URI scheme. Static config is supplied at construction. */
public interface NodeDiscoveryProvider {
  /** URI scheme handled by this provider, e.g. "file", "host", "k8s". */
  String getScheme();

  /** Create a discovery for the target. Throws IllegalArgumentException for an invalid target. */
  NodeDiscovery create(URI target);

  /**
   * Authority for the channel (TLS / :authority header), or null to use the caller's default.
   * Defaults to null: a URI authority such as "ns" in k8s://ns/svc is usually not a hostname.
   */
  default String getAuthority(URI target) {
    return null;
  }
}

/** Convenience base for poll-based backends. */
public abstract class PollingNodeDiscovery implements NodeDiscovery {
  protected PollingNodeDiscovery(Duration interval);

  /** Return the current node set. Exceptions are reported through onError. */
  protected abstract List<Node> poll() throws Exception;
}
```

`PollingNodeDiscovery` polls once right away when `start` is called, then on a daemon scheduled
executor at `interval`. It reports `onNodes` only when the result differs from the last one it
reported. `close()` stops the executor.

Two-level split: a **provider** is built once with heavy, static config (credentials, endpoints,
poll intervals). A **target URI** says *what* to discover and is light enough to fit in a single
config value or proto field.

### 2. gRPC adapter (clientlib, internal)

`DiscoveryNameResolverProvider` extends `io.grpc.NameResolverProvider`. It wraps one
`NodeDiscoveryProvider` and one `DiscoveryPolicy`, and is attached to each channel through
`ManagedChannelBuilder.nameResolverFactory(...)`. It is never registered globally, so separate
clients in one JVM can't interfere with each other.

Its `NameResolver`:

- creates the `NodeDiscovery` in `start()` and closes it in `shutdown()`;
- runs every callback on gRPC's `SynchronizationContext`, so implementations may call the
  listener from any thread;
- applies the policy, then skips sets that haven't changed;
- turns nodes into one `EquivalentAddressGroup` per `InetSocketAddress(host, port)`;
- on `onError`, calls the gRPC `listener.onError(Status.UNAVAILABLE...)` only if no good set has
  been reported yet. Otherwise it keeps the last good set and logs at WARN, rate-limited;
- returns `getServiceAuthority()` from `provider.getAuthority(target)`, falling back to `""`.

**`DiscoveryPolicy`** keeps the behavior that differs by consumer out of implementations:

| Policy    | Behavior |
|-----------|----------|
| `CLIENT`  | An empty set is ignored and the last known nodes are kept (matches `NodeAddressFileNameResolver`). The first report is passed through even if it is empty. |
| `PRIMARY` | An optional port override (`> 0`) replaces every node's port. Exactly one node is passed through. Zero nodes or more than one are reported as an empty address list, meaning no primary (matches `PrimaryFileNameResolver`). |

### 3. Built-in providers and registry (clientlib)

- **`FileNodeDiscoveryProvider`** (`file`): a `PollingNodeDiscovery` that reads a JSON
  `List<Node>` with a given `ObjectMapper` and update interval. A file that can't be read or
  parsed is reported through `onError`. This replaces the file-reading logic of both
  `NodeAddressFileNameResolver` and `PrimaryFileNameResolver`.
- **`HostNodeDiscoveryProvider`** (`host`): `host://h:p` reports the single node `(h, p)` once.
  `getAuthority` returns `h:p`, so TLS hostname verification behaves like `forAddress`.

**`DiscoveryRegistry`** maps scheme → `NodeDiscoveryProvider`.

- `register(provider)` fails on a duplicate scheme.
- `resolve(String target)` parses the target as a URI. If there is no scheme (a bare path), it is
  treated as `file`, so `/path/nodes.json` becomes `file:///path/nodes.json`. An unknown scheme
  throws `IllegalArgumentException`.

The existing `NodeAddressesFileNameResolverProvider`, `NodeAddressFileNameResolver`,
`PrimaryFileNameResolverProvider` and `PrimaryFileNameResolver` stay unchanged apart from being
marked `@Deprecated`. They are not rewritten as wrappers, so their unit tests keep passing as
they are. No production path uses them anymore: every caller moves to the adapter plus the file
provider.

**Behavior change on read errors.** When a primary discovery file can't be read or parsed after
a primary has been found (for example, while the file is being rewritten), the last primary is
now kept. Before, the replica dropped the primary until the next good read. Before any good
read, RPCs still fail with `UNAVAILABLE`, as they did when an empty address list was reported.

### 4. Server integration

**Plugin interface**: `com.yelp.nrtsearch.server.plugins.DiscoveryPlugin`

```java
public interface DiscoveryPlugin {
  /** Providers this plugin contributes. Each reads its static config from the server config. */
  Iterable<NodeDiscoveryProvider> getDiscoveryProviders(NrtsearchConfig config);
}
```

By convention, a provider reads its settings from a config block it owns, `discovery.<scheme>.*`.

**`DiscoveryProviderCreator`** follows the `PrimaryLeaseCreator` pattern. It is a singleton,
initialized during server startup alongside the other plugin creators. It owns a
`DiscoveryRegistry`:

1. Register the built-in `file` provider, using `discoveryFileUpdateIntervalMs` (the existing key
   is kept), and the built-in `host` provider.
2. Register the providers from each `DiscoveryPlugin`. A duplicate scheme fails startup with an
   error naming both sources.

**Config**: new key `indexStartConfig.primaryDiscovery.target` (string, default `""`).

**Proto**: new field `StartIndexRequest.primaryDiscoveryTarget = 8`.

**Resolving the target.** The same logic applies to config (`IndexStartConfig`) and to requests:

| Inputs set | Effective target | Port override |
|---|---|---|
| `target` | `target` | `port` if `> 0` |
| `host` (+ `port`) | `host://host:port` | none |
| `file` | the file path (resolved as `file`) | `port` if `> 0` |
| none | no primary client (log and return null, as today) | |
| more than one of target / host / file | error | |

- In `IndexStartConfig`, a conflict in `REPLICA` mode throws `IllegalArgumentException`, so
  startup fails. Other modes don't use these settings and aren't checked.
- For `StartIndexRequest`, a conflict fails the request with `INVALID_ARGUMENT`. Today the
  request quietly prefers `primaryAddress` over `primaryDiscoveryFile`. Clients that set both
  will now get an error, and the release notes must call this out.
- `BackendGlobalState` copies `target` into the request it builds, along with the existing
  fields.

**`ReplicationServerClient`** gets one new constructor:

```java
public ReplicationServerClient(
    URI target,
    NodeDiscoveryProvider provider,
    int portOverride,
    long deadlineMs,
    ChannelCredentials credentials /* nullable = plaintext */);
```

- It builds the channel with `forTarget(target)` (plaintext) or
  `Grpc.newChannelBuilder(target, credentials)` (TLS), sets
  `nameResolverFactory(new DiscoveryNameResolverProvider(provider, PRIMARY(portOverride)))` and
  `maxInboundMessageSize`.
- With TLS, if `provider.getAuthority(target)` is null or empty, it calls
  `overrideAuthority("nrtsearch-primary")`, the same as the current file-over-TLS path. Peers are
  trusted by CA.
- `getDiscoveryFile()` returns the target string for non-`host` targets, and `getHost()` /
  `getPort()` keep their current meaning for `host` targets.
- The existing `host/port` constructors are left as they are. The `DiscoveryFileAndPort`
  constructors are deprecated and delegate to the new one.

**`StartIndexProcessor`**: `getPrimaryClientForRequest` and `getTlsPrimaryClientForRequest`
collapse into one method:

1. Work out the target using the table above.
2. Get the provider from `DiscoveryProviderCreator`. An unknown scheme fails with
   `INVALID_ARGUMENT`.
3. Build a `ReplicationServerClient` with `replicationCredentials`, which may be null.

### 5. Clientlib API

- A new `NrtSearchClient.Builder.DiscoveryTarget(String target, NodeDiscoveryProvider... extra)`
  and a matching `Builder(DiscoveryTarget)` constructor.
- `LuceneServerStubBuilder` gets an equivalent target-based factory.
- Each builder makes its own `DiscoveryRegistry`: the built-in `file` provider, using the
  builder's `ObjectMapper` and the default 10s interval, the `host` provider, and then the
  `extra` providers.
- The channel uses `forTarget(target)`, `defaultLoadBalancingPolicy("round_robin")` and
  `nameResolverFactory(new DiscoveryNameResolverProvider(provider, CLIENT))`.
- An invalid URI or unknown scheme throws `IllegalArgumentException` from the builder.
- The `HostPort` and `NodeAddressFile` constructors keep working unchanged. `NodeAddressFile` is
  reimplemented on `file://` with its configured interval. It is documented as "prefer
  `DiscoveryTarget`" but is not deprecated.

Example:

```java
NrtSearchClient client =
    new NrtSearchClient.Builder(
            new DiscoveryTarget("consul://search-prod", new ConsulDiscoveryProvider(consul)))
        .build();
```

### 6. Error handling summary

| Situation | Behavior |
|---|---|
| Invalid URI or unknown scheme | Fails fast: builder exception (clientlib), startup failure (config), `INVALID_ARGUMENT` (request) |
| Duplicate scheme | Startup failure (server) or builder exception (clientlib) |
| `NodeDiscovery.start()` throws | Reported as `onError` |
| `onError` before the first good set | RPCs fail with `UNAVAILABLE`, and gRPC retries on resolver refresh |
| `onError` after a good set | Last good set kept, WARN log (rate-limited) |
| `PRIMARY` sees 0 or >1 nodes | Empty address list (no primary), as today |
| `CLIENT` sees an empty set after a non-empty one | Ignored, as today |

### 7. Testing

**Clientlib unit tests**
- Adapter: change detection; each `DiscoveryPolicy` rule; error before and after the first
  good set; callbacks from foreign threads; `shutdown` closes the discovery; authority.
- `PollingNodeDiscovery`: interval, change-only reporting, exceptions mapped to `onError`,
  `close` stops polling.
- `FileNodeDiscoveryProvider`: port the existing `PrimaryFileNameResolverTest` and
  `NodeNameResolverAndLoadBalancingTests` cases, proving the behavior is unchanged.
- `HostNodeDiscoveryProvider`: parsing and authority.
- `DiscoveryRegistry`: lookup, bare path → file, unknown scheme, duplicate scheme.
- `NrtSearchClient` with a `DiscoveryTarget` backed by an in-memory test provider: load balances
  across the nodes and picks up changes.

**Server tests**
- `IndexStartConfigTest`: the `target` key, and conflict errors.
- `DiscoveryProviderCreator`: built-ins registered, a fake `DiscoveryPlugin` registered, and a
  duplicate scheme failing.
- `StartIndexProcessor`: target resolution table, `INVALID_ARGUMENT` on conflict or unknown
  scheme.
- Replication integration test: a replica finds the primary through an in-memory provider
  contributed by a test plugin. A primary switch is tested at the `ReplicationServerClient`
  level, by changing the provider's node set.
- `InMemoryNodeDiscoveryProvider` is a public clientlib class, usable for tests and by
  applications that manage node lists themselves.
- `ReplicationClientTlsTest`: one case using a target-based client.
- Existing discovery-file tests pass unchanged.

### 8. Documentation

- `docs/server_configuration.rst`: `primaryDiscovery.target`, the precedence/conflict rules, and
  the port override with targets.
- New page `docs/discovery_plugins.rst`: concepts (provider vs. target, policies), writing a
  `DiscoveryPlugin`, the `discovery.<scheme>.*` config convention, using a provider from the
  clientlib, and a short polling example.
- Proto comment on `primaryDiscoveryTarget`.
- Release note on the change to `StartIndexRequest` conflict handling.
