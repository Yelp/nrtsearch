# TLS, Authentication and Per-Index Authorization

**Status:** Accepted · **Tracking issue:** [#1076](https://github.com/Yelp/nrtsearch/issues/1076)

## Problem

NrtSearch has no transport security and no access control. Anyone who can reach a port can run any RPC, including `deleteIndex`. Today this is only safe inside a trusted network. Everything below is plaintext:

- Client port: the `LuceneServer` gRPC service.
- Replication port: the `ReplicationServer` gRPC service.
- Clients: `NrtsearchClient` (applications, CLI) and `ReplicationServerClient` (node to node).
- REST gateway: serves plain HTTP and dials the server insecurely.

## Goals

1. TLS on the client port, with optional mTLS.
2. mTLS between nodes on the replication port.
3. Caller authentication by API key or client certificate.
4. Per-index authorization with three permissions: `SEARCH` < `WRITE` < `ADMIN`.
5. Certificates and keys rotate without a restart.
6. Off by default. Existing clusters see no change.

## Non-goals

- Key-management APIs, OIDC/SSO, audit logs. A later plugin can add an identity provider.
- Field- or document-level security.
- Encryption at rest. Use the storage backend's encryption (e.g. S3 SSE).
- Fetching credentials from cloud APIs in core. Core reads files; other sources are plugins.

## Design

```
 app ──TLS + "authorization: Bearer <key>"──┐
 REST gw ──TLS (forwards Authorization)─────┤
                                            ▼
                  client port [TLS] → AuthInterceptor → LuceneServerImpl
                                         │ 1. authenticate → caller
                                         │ 2. authorize: (RPC, indices) vs grants
 primary ◄──────── mTLS, cluster CA ────────► replicas   (replication port)
```

### TLS

- Use grpc-java's `TlsServerCredentials` and `TlsChannelCredentials` with `AdvancedTlsX509KeyManager` and `AdvancedTlsX509TrustManager`, which re-read PEM files on an interval to pick up rotation.
- Client port: `clientAuth` is `NONE`, `OPTIONAL` or `REQUIRE`.
- Replication port: always mTLS, trusting only the cluster CA. Any certificate the CA signs is a node. Replicas call the primary and the primary calls replicas back, so both directions change. There's no hostname verification, since discovery may return IPs; the CA is the trust boundary.

### Authentication

A **caller** is a named identity in the callers file, such as `search-app`. It has one credential (an API key hash or a certificate subject) and a list of grants.

`AuthInterceptor` runs on the client port after the monitoring interceptor, so denied calls are still counted. It matches each call to a caller:

| Credential | Matched caller |
|---|---|
| `authorization: Bearer <key>` | The caller whose `apiKeySha256` equals the key's hash, compared in constant time |
| Client certificate | The caller whose `certSubject` matches the subject DN or a SAN |

No match returns `UNAUTHENTICATED`. `status`, `ready` and `metrics` are open by default so health checks and Prometheus keep working; the list is configurable.

### Authorization

- One explicit table maps every `LuceneServer` RPC to a permission and a way to read its index names:
  - `SEARCH`: `search`, `searchV2`, `searchStream`, `stats`.
  - `WRITE`: `addDocuments`, `delete`, `deleteByQuery`, `deleteAll`, `refresh`, `commit`.
  - `ADMIN`: everything else, including `custom` and the RPCs that have no index.
- A test fails if an RPC is missing from the table, so new RPCs can't skip authorization.
- Index names come from the request message, never from headers. They're checked on every message of a stream, because one `addDocuments` stream can target several indices.
- A grant is a list of index patterns (`*` wildcard) plus permissions. A missing grant returns `PERMISSION_DENIED`.

### Credential sources

TLS and auth live in core. Only where credentials come from is pluggable.

```
default:  files on disk ──► FileCredentialSource ──┐
plugin:   secrets manager ──► plugin source ───────┤ (in memory, no files)
                                                   ▼
             key/trust managers + callers ──► TLS + AuthInterceptor
```

`CredentialSource` supplies key and trust managers for each port plus the callers list, and signals when they change. `FileCredentialSource` is the default. The platform puts the files on the host: Kubernetes Secrets, cert-manager, Vault Agent, spiffe-helper. A `CredentialSourcePlugin` can register another source; `security.credentialSource` selects it.

### Configuration

```yaml
security:
  credentialSource: file           # default
  tls:                             # client port; absent = plaintext
    certFile: /etc/nrt/tls/tls.crt
    keyFile:  /etc/nrt/tls/tls.key
    caFile:   /etc/nrt/tls/ca.crt  # required when clientAuth != NONE
    clientAuth: OPTIONAL
  replicationTls:                  # absent = plaintext; always mTLS
    certFile: ...
    keyFile: ...
    caFile: ...
  auth:                            # absent = allow all
    enabled: true
    callersFile: /etc/nrt/auth/callers.yaml
    unauthenticatedMethods: [status, ready, metrics]
  allowPlaintextReplication: false
  reloadIntervalSeconds: 60
```

```yaml
# callers.yaml
callers:
  - name: search-app
    apiKeySha256: 9f86d0…
    grants: [{ indices: ["products", "orders-*"], permissions: [SEARCH] }]
  - name: indexer
    certSubject: "CN=indexer"
    grants: [{ indices: ["products"], permissions: [WRITE] }]
```

The server fails to start on a malformed callers file. A malformed file at reload is logged, and the last good one stays in use.

Auth without TLS follows Elasticsearch's model:
- **Replication port:** auth requires `replicationTls`. Its RPCs aren't authenticated, so plaintext replication would let any peer bypass auth. `allowPlaintextReplication: true` opts out when something else secures that port, e.g. a service mesh.
- **Client port:** auth without `tls` is allowed (mesh, localhost sidecar), but the server logs a warning at startup.

### Clients and gateway

- `NrtsearchClient` and the CLI get TLS and API-key options; `ClientTlsCredentials` builds TLS credentials for any gRPC client. Keys are sent as `CallCredentials` and are never logged.
- The REST gateway gets an optional HTTPS listener and TLS to the server. grpc-gateway already forwards `Authorization`.

## Alternatives

- **Service mesh only.** A mesh handles TLS, but it can't authorize per index without parsing protobuf bodies. Mesh users can leave this off.
- **Auth only in the REST gateway.** That leaves gRPC, the main API, open.
- **Built-in OIDC/JWT.** Identity providers vary too much. A plugin through the authenticator interface can add it later.

## Compatibility and rollout

- **No new state.** Certificates, key hashes and grants come from the credential source. Nothing is stored in the index, global state or remote storage.
- **Absent config means today's behavior.** No `tls` keeps the client port plaintext, no `replicationTls` keeps replication plaintext, and no `auth` allows every call.
- Each node reads its own callers file, so grants can briefly differ across nodes while an update propagates. When rotating a key, add the new one before removing the old.
- A port can't serve plaintext and TLS at once. Turning TLS on for an existing cluster means restarting all nodes; replicas recover from remote storage.
- Acceptance: TLS cost is measured and documented (`TlsBenchmark`: about 0.04 ms per search and 10-15% replication throughput over loopback); rotation is picked up without a restart; every RPC is in the permission table.

## Open questions

1. Should a temporary plaintext client port exist, so clients can migrate without a coordinated cutover?
2. Should plugins declare a permission per custom path, instead of `custom` always needing `ADMIN`?
3. Should `stats` need `SEARCH` or `ADMIN`?

## PR plan

Each PR is off by default and shippable on its own. Estimates count hand-written lines, tests included.

| # | Scope | Est. LOC | Depends on |
|---|---|---|---|
| 1 | `SecurityConfig`: parse and validate `security.*` | 200 | – |
| 2 | `CredentialSource` + file source (TLS); client-port TLS/mTLS with reload | 230 | 1 |
| 3 | Client and CLI TLS options | 150 | 2 |
| 4 | Replication-port mTLS, both directions | 250 | 2 |
| 5 | Callers list via `CredentialSource`: parse, hash, reload | 220 | 2 |
| 6 | `AuthInterceptor` authentication; unauthenticated allowlist; plaintext warning | 200 | 2, 5 |
| 7 | RPC → permission table + coverage test | 200 | – |
| 8 | Per-message authorization; denial metric | 200 | 6, 7 |
| 9 | Client API key; REST gateway TLS | 150 | 3, 8 |
| 10 | User docs and example configs | 150 | 9 |
| 11 | `CredentialSourcePlugin` hook | 100 | 5 |
| 12 | TLS benchmark | – | 4 |
