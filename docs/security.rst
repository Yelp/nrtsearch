Security
==========================

NrtSearch can encrypt traffic with TLS, authenticate callers by API key or client certificate, and limit each caller to the indices it has been granted. Everything is off by default: without a ``security`` section in the server configuration, the server runs exactly as before, in plaintext and allowing every call.

The design is in `docs/design/tls-and-auth.md <https://github.com/Yelp/nrtsearch/blob/main/docs/design/tls-and-auth.md>`_.

Configuration
-------------

.. code-block:: yaml

  security:
    tls:                         # client port; absent = plaintext
      certFile: /etc/nrt/tls/tls.crt
      keyFile: /etc/nrt/tls/tls.key
      caFile: /etc/nrt/tls/ca.crt  # required when clientAuth is not NONE
      clientAuth: OPTIONAL       # NONE, OPTIONAL or REQUIRE
    replicationTls:              # replication port; absent = plaintext; always mTLS
      certFile: /etc/nrt/tls/tls.crt
      keyFile: /etc/nrt/tls/tls.key
      caFile: /etc/nrt/tls/ca.crt
    auth:                        # absent or enabled: false = every call allowed
      enabled: true
      callersFile: /etc/nrt/auth/callers.yaml
      unauthenticatedMethods: [status, ready, metrics]

.. list-table:: ``security`` properties
   :widths: 30 50 20
   :header-rows: 1

   * - Property
     - Description
     - Default
   * - tls.certFile, tls.keyFile
     - PEM certificate chain and private key for the client port.
     - (required with tls)
   * - tls.caFile
     - PEM CA bundle used to verify client certificates.
     - none
   * - tls.clientAuth
     - Whether clients must present a certificate: ``NONE``, ``OPTIONAL`` or ``REQUIRE``.
     - NONE
   * - replicationTls.certFile, keyFile, caFile
     - Certificate, key and CA for the replication port. Nodes always verify each other, so all three are required.
     - (required with replicationTls)
   * - auth.enabled
     - Turns on authentication and per-index authorization on the client port.
     - false
   * - auth.callersFile
     - File listing the callers and their grants, see below.
     - (required with auth)
   * - auth.unauthenticatedMethods
     - LuceneServer methods allowed without credentials, such as health checks. Unknown names fail startup.
     - [status, ready, metrics]
   * - allowPlaintextReplication
     - Allow ``auth`` without ``replicationTls``. The replication port has no authentication, so this is only safe when something else secures it, such as a service mesh.
     - false
   * - reloadIntervalSeconds
     - How often certificates, keys and the callers file are re-read. At least 60.
     - 60
   * - credentialSource
     - Where credentials come from. ``file`` reads the files above.
     - file

A misconfigured ``security`` section fails startup with a message naming the problem. It never falls back to plaintext.

Certificates and keys
---------------------

- **Private keys must be unencrypted PKCS#8** (``-----BEGIN PRIVATE KEY-----``). PKCS#1 (``BEGIN RSA PRIVATE KEY``), SEC1 (``BEGIN EC PRIVATE KEY``) and encrypted keys fail startup with the fix in the message. To convert a key:

  .. code-block::

    openssl pkcs8 -topk8 -nocrypt -in tls.key -out tls.pkcs8.key

- **Files must not be world-readable.** The server refuses a private key or callers file that any local user can read. Group-readable is allowed.
- **Rotation needs no restart.** Replace the files and the server picks them up within ``reloadIntervalSeconds``. On Kubernetes, cert-manager and Secret updates do this automatically.
- **Watch expiry.** ``tls_certificate_expiry_timestamp_seconds{port="client"|"replication"}`` is each port's current certificate expiry, in Unix seconds. A failed reload keeps the previous certificate, so alert before it expires, for example on ``tls_certificate_expiry_timestamp_seconds - time() < 7 * 86400``.

On Kubernetes, mount Secrets with ``defaultMode: 0400``, or ``0440`` with ``fsGroup``. For cert-manager, set ``spec.privateKey.encoding: PKCS8`` on the Certificate, since cert-manager writes PKCS#1 by default.

Post-quantum key exchange
-------------------------

The server and CLI prefer hybrid post-quantum key exchange (``X25519MLKEM768``) on every TLS port, so traffic recorded today can't be decrypted later by a quantum computer. Peers without it fall back to ``x25519``, ``secp256r1`` or ``secp384r1``. The REST gateway gets the same from its Go TLS library.

- The groups come from the ``jdk.tls.namedGroups`` system property. To override them, set it yourself, for example ``JAVA_OPTS=-Djdk.tls.namedGroups=x25519,secp256r1``.
- Java applications using ``NrtsearchClient`` need to set it themselves, before building any TLS channel: ``-Djdk.tls.namedGroups=X25519MLKEM768,x25519,secp256r1,secp384r1``. This needs grpc's bundled native TLS (``grpc-netty-shaded``). Clients on ``grpc-okhttp`` use the JDK's own TLS, which has no hybrid groups yet, so they keep using ``x25519``.
- Certificates are unchanged. Post-quantum signatures matter only once a quantum computer can forge them in real time, and most CAs can't issue them yet.

Replication
-----------

With ``replicationTls``, nodes use mTLS in both directions: replicas connect to the primary, and the primary connects back to each replica. Peers are trusted when the configured CA signed their certificate. Hostnames are not checked, since discovery may return IP addresses.

A port can't serve plaintext and TLS at once, so turning on ``replicationTls`` for an existing cluster means restarting all its nodes. Replicas recover their index from remote storage or the primary.

Callers
-------

Each caller has a name, one credential (an API key or a certificate subject), and grants:

.. code-block:: yaml

  callers:
    - name: search-app
      apiKeySha256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
      grants:
        - indices: [products, "orders-*"]
          permissions: [SEARCH]
    - name: indexer
      certSubject: "CN=indexer"
      grants:
        - indices: [products]
          permissions: [WRITE]
    - name: ops
      apiKeySha256: "..."
      grants:
        - indices: ["*"]
          permissions: [ADMIN]

- **API keys** are stored only as the lowercase hex SHA-256 of the key. Generate random keys, since a plain hash is only safe for keys that can't be guessed:

  .. code-block::

    KEY=$(openssl rand -hex 32)
    printf %s "$KEY" | sha256sum   # value for apiKeySha256 (shasum -a 256 on macOS)

- **certSubject** matches the client certificate's subject DN or one of its DNS or URI SANs, such as a SPIFFE ID. DNs are compared in canonical form, so spacing and case don't matter.
- Unknown keys, duplicate names or credentials, and values YAML reads as numbers are rejected, so a typo can't silently drop a grant. Quote hashes and other values that look like numbers.
- The file is re-read when it changes. An invalid file at reload is logged and the previous callers stay in use. Removing a caller revokes it without a restart.

Authentication
--------------

A call is matched to a caller by its ``authorization: Bearer <key>`` header or, if it sends no key, by its client certificate. A call that sends a key is checked only by that key: a wrong key is rejected even if the certificate would match. Calls with no known caller get ``UNAUTHENTICATED``, except for ``unauthenticatedMethods``. Proto reflection needs a known caller.

Without ``tls``, API keys travel in plaintext and the server logs a warning at startup.

Authorization
-------------

Permissions are ``SEARCH``, ``WRITE`` and ``ADMIN``. Each includes the ones before it.

- ``SEARCH``: search, searchV2, searchStream, stats.
- ``WRITE``: addDocuments, delete, deleteByQuery, deleteAll, refresh, commit.
- ``ADMIN``: everything else, such as createIndex, deleteIndex, settings and startIndex.

A grant applies to index names or patterns, where ``*`` matches any characters. The caller needs the method's permission on every index the request names, including indices referenced by cross-index queries anywhere in the request. Requests that name no index, such as globalState, indices and custom, need ``ADMIN`` on ``*``. ``unauthenticatedMethods`` need no grant.

Denied calls get ``PERMISSION_DENIED`` with the caller, permission and index, for example ``Caller reader lacks WRITE on index products``. The ``nrt_auth_denied_requests_total`` counter, with ``reason`` (``unauthenticated`` or ``permission_denied``) and ``method`` labels, counts rejected calls.

Clients
-------

The CLI takes TLS flags before the command:

.. code-block::

  export NRTSEARCH_API_KEY=...       # preferred over --apiKey, which shows up in ps
  nrtsearch_client --tlsCaFile ca.crt [--tlsCertFile client.crt --tlsKeyFile client.key] \
    [--tlsAuthority name-in-cert] indices

``--tls`` uses TLS with the JVM's trusted CAs. The replication commands (``writeNRT``, ``currSearcherVer``) use the same files for the replication port when given ``--replicationTls``.

From Java, build credentials with ``ClientTlsCredentials.create(caFile, certFile, keyFile)`` and add an API key to any stub with ``stub.withCallCredentials(new ApiKeyCredentials(key))``.

The REST gateway forwards the HTTP ``Authorization`` header, so API keys need no gateway settings. TLS is set with environment variables, and the gateway reads its certificates once at startup:

.. list-table:: REST gateway
   :widths: 45 55
   :header-rows: 1

   * - Variable
     - Description
   * - NRTSEARCH_GATEWAY_TLS
     - ``true`` to connect to the server over TLS with the system CAs.
   * - NRTSEARCH_GATEWAY_TLS_CA_FILE
     - CA bundle for the server certificate; implies TLS.
   * - NRTSEARCH_GATEWAY_TLS_CERT_FILE, NRTSEARCH_GATEWAY_TLS_KEY_FILE
     - Client certificate for mTLS.
   * - NRTSEARCH_GATEWAY_TLS_AUTHORITY
     - Name to verify in the server certificate, if it isn't ``localhost``.
   * - NRTSEARCH_GATEWAY_HTTPS_CERT_FILE, NRTSEARCH_GATEWAY_HTTPS_KEY_FILE
     - Serve HTTPS instead of HTTP.

Performance
-----------

TLS adds a fixed cost per request and per byte replicated. Measured over loopback on a laptop, which makes these upper bounds since there is no network latency to absorb them:

- Searches: about 0.04 ms added at p50 (0.41 to 0.45 ms). API-key auth adds little on top.
- Replication: 10-15% lower throughput (about 220 to 190 MB/s).

To measure your own hardware, run the benchmark, which prints a table and writes ``build/reports/tls-benchmark.md``:

.. code-block:: bash

  ./gradlew :test '-PincludePerfTests=*' --tests '*.TlsBenchmark'
