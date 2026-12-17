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
package com.yelp.nrtsearch.server.auth;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import javax.security.auth.x500.X500Principal;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.error.YAMLException;

/**
 * The callers allowed to use the server, parsed from the callers file. Each caller has one
 * credential, an API key hash or a certificate subject, and a list of grants. Immutable.
 *
 * <pre>{@code
 * callers:
 *   - name: search-app
 *     apiKeySha256: 9f86d081884c7d65...
 *     grants: [{ indices: ["products", "orders-*"], permissions: [SEARCH] }]
 *   - name: indexer
 *     certSubject: "CN=indexer"
 *     grants: [{ indices: ["products"], permissions: [WRITE] }]
 * }</pre>
 */
public final class Callers {
  private static final Pattern SHA256_HEX = Pattern.compile("[0-9a-f]{64}");
  private static final Set<String> CALLER_KEYS =
      Set.of("name", "apiKeySha256", "certSubject", "grants");
  private static final Set<String> GRANT_KEYS = Set.of("indices", "permissions");

  /**
   * @param indices index names or patterns, {@code *} matching any characters
   * @param permissions permissions on those indices
   */
  public record Grant(List<String> indices, Set<Permission> permissions) {
    public Grant {
      if (indices.isEmpty() || permissions.isEmpty()) {
        throw new IllegalArgumentException("A grant needs indices and permissions");
      }
      indices = List.copyOf(indices);
      permissions = Set.copyOf(permissions);
    }
  }

  /**
   * @param name caller name, used in logs and metrics
   * @param apiKeySha256 lowercase hex SHA-256 of the caller's API key, or null
   * @param certSubject client certificate subject DN or SAN, or null
   * @param grants what the caller may do
   */
  public record Caller(String name, String apiKeySha256, String certSubject, List<Grant> grants) {
    public Caller {
      if (name == null || name.isBlank()) {
        throw new IllegalArgumentException("Caller name is required");
      }
      if ((apiKeySha256 == null) == (certSubject == null)) {
        throw new IllegalArgumentException(
            "Caller " + name + " needs exactly one of apiKeySha256 and certSubject");
      }
      if (apiKeySha256 != null && !SHA256_HEX.matcher(apiKeySha256).matches()) {
        throw new IllegalArgumentException(
            "Caller " + name + " apiKeySha256 must be 64 lowercase hex characters");
      }
      grants = List.copyOf(grants);
    }
  }

  private final Map<String, Caller> byApiKeySha256;
  private final Map<String, Caller> byCertSubject;

  private Callers(List<Caller> callers) {
    Map<String, Caller> byName = new HashMap<>();
    Map<String, Caller> byKey = new HashMap<>();
    Map<String, Caller> bySubject = new HashMap<>();
    for (Caller caller : callers) {
      putUnique(byName, caller.name(), caller, "name");
      if (caller.apiKeySha256() != null) {
        putUnique(byKey, caller.apiKeySha256(), caller, "apiKeySha256");
      } else {
        putUnique(bySubject, normalizeSubject(caller.certSubject()), caller, "certSubject");
      }
    }
    byApiKeySha256 = Map.copyOf(byKey);
    byCertSubject = Map.copyOf(bySubject);
  }

  private static void putUnique(Map<String, Caller> map, String key, Caller caller, String field) {
    if (map.putIfAbsent(key, caller) != null) {
      throw new IllegalArgumentException(
          "Duplicate " + field + " for callers " + map.get(key).name() + " and " + caller.name());
    }
  }

  /**
   * Parse a callers file. Unknown keys are rejected, so a typo can't silently drop a grant.
   *
   * @param yaml file contents
   * @return parsed callers
   * @throws IllegalArgumentException if the file is invalid
   */
  public static Callers parse(String yaml) {
    LoaderOptions options = new LoaderOptions();
    // A repeated key would otherwise keep only its last value, e.g. dropping earlier grants.
    options.setAllowDuplicateKeys(false);
    Object root;
    try {
      root = new Yaml(new SafeConstructor(options)).load(yaml);
    } catch (YAMLException e) {
      throw new IllegalArgumentException("Invalid callers file: " + e.getMessage(), e);
    }
    if (!(root instanceof Map<?, ?> rootMap) || !(rootMap.get("callers") instanceof List<?> list)) {
      throw new IllegalArgumentException("Callers file must have a top-level callers list");
    }
    if (rootMap.size() != 1) {
      throw new IllegalArgumentException(
          "Unknown top-level keys in callers file: " + rootMap.keySet());
    }
    return new Callers(list.stream().map(Callers::parseCaller).toList());
  }

  private static Caller parseCaller(Object node) {
    Map<?, ?> map = asMap(node, CALLER_KEYS, "caller");
    Object grants = map.containsKey("grants") ? map.get("grants") : List.of();
    if (!(grants instanceof List<?> grantList)) {
      throw new IllegalArgumentException("grants must be a list");
    }
    return new Caller(
        asString(map.get("name")),
        asString(map.get("apiKeySha256")),
        asString(map.get("certSubject")),
        grantList.stream().map(Callers::parseGrant).toList());
  }

  private static Grant parseGrant(Object node) {
    Map<?, ?> map = asMap(node, GRANT_KEYS, "grant");
    List<String> indices = asStringList(map.get("indices"), "indices");
    Set<Permission> permissions = EnumSet.noneOf(Permission.class);
    for (String permission : asStringList(map.get("permissions"), "permissions")) {
      permissions.add(Permission.valueOf(permission));
    }
    return new Grant(indices, permissions);
  }

  private static Map<?, ?> asMap(Object node, Set<String> allowedKeys, String what) {
    if (!(node instanceof Map<?, ?> map)) {
      throw new IllegalArgumentException("Each " + what + " must be a map");
    }
    for (Object key : map.keySet()) {
      if (!(key instanceof String name) || !allowedKeys.contains(name)) {
        throw new IllegalArgumentException("Unknown " + what + " key: " + key);
      }
    }
    return map;
  }

  // Values YAML reads as numbers (e.g. an all-digit hash) are rejected rather than converted.
  private static String asString(Object value) {
    if (value != null && !(value instanceof String)) {
      throw new IllegalArgumentException("Expected a string, quote it: " + value);
    }
    return (String) value;
  }

  private static List<String> asStringList(Object value, String what) {
    if (!(value instanceof List<?> list)) {
      throw new IllegalArgumentException(what + " must be a list");
    }
    for (Object item : list) {
      if (!(item instanceof String)) {
        throw new IllegalArgumentException(what + " entries must be strings, quote it: " + item);
      }
    }
    return list.stream().map(String.class::cast).toList();
  }

  /**
   * Look up the caller for an API key. A map lookup by hash is safe: timing can reveal at most hash
   * prefixes, which don't help find a key.
   *
   * @param apiKey API key sent by the client
   * @return matching caller, or empty
   */
  public Optional<Caller> forApiKey(String apiKey) {
    return Optional.ofNullable(byApiKeySha256.get(sha256Hex(apiKey)));
  }

  /**
   * @param certSubject subject DN or SAN of the client certificate
   * @return matching caller, or empty
   */
  public Optional<Caller> forCertSubject(String certSubject) {
    return Optional.ofNullable(byCertSubject.get(normalizeSubject(certSubject)));
  }

  /**
   * Distinguished names are compared in canonical form, so {@code CN=a, O=b} matches {@code
   * cn=a,o=b}. Anything that isn't a DN, such as a DNS or URI SAN, is compared as written.
   */
  static String normalizeSubject(String subject) {
    if (!subject.contains("=")) {
      return subject;
    }
    try {
      return new X500Principal(subject).getName(X500Principal.CANONICAL);
    } catch (IllegalArgumentException e) {
      return subject;
    }
  }

  /**
   * @param apiKey API key
   * @return lowercase hex SHA-256, the form stored in the callers file
   */
  public static String sha256Hex(String apiKey) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(digest.digest(apiKey.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is required by the Java spec", e);
    }
  }
}
