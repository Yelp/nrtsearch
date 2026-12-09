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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.auth.Callers.Caller;
import com.yelp.nrtsearch.server.auth.Callers.Grant;
import java.util.List;
import java.util.Set;
import org.junit.Test;

public class CallersTest {
  private static final String KEY = "secret-key";
  private static final String KEY_HASH = Callers.sha256Hex(KEY);

  private static Callers parse(String... lines) {
    return Callers.parse(String.join("\n", lines));
  }

  private static void assertInvalid(String message, String... lines) {
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> parse(lines));
    assertTrue(e.getMessage(), e.getMessage().contains(message));
  }

  @Test
  public void testParse() {
    Callers callers =
        parse(
            "callers:",
            "  - name: search-app",
            "    apiKeySha256: \"" + KEY_HASH + "\"",
            "    grants: [{indices: [products, orders-*], permissions: [SEARCH]}]",
            "  - name: indexer",
            "    certSubject: CN=indexer",
            "    grants: [{indices: [products], permissions: [WRITE]}]");
    assertEquals(
        new Caller(
            "search-app",
            KEY_HASH,
            null,
            List.of(new Grant(List.of("products", "orders-*"), Set.of(Permission.SEARCH)))),
        callers.forApiKey(KEY).get());
    assertEquals("indexer", callers.forCertSubject("CN=indexer").get().name());
    assertTrue(callers.forApiKey("wrong-key").isEmpty());
    assertTrue(callers.forCertSubject("CN=other").isEmpty());
  }

  @Test
  public void testSha256Hex() {
    // printf %s abc | sha256sum
    assertEquals(
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        Callers.sha256Hex("abc"));
  }

  @Test
  public void testEmptyCallers() {
    assertTrue(parse("callers: []").forApiKey(KEY).isEmpty());
  }

  @Test
  public void testMissingCallersList() {
    assertInvalid("top-level callers list", "");
    assertInvalid("top-level callers list", "other: []");
    assertInvalid("Unknown top-level keys", "callers: []", "extra: 1");
  }

  @Test
  public void testUnknownKeysRejected() {
    assertInvalid(
        "Unknown caller key: permission",
        "callers:",
        "  - {name: a, certSubject: CN=a, permission: x}");
    assertInvalid(
        "Unknown grant key: permission",
        "callers:",
        "  - {name: a, certSubject: CN=a, grants: [{indices: [i], permission: [SEARCH]}]}");
  }

  @Test
  public void testCredentialRules() {
    assertInvalid("Caller name is required", "callers:", "  - {certSubject: CN=a}");
    assertInvalid("exactly one", "callers:", "  - {name: a}");
    assertInvalid(
        "exactly one",
        "callers:",
        "  - {name: a, certSubject: CN=a, apiKeySha256: \"" + KEY_HASH + "\"}");
    assertInvalid("64 lowercase hex", "callers:", "  - {name: a, apiKeySha256: abc}");
    assertInvalid(
        "64 lowercase hex",
        "callers:",
        "  - {name: a, apiKeySha256: \"" + KEY_HASH.toUpperCase() + "\"}");
  }

  @Test
  public void testUnquotedNumberRejected() {
    assertInvalid("quote it", "callers:", "  - {name: a, apiKeySha256: " + "1".repeat(64) + "}");
  }

  @Test
  public void testDuplicatesRejected() {
    assertInvalid(
        "Duplicate name",
        "callers:",
        "  - {name: a, certSubject: CN=a}",
        "  - {name: a, certSubject: CN=b}");
    assertInvalid(
        "Duplicate apiKeySha256",
        "callers:",
        "  - {name: a, apiKeySha256: \"" + KEY_HASH + "\"}",
        "  - {name: b, apiKeySha256: \"" + KEY_HASH + "\"}");
    assertInvalid(
        "Duplicate certSubject",
        "callers:",
        "  - {name: a, certSubject: CN=a}",
        "  - {name: b, certSubject: CN=a}");
  }

  @Test
  public void testGrantRules() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            parse(
                "callers:",
                "  - {name: a, certSubject: CN=a, grants: [{indices: [i], permissions: [READ]}]}"));
    assertInvalid(
        "needs indices and permissions",
        "callers:",
        "  - {name: a, certSubject: CN=a, grants: [{indices: [], permissions: [SEARCH]}]}");
  }

  @Test
  public void testDuplicateKeysRejected() {
    assertInvalid(
        "Invalid callers file",
        "callers:",
        "  - name: a",
        "    certSubject: CN=a",
        "    grants: [{indices: [i], permissions: [ADMIN]}]",
        "    grants: [{indices: [j], permissions: [SEARCH]}]");
  }

  @Test
  public void testNonStringListEntriesRejected() {
    assertInvalid(
        "quote it",
        "callers:",
        "  - {name: a, certSubject: CN=a, grants: [{indices: [007], permissions: [SEARCH]}]}");
    assertInvalid(
        "quote it",
        "callers:",
        "  - {name: a, certSubject: CN=a, grants: [{indices: [yes], permissions: [SEARCH]}]}");
    assertInvalid(
        "quote it",
        "callers:",
        "  - {name: a, certSubject: CN=a, grants: [{indices: [~], permissions: [SEARCH]}]}");
  }

  @Test
  public void testMalformedYamlIsIllegalArgument() {
    assertInvalid("Invalid callers file", "callers: [unclosed");
    assertInvalid("Unknown caller key", "callers:", "  - {name: a, certSubject: CN=a, ~: x}");
  }
}
