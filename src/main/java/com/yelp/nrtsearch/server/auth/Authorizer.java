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

import com.yelp.nrtsearch.server.auth.Callers.Caller;
import com.yelp.nrtsearch.server.auth.Callers.Grant;
import com.yelp.nrtsearch.server.auth.RpcPermissions.Rule;
import java.util.List;

/**
 * Decides whether a caller may send one request message. Index RPCs need a grant matching every
 * target index; cluster-level RPCs need a grant on {@code *}.
 */
public final class Authorizer {
  private static final String ALL_INDICES = "*";

  private Authorizer() {}

  /**
   * @param caller authenticated caller
   * @param rule the RPC's rule, or null if the RPC has none
   * @param message one request message
   * @param earlierMessageAllowed whether an earlier message of the same call was allowed; a stream
   *     message that names no index continues that one
   * @return null if allowed, otherwise the reason for the denial, naming no grants
   */
  public static String check(
      Caller caller, Rule rule, Object message, boolean earlierMessageAllowed) {
    if (rule == null) {
      return "no permission rule for this method";
    }
    Permission required = rule.permission();
    if (rule.isClusterLevel()) {
      return hasPermission(caller, required, null)
          ? null
          : deny(caller, required, "all indices (*)");
    }
    List<String> indices = rule.indices().apply(message);
    if (indices.isEmpty()) {
      return earlierMessageAllowed ? null : "request names no index";
    }
    for (String index : indices) {
      if (!hasPermission(caller, required, index)) {
        return deny(caller, required, "index " + (index.isEmpty() ? "(unset)" : index));
      }
    }
    return null;
  }

  private static String deny(Caller caller, Permission required, String target) {
    return "Caller " + caller.name() + " lacks " + required + " on " + target;
  }

  /** With index null, only a grant on {@code *} counts. */
  private static boolean hasPermission(Caller caller, Permission required, String index) {
    for (Grant grant : caller.grants()) {
      if (grant.permissions().stream().noneMatch(p -> p.implies(required))) {
        continue;
      }
      for (String pattern : grant.indices()) {
        if (index == null ? pattern.equals(ALL_INDICES) : globMatches(pattern, index)) {
          return true;
        }
      }
    }
    return false;
  }

  /** {@code *} matches any run of characters, including none. No regex, as this runs per call. */
  static boolean globMatches(String pattern, String value) {
    int p = 0;
    int v = 0;
    int star = -1;
    int starValue = 0;
    while (v < value.length()) {
      if (p < pattern.length() && pattern.charAt(p) == '*') {
        star = p++;
        starValue = v;
      } else if (p < pattern.length() && pattern.charAt(p) == value.charAt(v)) {
        p++;
        v++;
      } else if (star >= 0) {
        p = star + 1;
        v = ++starValue;
      } else {
        return false;
      }
    }
    while (p < pattern.length() && pattern.charAt(p) == '*') {
      p++;
    }
    return p == pattern.length();
  }
}
