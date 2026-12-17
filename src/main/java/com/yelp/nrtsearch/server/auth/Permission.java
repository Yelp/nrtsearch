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

/** Permission a caller needs on an index. Each permission includes the ones before it. */
public enum Permission {
  SEARCH,
  WRITE,
  ADMIN;

  /**
   * @param required permission an RPC needs
   * @return whether holding this permission satisfies {@code required}
   */
  public boolean implies(Permission required) {
    return compareTo(required) >= 0;
  }
}
