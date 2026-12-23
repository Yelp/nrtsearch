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
package com.yelp.nrtsearch.server.lease;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.type.LogicalType;
import java.io.IOException;

/**
 * Contents of the Primary lease.
 *
 * <p>{@code holder}, {@code epoch} and {@code sequence} are required, and {@code epoch} and {@code
 * sequence} must be integers, so a damaged record fails to parse instead of reading as a free lease
 * at epoch 0. A free lease has {@code "holder": null}.
 *
 * <p>All other fields, including ones added later, must be optional so that different versions can
 * read each other's records during a rolling deploy.
 *
 * @param holder current holder, or null if the lease is free
 * @param epoch increases by one on every takeover; the holder uses it as its PrimaryGen
 * @param sequence increases by one on every write, so every write has different content
 * @param updatedAtMs wall-clock time of the last write, for humans only; expiry never depends on it
 * @param token random per process, so a process can tell its own writes from those of another
 *     process with the same holder id; null on a free lease
 */
public record LeaseRecord(
    @JsonProperty(required = true) LeaseHolder holder,
    @JsonProperty(required = true) @JsonSetter(nulls = Nulls.FAIL) long epoch,
    @JsonProperty(required = true) @JsonSetter(nulls = Nulls.FAIL) long sequence,
    long updatedAtMs,
    String token) {

  private static final ObjectMapper OBJECT_MAPPER = createObjectMapper();

  private static ObjectMapper createObjectMapper() {
    ObjectMapper mapper =
        new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
            .configure(DeserializationFeature.ACCEPT_FLOAT_AS_INT, false);
    mapper
        .coercionConfigFor(LogicalType.Integer)
        .setCoercion(CoercionInputShape.String, CoercionAction.Fail)
        .setCoercion(CoercionInputShape.EmptyString, CoercionAction.Fail);
    return mapper;
  }

  /**
   * @return a free lease record
   */
  public static LeaseRecord freeLease(long epoch, long sequence, long updatedAtMs) {
    return new LeaseRecord(null, epoch, sequence, updatedAtMs, null);
  }

  /**
   * @return if no process holds the lease
   */
  @JsonIgnore
  public boolean isFree() {
    return holder == null;
  }

  /** Serialize to JSON bytes. */
  public byte[] toBytes() {
    try {
      return OBJECT_MAPPER.writeValueAsBytes(this);
    } catch (IOException e) {
      throw new IllegalStateException("Failed to serialize lease record", e);
    }
  }

  /**
   * Parse from JSON bytes. Unknown fields are ignored, so newer versions can add fields.
   *
   * @throws IOException if the bytes are not a valid lease record
   */
  public static LeaseRecord fromBytes(byte[] bytes) throws IOException {
    return OBJECT_MAPPER.readValue(bytes, LeaseRecord.class);
  }
}
