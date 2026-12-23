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
package com.yelp.nrtsearch.server.remote.s3;

import com.yelp.nrtsearch.server.lease.LeaseRecord;
import com.yelp.nrtsearch.server.lease.LeaseStore;
import java.io.IOException;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * {@link LeaseStore} on S3, at {@code <serviceName>/_ha/primary_lease}. The ETag is the version.
 * Creates send {@code If-None-Match: *} and updates send {@code If-Match}; there is never an
 * unconditional write. Every call has a timeout, so a hung call can't outlast the renewal deadline.
 *
 * <p>Needs {@code s3:GetObject}, {@code s3:PutObject} and {@code s3:ListBucket}: without {@code
 * ListBucket}, S3 reports a missing lease as 403 instead of 404, so the first lease is never taken.
 */
public class S3LeaseStore implements LeaseStore {
  static final String LEASE_KEY_FORMAT = "%s/_ha/primary_lease";
  // Responses to a conditional PUT that mean it was not written. A 409 (racing conditional writes)
  // is an error instead, so the write stays pending and a later read settles it.
  private static final Set<Integer> NOT_WRITTEN = Set.of(404, 412);
  // A 404 that is a config error, not a missing lease
  private static final String NO_SUCH_BUCKET = "NoSuchBucket";

  private final S3Client s3;
  private final String bucket;
  private final String key;
  private final Duration callTimeout;

  /**
   * Constructor.
   *
   * @param s3 S3 client
   * @param bucket bucket name
   * @param serviceName service name
   * @param callTimeout time limit for each call, including retries
   */
  public S3LeaseStore(S3Client s3, String bucket, String serviceName, Duration callTimeout) {
    this.s3 = s3;
    this.bucket = bucket;
    this.key = String.format(LEASE_KEY_FORMAT, serviceName);
    this.callTimeout = callTimeout;
  }

  @Override
  public Optional<VersionedRecord> read() throws IOException {
    ResponseBytes<GetObjectResponse> response;
    try {
      response =
          s3.getObjectAsBytes(
              GetObjectRequest.builder()
                  .bucket(bucket)
                  .key(key)
                  .overrideConfiguration(c -> c.apiCallTimeout(callTimeout))
                  .build());
    } catch (NoSuchKeyException e) {
      return Optional.empty();
    } catch (S3Exception e) {
      if (e.statusCode() == 404 && !isNoSuchBucket(e)) {
        return Optional.empty();
      }
      throw new IOException("Failed to read primary lease " + key, e);
    } catch (SdkException e) {
      throw new IOException("Failed to read primary lease " + key, e);
    }
    LeaseRecord record;
    try {
      record = LeaseRecord.fromBytes(response.asByteArray());
    } catch (IOException e) {
      throw new IOException("Primary lease " + key + " is corrupt, so it can't be taken over", e);
    }
    return Optional.of(new VersionedRecord(record, requireETag(response.response().eTag())));
  }

  @Override
  public Optional<String> create(LeaseRecord record) throws IOException {
    return put(record, request -> request.ifNoneMatch("*"));
  }

  @Override
  public Optional<String> update(LeaseRecord record, String expectedVersion) throws IOException {
    return put(record, request -> request.ifMatch(expectedVersion));
  }

  private Optional<String> put(LeaseRecord record, Consumer<PutObjectRequest.Builder> condition)
      throws IOException {
    PutObjectRequest.Builder request =
        PutObjectRequest.builder()
            .bucket(bucket)
            .key(key)
            .overrideConfiguration(c -> c.apiCallTimeout(callTimeout));
    condition.accept(request);
    try {
      return Optional.of(
          requireETag(
              s3.putObject(request.build(), RequestBody.fromBytes(record.toBytes())).eTag()));
    } catch (S3Exception e) {
      if (NOT_WRITTEN.contains(e.statusCode()) && !isNoSuchBucket(e)) {
        return Optional.empty();
      }
      throw new IOException("Failed to write primary lease " + key, e);
    } catch (SdkException e) {
      throw new IOException("Failed to write primary lease " + key, e);
    }
  }

  private static boolean isNoSuchBucket(S3Exception e) {
    return e.awsErrorDetails() != null && NO_SUCH_BUCKET.equals(e.awsErrorDetails().errorCode());
  }

  private String requireETag(String eTag) throws IOException {
    if (eTag == null || eTag.isEmpty()) {
      throw new IOException("S3 returned no ETag for primary lease " + key);
    }
    return eTag;
  }
}
