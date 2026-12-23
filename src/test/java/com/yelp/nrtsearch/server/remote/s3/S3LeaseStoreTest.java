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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.server.lease.LeaseHolder;
import com.yelp.nrtsearch.server.lease.LeaseRecord;
import com.yelp.nrtsearch.server.lease.LeaseStore.VersionedRecord;
import java.io.IOException;
import java.time.Duration;
import java.util.Optional;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

public class S3LeaseStoreTest {
  private static final String KEY = "my_service/_ha/primary_lease";
  private static final Duration TIMEOUT = Duration.ofSeconds(2);
  private static final LeaseRecord RECORD =
      new LeaseRecord(new LeaseHolder("node-1", "host-1", 1, 2), 3, 4, 5, "token-1");

  private final S3Client s3 = mock(S3Client.class);
  private final S3LeaseStore store = new S3LeaseStore(s3, "bucket", "my_service", TIMEOUT);

  private void getReturns(String eTag, byte[] body) {
    when(s3.getObjectAsBytes(any(GetObjectRequest.class)))
        .thenReturn(
            ResponseBytes.fromByteArray(GetObjectResponse.builder().eTag(eTag).build(), body));
  }

  private void putReturns(String eTag) {
    when(s3.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
        .thenReturn(PutObjectResponse.builder().eTag(eTag).build());
  }

  private PutObjectRequest sentPut() throws IOException {
    ArgumentCaptor<PutObjectRequest> request = ArgumentCaptor.forClass(PutObjectRequest.class);
    ArgumentCaptor<RequestBody> body = ArgumentCaptor.forClass(RequestBody.class);
    verify(s3).putObject(request.capture(), body.capture());
    assertArrayEquals(
        RECORD.toBytes(), body.getValue().contentStreamProvider().newStream().readAllBytes());
    assertEquals("bucket", request.getValue().bucket());
    assertEquals(KEY, request.getValue().key());
    assertEquals(
        Optional.of(TIMEOUT), request.getValue().overrideConfiguration().get().apiCallTimeout());
    return request.getValue();
  }

  @Test
  public void testRead() throws IOException {
    getReturns("\"e1\"", RECORD.toBytes());
    assertEquals(Optional.of(new VersionedRecord(RECORD, "\"e1\"")), store.read());
    ArgumentCaptor<GetObjectRequest> request = ArgumentCaptor.forClass(GetObjectRequest.class);
    verify(s3).getObjectAsBytes(request.capture());
    assertEquals(KEY, request.getValue().key());
    assertEquals(
        Optional.of(TIMEOUT), request.getValue().overrideConfiguration().get().apiCallTimeout());
  }

  @Test
  public void testReadMissingLease() throws IOException {
    when(s3.getObjectAsBytes(any(GetObjectRequest.class)))
        .thenThrow(NoSuchKeyException.builder().build());
    assertTrue(store.read().isEmpty());
    when(s3.getObjectAsBytes(any(GetObjectRequest.class)))
        .thenThrow(S3Exception.builder().statusCode(404).build());
    assertTrue(store.read().isEmpty());
  }

  @Test
  public void testCorruptLeaseIsAnError() {
    getReturns("\"e1\"", "{}".getBytes());
    IOException e = assertThrows(IOException.class, store::read);
    assertTrue(e.getMessage(), e.getMessage().contains("corrupt"));
  }

  @Test
  public void testCreateIsConditional() throws IOException {
    putReturns("\"e2\"");
    assertEquals(Optional.of("\"e2\""), store.create(RECORD));
    PutObjectRequest request = sentPut();
    assertEquals("*", request.ifNoneMatch());
    assertNull(request.ifMatch());
  }

  @Test
  public void testUpdateIsConditional() throws IOException {
    putReturns("\"e2\"");
    assertEquals(Optional.of("\"e2\""), store.update(RECORD, "\"e1\""));
    PutObjectRequest request = sentPut();
    assertEquals("\"e1\"", request.ifMatch());
    assertNull(request.ifNoneMatch());
  }

  @Test
  public void testRejectedWriteIsNotWritten() throws IOException {
    for (int status : new int[] {404, 412}) {
      when(s3.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
          .thenThrow(S3Exception.builder().statusCode(status).build());
      assertTrue(String.valueOf(status), store.update(RECORD, "\"e1\"").isEmpty());
      assertTrue(String.valueOf(status), store.create(RECORD).isEmpty());
    }
  }

  @Test
  public void testMissingETagIsAnError() {
    putReturns(null);
    assertThrows(IOException.class, () -> store.create(RECORD));
    getReturns(null, RECORD.toBytes());
    assertThrows(IOException.class, store::read);
  }

  @Test
  public void testMissingBucketIsAnError() {
    S3Exception noSuchBucket =
        (S3Exception)
            S3Exception.builder()
                .statusCode(404)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("NoSuchBucket").build())
                .build();
    when(s3.getObjectAsBytes(any(GetObjectRequest.class))).thenThrow(noSuchBucket);
    assertThrows(IOException.class, store::read);
    when(s3.putObject(any(PutObjectRequest.class), any(RequestBody.class))).thenThrow(noSuchBucket);
    assertThrows(IOException.class, () -> store.create(RECORD));
  }

  @Test
  public void testStoreErrorsAreIOExceptions() {
    // A 409 from racing conditional writes may still land, so it is an error, not "not written"
    for (int status : new int[] {409, 500}) {
      when(s3.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
          .thenThrow(S3Exception.builder().statusCode(status).build());
      assertThrows(String.valueOf(status), IOException.class, () -> store.update(RECORD, "\"e1\""));
    }
    when(s3.getObjectAsBytes(any(GetObjectRequest.class)))
        .thenThrow(SdkClientException.create("unreachable"));
    assertThrows(IOException.class, store::read);
  }
}
