/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */


package org.apache.druid.k8s.discovery;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.kubernetes.client.openapi.ApiException;
import org.apache.druid.java.util.common.RE;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.Collections;

public class K8sApiErrorsTest
{
  @Test
  public void testRetryableStatuses()
  {
    for (int code : new int[]{408, 409, 429, 500, 502, 503, 504}) {
      Assert.assertTrue("code " + code, K8sApiErrors.isRetryable(wrapped(new ApiException(code, "x"))));
    }
  }

  @Test
  public void testNonRetryableStatuses()
  {
    for (int code : new int[]{400, 401, 403, 404, 410, 422}) {
      Assert.assertFalse("code " + code, K8sApiErrors.isRetryable(wrapped(new ApiException(code, "x"))));
    }
  }

  @Test
  public void testIoErrorsAreRetryable()
  {
    // client-java reports I/O failures as an ApiException with code 0 caused by the IOException.
    Assert.assertTrue(K8sApiErrors.isRetryable(wrapped(new ApiException(new ConnectException("refused")))));
    Assert.assertTrue(K8sApiErrors.isRetryable(wrapped(new ApiException(new SocketTimeoutException("timeout")))));
    Assert.assertTrue(K8sApiErrors.isRetryable(new RE(new IOException("reset"), "failed")));
  }

  @Test
  public void testOtherErrorsAreNotRetryable()
  {
    Assert.assertFalse(K8sApiErrors.isRetryable(new RE("serialization failed")));
    Assert.assertFalse(K8sApiErrors.isRetryable(wrapped(new ApiException("no status"))));
  }

  @Test
  public void testStatusCode()
  {
    Assert.assertEquals(403, K8sApiErrors.statusCode(wrapped(new ApiException(403, "forbidden"))));
    Assert.assertEquals(0, K8sApiErrors.statusCode(new RE("no api error")));
  }

  @Test
  public void testRetryAfter()
  {
    Assert.assertEquals(3_000, K8sApiErrors.retryAfterMillis(wrapped(K8sWatchBackoffTest.tooManyRequests("3"))));
    Assert.assertEquals(
        2_000,
        K8sApiErrors.retryAfterMillis(
            wrapped(new ApiException(429, ImmutableMap.of("Retry-After", ImmutableList.of(" 2 ")), "throttled"))
        )
    );
  }

  @Test
  public void testRetryAfterAbsentOrUnusable()
  {
    // Not a 429.
    Assert.assertEquals(
        0,
        K8sApiErrors.retryAfterMillis(
            wrapped(new ApiException(503, ImmutableMap.of("retry-after", ImmutableList.of("5")), "x"))
        )
    );
    // No header, no headers at all, an HTTP date, zero, or no ApiException.
    Assert.assertEquals(
        0,
        K8sApiErrors.retryAfterMillis(wrapped(new ApiException(429, Collections.emptyMap(), "x")))
    );
    Assert.assertEquals(0, K8sApiErrors.retryAfterMillis(wrapped(new ApiException(429, "x"))));
    Assert.assertEquals(
        0,
        K8sApiErrors.retryAfterMillis(wrapped(K8sWatchBackoffTest.tooManyRequests("Wed, 21 Oct 2026 07:28:00 GMT")))
    );
    Assert.assertEquals(0, K8sApiErrors.retryAfterMillis(wrapped(K8sWatchBackoffTest.tooManyRequests("0"))));
    Assert.assertEquals(0, K8sApiErrors.retryAfterMillis(new RE("no api error")));
  }

  private static Throwable wrapped(ApiException e)
  {
    // As DefaultK8sApiClient throws it.
    return new RE(e, "Failed, code[%d].", e.getCode());
  }
}
