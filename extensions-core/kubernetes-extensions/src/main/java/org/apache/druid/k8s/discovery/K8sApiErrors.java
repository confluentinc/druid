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

import io.kubernetes.client.openapi.ApiException;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Classifies failed Kubernetes API calls, which reach us as an {@link ApiException} somewhere in the cause chain
 * (the {@link K8sApiClient} methods wrap it).
 */
public class K8sApiErrors
{
  static final int FORBIDDEN = 403;
  static final int REQUEST_TIMEOUT = 408;
  static final int CONFLICT = 409;
  static final int TOO_MANY_REQUESTS = 429;
  private static final String RETRY_AFTER = "retry-after";

  private K8sApiErrors()
  {
  }

  /**
   * Whether a call that failed this way may succeed if sent again: request timeouts (408), conflicts (409),
   * throttling (429), server errors (5xx) and I/O errors, such as a refused connection or a timeout. Any other client
   * error (4xx), such as 403 Forbidden or 422 Unprocessable Entity, fails the same way every time.
   *
   * <p>Resending after a conflict only helps if the request has no {@code resourceVersion}, as with our pod patches.
   * With one, the caller has to read the object again first.
   */
  public static boolean isRetryable(Throwable t)
  {
    final int code = statusCode(t);
    if (code == REQUEST_TIMEOUT || code == CONFLICT || code == TOO_MANY_REQUESTS || code >= 500) {
      return true;
    }
    if (code > 0) {
      return false;
    }
    // No HTTP status: client-java reports I/O failures as an ApiException with code 0 caused by the IOException.
    return hasCause(t, IOException.class);
  }

  /**
   * The HTTP status of the failed call, or 0 if it got no response.
   */
  public static int statusCode(Throwable t)
  {
    final ApiException apiException = findCause(t, ApiException.class);
    return apiException == null ? 0 : apiException.getCode();
  }

  /**
   * How long the API server asked us to wait before retrying, from the {@code Retry-After} header of a 429 response,
   * or 0 if there is none. kube-apiserver sets it on every 429 from API Priority and Fairness or the max-in-flight
   * filter, in whole seconds.
   */
  public static long retryAfterMillis(Throwable t)
  {
    final ApiException apiException = findCause(t, ApiException.class);
    if (apiException == null || apiException.getCode() != TOO_MANY_REQUESTS) {
      return 0;
    }
    final Map<String, List<String>> headers = apiException.getResponseHeaders();
    if (headers == null) {
      return 0;
    }
    for (Map.Entry<String, List<String>> header : headers.entrySet()) {
      if (RETRY_AFTER.equalsIgnoreCase(header.getKey()) && header.getValue() != null && !header.getValue().isEmpty()) {
        try {
          final long seconds = Long.parseLong(header.getValue().get(0).trim());
          return seconds > 0 ? seconds * 1000 : 0;
        }
        catch (NumberFormatException e) {
          // An HTTP date, which kube-apiserver never sends. Fall back to our own backoff.
          return 0;
        }
      }
    }
    return 0;
  }

  @Nullable
  private static <T extends Throwable> T findCause(Throwable t, Class<T> type)
  {
    for (Throwable cause = t; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
      if (type.isInstance(cause)) {
        return type.cast(cause);
      }
    }
    return null;
  }

  private static boolean hasCause(Throwable t, Class<? extends Throwable> type)
  {
    return findCause(t, type) != null;
  }
}
