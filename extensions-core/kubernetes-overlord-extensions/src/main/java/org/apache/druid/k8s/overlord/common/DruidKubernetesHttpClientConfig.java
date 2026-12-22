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

package org.apache.druid.k8s.overlord.common;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import io.fabric8.kubernetes.client.Config;
import io.vertx.core.VertxOptions;
import org.joda.time.Duration;

import javax.annotation.Nullable;

/**
 * HTTP settings for the fabric8 Kubernetes client the Overlord uses to run tasks as Kubernetes Jobs, bound to
 * {@code druid.indexer.runner.k8sAndWorker.http}.
 *
 * <p>Timeouts and retries left unset keep fabric8's defaults: 10s connection and request timeouts, and up to 10
 * retries of failed requests (connection errors, 429 and 5xx) starting at 100ms and doubling each time.
 */
public class DruidKubernetesHttpClientConfig
{
  @JsonProperty
  private int workerPoolSize = VertxOptions.DEFAULT_WORKER_POOL_SIZE;

  @JsonProperty
  private int eventLoopPoolSize = VertxOptions.DEFAULT_EVENT_LOOP_POOL_SIZE;

  @JsonProperty
  private int internalBlockingPoolSize = VertxOptions.DEFAULT_INTERNAL_BLOCKING_POOL_SIZE;

  @JsonProperty
  @Nullable
  private Duration connectionTimeout;

  @JsonProperty
  @Nullable
  private Duration requestTimeout;

  @JsonProperty
  @Nullable
  private Integer requestRetryBackoffLimit;

  @JsonProperty
  @Nullable
  private Duration requestRetryBackoffInterval;

  public int getWorkerPoolSize()
  {
    return workerPoolSize;
  }

  public int getEventLoopPoolSize()
  {
    return eventLoopPoolSize;
  }

  public int getInternalBlockingPoolSize()
  {
    return internalBlockingPoolSize;
  }

  /**
   * Timeout for opening a connection to the API server. Zero means no timeout.
   */
  @Nullable
  public Duration getConnectionTimeout()
  {
    return connectionTimeout;
  }

  /**
   * Timeout for the API server to start responding to each request attempt. Zero means no timeout. It does not limit
   * how long a watch, such as waiting for a Job to finish, or a log stream stays open.
   */
  @Nullable
  public Duration getRequestTimeout()
  {
    return requestTimeout;
  }

  /**
   * How many times a failed request is retried. Zero disables retries. fabric8 retries connection errors, 429 and 5xx
   * responses, and waits for a 429's {@code Retry-After} when the server sends one.
   */
  @Nullable
  public Integer getRequestRetryBackoffLimit()
  {
    return requestRetryBackoffLimit;
  }

  /**
   * Wait before the first retry of a failed request. It doubles on each following retry.
   */
  @Nullable
  public Duration getRequestRetryBackoffInterval()
  {
    return requestRetryBackoffInterval;
  }

  /**
   * Sets the timeouts and retries configured here on the fabric8 client config, leaving the others unchanged.
   */
  public void applyTo(Config config)
  {
    if (connectionTimeout != null) {
      config.setConnectionTimeout(toMillis("connectionTimeout", connectionTimeout));
    }
    if (requestTimeout != null) {
      config.setRequestTimeout(toMillis("requestTimeout", requestTimeout));
    }
    if (requestRetryBackoffLimit != null) {
      Preconditions.checkArgument(
          requestRetryBackoffLimit >= 0,
          "requestRetryBackoffLimit[%s] must not be negative",
          requestRetryBackoffLimit
      );
      config.setRequestRetryBackoffLimit(requestRetryBackoffLimit);
    }
    if (requestRetryBackoffInterval != null) {
      config.setRequestRetryBackoffInterval(toMillis("requestRetryBackoffInterval", requestRetryBackoffInterval));
    }
  }

  private static int toMillis(String name, Duration duration)
  {
    final long millis = duration.getMillis();
    Preconditions.checkArgument(
        millis >= 0 && millis <= Integer.MAX_VALUE,
        "%s[%s] must be between zero and %s milliseconds",
        name,
        duration,
        Integer.MAX_VALUE
    );
    return (int) millis;
  }
}
