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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import javax.annotation.Nullable;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;

/**
 * Decides how long a pod watcher waits before it lists or watches again, so that many Druid processes recovering from
 * the same API server failure don't all retry at the same moment.
 *
 * <p>After the n-th consecutive failure it waits a random time between zero and
 * {@code min(maxDelay, baseDelay * 2^(n-1))} ("full jitter"). A 429's {@code Retry-After} is added on top of that, so
 * clients told to wait the same time still spread out. The failures are reset once a watch has stayed open for
 * {@link #HEALTHY_WATCH_MILLIS}. When such a watch ends without an error, such as the API server closing it on a timeout
 * or during a restart, the watcher waits between zero and {@code baseDelay}: every watch on an API server closes at once
 * when it restarts.
 *
 * <p>Not thread-safe: each watcher owns one, and uses it from its watch thread only.
 */
public class K8sWatchBackoff
{
  /**
   * How long a watch must stay open to count as healthy. The API server normally keeps one open for at least 30 minutes.
   */
  @VisibleForTesting
  static final long HEALTHY_WATCH_MILLIS = 30_000;

  private final long baseDelayMillis;
  private final long maxDelayMillis;
  private final DoubleSupplier random;

  private int consecutiveFailures;

  public K8sWatchBackoff(long baseDelayMillis, long maxDelayMillis)
  {
    this(baseDelayMillis, maxDelayMillis, () -> ThreadLocalRandom.current().nextDouble());
  }

  @VisibleForTesting
  K8sWatchBackoff(long baseDelayMillis, long maxDelayMillis, DoubleSupplier random)
  {
    Preconditions.checkArgument(baseDelayMillis > 0, "baseDelayMillis[%s] must be positive", baseDelayMillis);
    Preconditions.checkArgument(
        maxDelayMillis >= baseDelayMillis,
        "maxDelayMillis[%s] must be at least baseDelayMillis[%s]",
        maxDelayMillis,
        baseDelayMillis
    );
    this.baseDelayMillis = baseDelayMillis;
    this.maxDelayMillis = maxDelayMillis;
    this.random = random;
  }

  /**
   * Records a failure and returns how long to wait before trying again.
   *
   * @param cause the failure, checked for a 429's {@code Retry-After}; null if there is no exception, such as when the
   *              watch history expired
   */
  public long nextFailureDelayMillis(@Nullable Throwable cause)
  {
    return nextFailureDelayMillis(cause, maxDelayMillis);
  }

  /**
   * Same as {@link #nextFailureDelayMillis(Throwable)}, but with {@code limitMillis} in place of the max delay if it is
   * lower. It limits the random wait and the {@code Retry-After} separately, so the total is at most twice the limit.
   */
  public long nextFailureDelayMillis(@Nullable Throwable cause, long limitMillis)
  {
    final long limit = Math.min(limitMillis, maxDelayMillis);
    if (consecutiveFailures < Integer.MAX_VALUE) {
      consecutiveFailures++;
    }
    final long jittered = jitter(Math.min(ceilingMillis(consecutiveFailures), limit));
    final long retryAfter = cause == null ? 0 : Math.min(K8sApiErrors.retryAfterMillis(cause), limit);
    return retryAfter + jittered;
  }

  /**
   * Returns how long to wait before watching again after a watch ended normally. This is not a failure, so it doesn't
   * change the failure count.
   */
  public long nextReconnectDelayMillis()
  {
    return jitter(baseDelayMillis);
  }

  /**
   * Resets the failures if a watch that has ended was open for at least {@link #HEALTHY_WATCH_MILLIS}. Receiving events
   * is not enough: a watch can deliver some and still fail right after, again and again.
   *
   * @return whether the watch was healthy
   */
  public boolean watchEnded(long openMillis)
  {
    if (openMillis < HEALTHY_WATCH_MILLIS) {
      return false;
    }
    reset();
    return true;
  }

  /**
   * Resets the failures.
   */
  public void reset()
  {
    consecutiveFailures = 0;
  }

  public int getConsecutiveFailures()
  {
    return consecutiveFailures;
  }

  /**
   * The longest wait after the given number of consecutive failures: {@code min(maxDelay, baseDelay * 2^(failures-1))}.
   */
  @VisibleForTesting
  long ceilingMillis(int failures)
  {
    long ceiling = baseDelayMillis;
    for (int i = 1; i < failures && ceiling < maxDelayMillis; i++) {
      ceiling *= 2;
    }
    return Math.min(ceiling, maxDelayMillis);
  }

  private long jitter(long ceilingMillis)
  {
    return (long) (random.getAsDouble() * ceilingMillis);
  }
}
