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

import java.util.HashSet;
import java.util.Random;
import java.util.Set;

public class K8sWatchBackoffTest
{
  @Test
  public void testLowerLimitCapsJitterAndRetryAfterButStillCountsFailures()
  {
    final K8sWatchBackoff backoff = new K8sWatchBackoff(1_000, 60_000, () -> 0.5);
    for (long expected : new long[]{500, 1_000, 2_000, 2_500, 2_500}) {
      Assert.assertEquals(expected, backoff.nextFailureDelayMillis(null, 5_000));
    }
    Assert.assertEquals(5_000 + 2_500, backoff.nextFailureDelayMillis(tooManyRequests("30"), 5_000));
    // The seventh failure, without the limit.
    Assert.assertEquals(30_000, backoff.nextFailureDelayMillis(null));
    // A limit above the max delay has no effect.
    Assert.assertEquals(30_000, backoff.nextFailureDelayMillis(null, Long.MAX_VALUE));
  }

  @Test
  public void testCeilingDoublesUpToMax()
  {
    final K8sWatchBackoff backoff = new K8sWatchBackoff(1_000, 60_000);
    final long[] expected = {1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 60_000, 60_000};
    for (int i = 0; i < expected.length; i++) {
      Assert.assertEquals("failure " + (i + 1), expected[i], backoff.ceilingMillis(i + 1));
    }
    Assert.assertEquals(60_000, backoff.ceilingMillis(Integer.MAX_VALUE));
  }

  @Test
  public void testFailureDelayIsJitteredBelowCeiling()
  {
    final K8sWatchBackoff low = new K8sWatchBackoff(1_000, 60_000, () -> 0.0);
    final K8sWatchBackoff high = new K8sWatchBackoff(1_000, 60_000, () -> 0.999);
    final K8sWatchBackoff mid = new K8sWatchBackoff(1_000, 60_000, () -> 0.5);
    final long[] ceilings = {1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 60_000};
    for (long ceiling : ceilings) {
      Assert.assertEquals(0, low.nextFailureDelayMillis(null));
      final long highDelay = high.nextFailureDelayMillis(new RuntimeException());
      Assert.assertTrue("delay " + highDelay + " for ceiling " + ceiling, highDelay < ceiling && highDelay >= ceiling * 0.99);
      Assert.assertEquals(ceiling / 2, mid.nextFailureDelayMillis(null));
    }
    Assert.assertEquals(ceilings.length, mid.getConsecutiveFailures());
  }

  @Test
  public void testRetryAfterIsAddedToJitteredDelay()
  {
    final K8sWatchBackoff backoff = new K8sWatchBackoff(1_000, 60_000, () -> 0.5);
    final Throwable throttled = new RE(tooManyRequests("5"), "list failed");

    // 5s from the server plus half of the 1s ceiling.
    Assert.assertEquals(5_500, backoff.nextFailureDelayMillis(throttled));
    // Second failure: 5s plus half of the 2s ceiling.
    Assert.assertEquals(6_000, backoff.nextFailureDelayMillis(throttled));
  }

  @Test
  public void testRetryAfterIsCappedAtMaxDelay()
  {
    final K8sWatchBackoff backoff = new K8sWatchBackoff(1_000, 10_000, () -> 0.0);
    Assert.assertEquals(10_000, backoff.nextFailureDelayMillis(tooManyRequests("3600")));
  }

  @Test
  public void testOnlyHealthyWatchResetsFailures()
  {
    final K8sWatchBackoff backoff = new K8sWatchBackoff(1_000, 60_000, () -> 0.999);
    for (int i = 0; i < 5; i++) {
      backoff.nextFailureDelayMillis(null);
    }

    Assert.assertFalse(backoff.watchEnded(K8sWatchBackoff.HEALTHY_WATCH_MILLIS - 1));
    Assert.assertEquals(5, backoff.getConsecutiveFailures());

    // A reconnect waits up to the base delay only, whatever the failure count, and leaves the count alone.
    Assert.assertEquals(999, backoff.nextReconnectDelayMillis());
    Assert.assertEquals(5, backoff.getConsecutiveFailures());

    Assert.assertTrue(backoff.watchEnded(K8sWatchBackoff.HEALTHY_WATCH_MILLIS));
    Assert.assertEquals(0, backoff.getConsecutiveFailures());
    Assert.assertEquals(999, backoff.nextFailureDelayMillis(null));
  }

  @Test
  public void testManyWatchersRecoveringTogetherSpreadOut()
  {
    // 200 watchers each fail 6 times in a row (a 32s ceiling); their next attempts should be spread across it.
    final Random random = new Random(42);
    final Set<Long> secondsUsed = new HashSet<>();
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (int w = 0; w < 200; w++) {
      final K8sWatchBackoff backoff = new K8sWatchBackoff(1_000, 60_000, random::nextDouble);
      long delay = 0;
      for (int i = 0; i < 6; i++) {
        delay = backoff.nextFailureDelayMillis(null);
      }
      Assert.assertTrue(delay >= 0 && delay < 32_000);
      secondsUsed.add(delay / 1_000);
      min = Math.min(min, delay);
      max = Math.max(max, delay);
    }
    Assert.assertTrue("spread " + min + ".." + max, max - min > 25_000);
    Assert.assertTrue("only " + secondsUsed.size() + " distinct seconds", secondsUsed.size() >= 28);
  }

  @Test
  public void testInvalidDelaysRejected()
  {
    Assert.assertThrows(IllegalArgumentException.class, () -> new K8sWatchBackoff(0, 1_000));
    Assert.assertThrows(IllegalArgumentException.class, () -> new K8sWatchBackoff(2_000, 1_000));
  }

  static ApiException tooManyRequests(String retryAfter)
  {
    return new ApiException(429, ImmutableMap.of("retry-after", ImmutableList.of(retryAfter)), "throttled");
  }
}
