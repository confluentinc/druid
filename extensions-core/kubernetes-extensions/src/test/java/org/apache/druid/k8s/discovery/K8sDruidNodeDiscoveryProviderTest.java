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
import com.google.common.collect.Lists;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.util.Watch;
import org.apache.druid.discovery.BaseNodeRoleWatcher;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.java.util.common.RE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.server.DruidNode;
import org.easymock.EasyMock;
import org.joda.time.Duration;
import org.junit.Assert;
import org.junit.Test;

import javax.annotation.Nullable;

import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

public class K8sDruidNodeDiscoveryProviderTest
{
  private static final Logger LOGGER = new Logger(K8sDruidNodeDiscoveryProviderTest.class);

  private final DiscoveryDruidNode testNode1 = new DiscoveryDruidNode(
      new DruidNode("druid/router", "test-host1", true, 80, null, true, false),
      NodeRole.ROUTER,
      null
  );

  private final DiscoveryDruidNode testNode2 = new DiscoveryDruidNode(
      new DruidNode("druid/router", "test-host2", true, 80, null, true, false),
      NodeRole.ROUTER,
      null
  );

  private final DiscoveryDruidNode testNode3 = new DiscoveryDruidNode(
      new DruidNode("druid/router", "test-host3", true, 80, null, true, false),
      NodeRole.ROUTER,
      null
  );

  private final DiscoveryDruidNode testNode4 = new DiscoveryDruidNode(
      new DruidNode("druid/router", "test-host4", true, 80, null, true, false),
      NodeRole.ROUTER,
      null
  );

  private final DiscoveryDruidNode testNode5 = new DiscoveryDruidNode(
      new DruidNode("druid/router", "test-host5", true, 80, null, true, false),
      NodeRole.ROUTER,
      null
  );

  private final PodInfo podInfo = new PodInfo("testpod", "testns");

  private final K8sDiscoveryConfig discoveryConfig = new K8sDiscoveryConfig("druid-cluster", null, null, null, null, null, null, null, null, null, null, null);

  @Test(timeout = 60_000)
  public void testGetForNodeRole() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new DiscoveryDruidNodeList(
            "v1",
            ImmutableMap.of(
                testNode1.getDruidNode().getHostAndPortToUse(), testNode1,
                testNode2.getDruidNode().getHostAndPortToUse(), testNode2
            )
        )
    );
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000))).andReturn(null);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new DiscoveryDruidNodeList(
            "v2",
            ImmutableMap.of(
                testNode2.getDruidNode().getHostAndPortToUse(), testNode2,
                testNode3.getDruidNode().getHostAndPortToUse(), testNode3
            )
        )
    );
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v2", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
            new MockWatchResult(Collections.emptyList(), true, false)
    );
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v2", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new MockWatchResult(
            ImmutableList.of(
                  new Watch.Response<>(WatchResult.ADDED, new DiscoveryDruidNodeAndResourceVersion("v3", testNode4)),
                  new Watch.Response<>(WatchResult.DELETED, new DiscoveryDruidNodeAndResourceVersion("v4", testNode2))
              ),
            false,
            true
            )
    );
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v4", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new MockWatchResult(
            ImmutableList.of(
                new Watch.Response<>(WatchResult.ADDED, new DiscoveryDruidNodeAndResourceVersion("v5", testNode5)),
                new Watch.Response<>(WatchResult.DELETED, new DiscoveryDruidNodeAndResourceVersion("v6", testNode3))
            ),
            false,
            false
        )
    );
    EasyMock.replay(mockK8sApiClient);

    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        1
    );
    discoveryProvider.start();

    K8sDruidNodeDiscoveryProvider.NodeRoleWatcher nodeDiscovery = discoveryProvider.getForNodeRole(NodeRole.ROUTER, false);

    MockListener testListener = new MockListener(
        ImmutableList.of(
            MockListener.Event.added(testNode1),
            MockListener.Event.added(testNode2),
            MockListener.Event.inited(),
            MockListener.Event.added(testNode3),
            MockListener.Event.deleted(testNode1),
            MockListener.Event.added(testNode4),
            MockListener.Event.deleted(testNode2),
            MockListener.Event.added(testNode5),
            MockListener.Event.deleted(testNode3)
        )
    );
    nodeDiscovery.registerListener(testListener);

    nodeDiscovery.start();

    testListener.assertSuccess();

    discoveryProvider.stop();
  }

  @Test(timeout = 10_000)
  public void testNodeRoleWatcherHandlesNullFromAPIByRestarting() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new DiscoveryDruidNodeList(
            "v1",
            ImmutableMap.of(
                testNode1.getDruidNode().getHostAndPortToUse(), testNode1,
                testNode2.getDruidNode().getHostAndPortToUse(), testNode2
            )
        )
    );
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new MockWatchResult(
            ImmutableList.of(
                  new Watch.Response<>(WatchResult.ADDED, null)
              ),
            false,
            false
            )
    );
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new DiscoveryDruidNodeList(
            "v2",
            ImmutableMap.of(
                testNode2.getDruidNode().getHostAndPortToUse(), testNode2,
                testNode3.getDruidNode().getHostAndPortToUse(), testNode3
            )
        )
    );
    EasyMock.replay(mockK8sApiClient);

    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        1
    );
    discoveryProvider.start();

    K8sDruidNodeDiscoveryProvider.NodeRoleWatcher nodeDiscovery = discoveryProvider.getForNodeRole(NodeRole.ROUTER, false);

    MockListener testListener = new MockListener(
        ImmutableList.of(
            MockListener.Event.added(testNode1),
            MockListener.Event.added(testNode2),
            MockListener.Event.inited(),
            MockListener.Event.added(testNode3),
            MockListener.Event.deleted(testNode1)
        )
    );
    nodeDiscovery.registerListener(testListener);

    nodeDiscovery.start();

    testListener.assertSuccess();

    discoveryProvider.stop();
  }

  @Test(timeout = 60_000)
  public void testNotReadyEventRemovesNodeAndReAddOnReady() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);

    // Initial list returns two healthy nodes
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new DiscoveryDruidNodeList(
            "v1",
            ImmutableMap.of(
                testNode1.getDruidNode().getHostAndPortToUse(), testNode1,
                testNode2.getDruidNode().getHostAndPortToUse(), testNode2
            )
        )
    );

    // Watch returns: testNode1 becomes NOT_READY (OOM), then comes back as ADDED (recovered)
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new MockWatchResult(
            ImmutableList.of(
                new Watch.Response<>(WatchResult.NOT_READY, new DiscoveryDruidNodeAndResourceVersion("v2", testNode1)),
                // Repeated NOT_READY during CrashLoopBackOff — should be silently ignored
                new Watch.Response<>(WatchResult.NOT_READY, new DiscoveryDruidNodeAndResourceVersion("v3", testNode1)),
                // Pod recovers and becomes ready again
                new Watch.Response<>(WatchResult.ADDED, new DiscoveryDruidNodeAndResourceVersion("v4", testNode1))
            ),
            false,
            false
        )
    );
    EasyMock.replay(mockK8sApiClient);

    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        1
    );
    discoveryProvider.start();

    K8sDruidNodeDiscoveryProvider.NodeRoleWatcher nodeDiscovery = discoveryProvider.getForNodeRole(NodeRole.ROUTER, false);

    MockListener testListener = new MockListener(
        ImmutableList.of(
            MockListener.Event.added(testNode1),
            MockListener.Event.added(testNode2),
            MockListener.Event.inited(),
            // testNode1 goes NOT_READY — removed
            MockListener.Event.deleted(testNode1),
            // Second NOT_READY is silently skipped (not in cache)
            // testNode1 recovers — re-added
            MockListener.Event.added(testNode1)
        )
    );
    nodeDiscovery.registerListener(testListener);

    nodeDiscovery.start();

    testListener.assertSuccess();

    discoveryProvider.stop();
  }

  @Test(timeout = 60_000)
  public void testDeletedAfterNotReadyIssilentlyIgnored() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);

    // Initial list returns two healthy nodes
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new DiscoveryDruidNodeList(
            "v1",
            ImmutableMap.of(
                testNode1.getDruidNode().getHostAndPortToUse(), testNode1,
                testNode2.getDruidNode().getHostAndPortToUse(), testNode2
            )
        )
    );

    // Watch: testNode1 goes NOT_READY, then DELETED arrives (node already removed from cache)
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new MockWatchResult(
            ImmutableList.of(
                new Watch.Response<>(WatchResult.NOT_READY, new DiscoveryDruidNodeAndResourceVersion("v2", testNode1)),
                // DELETED after NOT_READY — node already removed, should be silently skipped
                new Watch.Response<>(WatchResult.DELETED, new DiscoveryDruidNodeAndResourceVersion("v3", testNode1))
            ),
            false,
            false
        )
    );
    EasyMock.replay(mockK8sApiClient);

    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        1
    );
    discoveryProvider.start();

    K8sDruidNodeDiscoveryProvider.NodeRoleWatcher nodeDiscovery = discoveryProvider.getForNodeRole(NodeRole.ROUTER, false);

    MockListener testListener = new MockListener(
        ImmutableList.of(
            MockListener.Event.added(testNode1),
            MockListener.Event.added(testNode2),
            MockListener.Event.inited(),
            // testNode1 goes NOT_READY — removed
            MockListener.Event.deleted(testNode1)
            // DELETED is silently skipped (not in cache) — no second deleted event
        )
    );
    nodeDiscovery.registerListener(testListener);

    nodeDiscovery.start();

    testListener.assertSuccess();

    discoveryProvider.stop();
  }

  @Test(timeout = 10_000)
  public void testNodeRoleWatcherLoopOnNullItems() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new DiscoveryDruidNodeList(
            "v1",
            ImmutableMap.of(
                testNode1.getDruidNode().getHostAndPortToUse(), testNode1,
                testNode2.getDruidNode().getHostAndPortToUse(), testNode2
            )
        )
    );
    List<Watch.Response<DiscoveryDruidNodeAndResourceVersion>> nullList = new ArrayList<>();
    nullList.add(null);
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new MockWatchResult(
            nullList,
            false,
            false
            )
    );
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new MockWatchResult(
            ImmutableList.of(
                  new Watch.Response<>(null, new DiscoveryDruidNodeAndResourceVersion("v2", testNode4))
              ),
            false,
            false
            )
    );
    EasyMock.expect(mockK8sApiClient.watchPods(
        podInfo.getPodNamespace(), labelSelector, "v2", NodeRole.ROUTER, Duration.millis(30000))).andReturn(
        new MockWatchResult(
            ImmutableList.of(
                  new Watch.Response<>(WatchResult.ADDED, new DiscoveryDruidNodeAndResourceVersion("v2", testNode4))
              ),
            false,
            false
            )
    );
    EasyMock.replay(mockK8sApiClient);

    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        1
    );
    discoveryProvider.start();

    K8sDruidNodeDiscoveryProvider.NodeRoleWatcher nodeDiscovery = discoveryProvider.getForNodeRole(NodeRole.ROUTER, false);

    MockListener testListener = new MockListener(
        ImmutableList.of(
            MockListener.Event.added(testNode1),
            MockListener.Event.added(testNode2)
        )
    );
    nodeDiscovery.registerListener(testListener);

    nodeDiscovery.start();

    testListener.assertSuccess();

    discoveryProvider.stop();
  }

  @Test(timeout = 60_000)
  public void testNullItemBacksOffBeforeRelisting() throws Exception
  {
    final long retryWaitMs = 1_000;
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    List<Long> listPodsNanos = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch relisted = new CountDownLatch(2);

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> {
              listPodsNanos.add(System.nanoTime());
              relisted.countDown();
              return new DiscoveryDruidNodeList(
                  "v1",
                  ImmutableMap.of(testNode1.getDruidNode().getHostAndPortToUse(), testNode1)
              );
            })
            .times(2);
    // A null object is what watchPods surfaces when a pod's announcement fails to deserialize.
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new MockWatchResult(ImmutableList.of(new Watch.Response<>(WatchResult.ADDED, null)), false, false));
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new MockWatchResult(Collections.emptyList(), false, false));
    EasyMock.replay(mockK8sApiClient);

    // Jitter pinned to its maximum, so the first failure waits exactly retryWaitMs.
    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        () -> new K8sWatchBackoff(retryWaitMs, retryWaitMs, () -> 1.0)
    );
    discoveryProvider.start();
    discoveryProvider.getForNodeRole(NodeRole.ROUTER, false).start();

    Assert.assertTrue(relisted.await(30, TimeUnit.SECONDS));
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(listPodsNanos.get(1) - listPodsNanos.get(0));
    Assert.assertTrue("relisted after only " + elapsedMs + "ms", elapsedMs >= retryWaitMs);

    discoveryProvider.stop();
  }

  @Test(timeout = 60_000)
  public void testBookmarkAdvancesWatchResourceVersion() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    CountDownLatch rewatchedFromBookmark = new CountDownLatch(1);

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new DiscoveryDruidNodeList(
                "v1",
                ImmutableMap.of(testNode1.getDruidNode().getHostAndPortToUse(), testNode1)
            ));
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new MockWatchResult(
                ImmutableList.of(
                    new Watch.Response<>(WatchResult.BOOKMARK, new DiscoveryDruidNodeAndResourceVersion("v5", null))
                ),
                false,
                true
            ));
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v5", NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> {
              rewatchedFromBookmark.countDown();
              return new MockWatchResult(Collections.emptyList(), false, false);
            });
    EasyMock.replay(mockK8sApiClient);

    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        1
    );
    discoveryProvider.start();
    K8sDruidNodeDiscoveryProvider.NodeRoleWatcher nodeDiscovery = discoveryProvider.getForNodeRole(NodeRole.ROUTER, false);

    MockListener testListener = new MockListener(
        ImmutableList.of(
            MockListener.Event.added(testNode1),
            MockListener.Event.inited()
        )
    );
    nodeDiscovery.registerListener(testListener);
    nodeDiscovery.start();

    Assert.assertTrue(rewatchedFromBookmark.await(30, TimeUnit.SECONDS));
    testListener.assertSuccess();

    discoveryProvider.stop();
  }

  @Test(timeout = 60_000)
  public void testFailedListsAreRetriedWithGrowingBackoff() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    List<Long> listPodsNanos = Collections.synchronizedList(new ArrayList<>());

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> {
              listPodsNanos.add(System.nanoTime());
              throw new RE(new ApiException(503, "unavailable"), "list failed");
            })
            .times(3);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> {
              listPodsNanos.add(System.nanoTime());
              return new DiscoveryDruidNodeList(
                  "v1",
                  ImmutableMap.of(testNode1.getDruidNode().getHostAndPortToUse(), testNode1)
              );
            });
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new MockWatchResult(Collections.emptyList(), false, false));
    EasyMock.replay(mockK8sApiClient);

    // Jitter pinned to its maximum: waits of 100ms, 200ms and 400ms after the three failures.
    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        () -> new K8sWatchBackoff(100, 10_000, () -> 1.0)
    );
    discoveryProvider.start();
    K8sDruidNodeDiscoveryProvider.NodeRoleWatcher nodeDiscovery = discoveryProvider.getForNodeRole(NodeRole.ROUTER, false);
    MockListener testListener = new MockListener(
        ImmutableList.of(MockListener.Event.added(testNode1), MockListener.Event.inited())
    );
    nodeDiscovery.registerListener(testListener);
    nodeDiscovery.start();

    testListener.assertSuccess();
    Assert.assertEquals(4, listPodsNanos.size());
    long[] expectedMinGapsMs = {100, 200, 400};
    for (int i = 0; i < expectedMinGapsMs.length; i++) {
      long gapMs = TimeUnit.NANOSECONDS.toMillis(listPodsNanos.get(i + 1) - listPodsNanos.get(i));
      Assert.assertTrue(StringUtils.format("gap %d was %dms", i, gapMs), gapMs >= expectedMinGapsMs[i]);
    }

    discoveryProvider.stop();
  }

  @Test(timeout = 60_000)
  public void testRelistLoopBacksOffMoreEachTimeDespiteValidEvents() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    Watch.Response<DiscoveryDruidNodeAndResourceVersion> malformed = new Watch.Response<>(WatchResult.ADDED, null);
    CountDownLatch lastWatchStarted = new CountDownLatch(1);

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new DiscoveryDruidNodeList("v1", ImmutableMap.of()))
            .times(5);
    // Three cycles of: the list succeeds, then the watch hits a malformed event and starts over with a list.
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> new MockWatchResult(ImmutableList.of(malformed), false, false))
            .times(3);
    // Then a valid event arrives before the next malformed one.
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new MockWatchResult(
                ImmutableList.of(
                    new Watch.Response<>(WatchResult.ADDED, new DiscoveryDruidNodeAndResourceVersion("v2", testNode1)),
                    malformed
                ),
                false,
                false
            ));
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> {
              lastWatchStarted.countDown();
              return new MockWatchResult(Collections.emptyList(), false, false);
            });
    EasyMock.replay(mockK8sApiClient);

    RecordingBackoff backoff = new RecordingBackoff(100, 10_000);
    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        () -> backoff
    );
    discoveryProvider.start();
    discoveryProvider.getForNodeRole(NodeRole.ROUTER, false).start();

    Assert.assertTrue(lastWatchStarted.await(30, TimeUnit.SECONDS));
    List<Long> failureDelays = ImmutableList.copyOf(backoff.failureDelays);
    discoveryProvider.stop();

    // Neither a successful list nor a valid event in a short watch resets the backoff, so the wait keeps growing.
    Assert.assertEquals(ImmutableList.of(100L, 200L, 400L, 800L), failureDelays);
    Assert.assertEquals(0, backoff.reconnects.get());
    EasyMock.verify(mockK8sApiClient);
  }

  @Test(timeout = 60_000)
  public void testCleanCloseOfHealthyWatchResumesWithoutRelistingAndResetsBackoff() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    CountDownLatch lastWatchStarted = new CountDownLatch(1);

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    // Listed once only: every watch below resumes from v1.
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new DiscoveryDruidNodeList("v1", ImmutableMap.of()))
            .once();
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andThrow(new RE(new ApiException(503, "unavailable"), "watch failed"))
            .times(2);
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(MockWatchResult.endingCleanly(Collections.emptyList()));
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andThrow(new RE(new ApiException(503, "unavailable"), "watch failed"));
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> {
              lastWatchStarted.countDown();
              return new MockWatchResult(Collections.emptyList(), false, false);
            });
    EasyMock.replay(mockK8sApiClient);

    // Any watch that opens counts as healthy.
    RecordingBackoff backoff = new RecordingBackoff(100, 10_000, 0);
    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        () -> backoff
    );
    discoveryProvider.start();
    discoveryProvider.getForNodeRole(NodeRole.ROUTER, false).start();

    Assert.assertTrue(lastWatchStarted.await(30, TimeUnit.SECONDS));
    List<Long> failureDelays = ImmutableList.copyOf(backoff.failureDelays);
    int reconnects = backoff.reconnects.get();
    discoveryProvider.stop();

    // Two failures grow the wait; the clean close resets it, so the next failure starts from the base again.
    Assert.assertEquals(ImmutableList.of(100L, 200L, 100L), failureDelays);
    Assert.assertEquals(1, reconnects);
    EasyMock.verify(mockK8sApiClient);
  }

  @Test(timeout = 60_000)
  public void testWatchThatKeepsClosingBacksOff() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    CountDownLatch lastWatchStarted = new CountDownLatch(1);

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    // Listed once only: every watch below resumes from v1.
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new DiscoveryDruidNodeList("v1", ImmutableMap.of()))
            .once();
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> MockWatchResult.endingCleanly(Collections.emptyList()))
            .times(3)
            .andAnswer(() -> {
              lastWatchStarted.countDown();
              return new MockWatchResult(Collections.emptyList(), false, false);
            });
    EasyMock.replay(mockK8sApiClient);

    RecordingBackoff backoff = new RecordingBackoff(100, 10_000);
    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        () -> backoff
    );
    discoveryProvider.start();
    discoveryProvider.getForNodeRole(NodeRole.ROUTER, true);

    Assert.assertTrue(lastWatchStarted.await(30, TimeUnit.SECONDS));
    List<Long> failureDelays = ImmutableList.copyOf(backoff.failureDelays);
    int reconnects = backoff.reconnects.get();
    discoveryProvider.stop();

    Assert.assertEquals(ImmutableList.of(100L, 200L, 400L), failureDelays);
    Assert.assertEquals(0, reconnects);
    EasyMock.verify(mockK8sApiClient);
  }

  @Test(timeout = 60_000)
  public void testListRetryWaitIsLimitedUntilFirstListSucceeds() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    CountDownLatch secondWatch = new CountDownLatch(1);

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andThrow(new RE(new ApiException(503, "unavailable"), "list failed"))
            .times(2)
            .andReturn(new DiscoveryDruidNodeList("v1", ImmutableMap.of()))
            .andThrow(new RE(new ApiException(503, "unavailable"), "list failed"))
            .andReturn(new DiscoveryDruidNodeList("v2", ImmutableMap.of()));
    // The history expired, so list again.
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(null);
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v2", NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> {
              secondWatch.countDown();
              return new MockWatchResult(Collections.emptyList(), false, false);
            });
    EasyMock.replay(mockK8sApiClient);

    RecordingBackoff backoff = new RecordingBackoff(10, 20);
    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        () -> backoff
    );
    discoveryProvider.start();
    discoveryProvider.getForNodeRole(NodeRole.ROUTER, true);
    Assert.assertTrue(secondWatch.await(30, TimeUnit.SECONDS));

    // Two failed lists before the first success, then the expired history and a failed list after it.
    long startupLimit = K8sDruidNodeDiscoveryProvider.NodeRoleWatcher.INITIALIZATION_RETRY_LIMIT_MILLIS;
    Assert.assertEquals(ImmutableList.of(startupLimit, startupLimit, 20L, Long.MAX_VALUE), backoff.failureLimits);

    discoveryProvider.stop();
  }

  @Test
  public void testListRetryLimitEndsWithInitializationTimeout()
  {
    long timeoutMillis = TimeUnit.SECONDS.toMillis(BaseNodeRoleWatcher.DEFAULT_TIMEOUT_SECONDS);
    Assert.assertEquals(5_000, K8sDruidNodeDiscoveryProvider.NodeRoleWatcher.listRetryLimitMillis(false, 0));
    Assert.assertEquals(5_000, K8sDruidNodeDiscoveryProvider.NodeRoleWatcher.listRetryLimitMillis(false, timeoutMillis - 1));
    Assert.assertEquals(
        Long.MAX_VALUE,
        K8sDruidNodeDiscoveryProvider.NodeRoleWatcher.listRetryLimitMillis(false, timeoutMillis)
    );
    Assert.assertEquals(Long.MAX_VALUE, K8sDruidNodeDiscoveryProvider.NodeRoleWatcher.listRetryLimitMillis(true, 0));
  }

  @Test(timeout = 60_000)
  public void testExpiredHistoryAfterFailedWatchesRestartsBackoff() throws Exception
  {
    // Expired history reported as an HTTP 410.
    assertExpiredHistoryAfterFailedWatchesRestartsBackoff(() -> null);
  }

  @Test(timeout = 60_000)
  public void testErrorEventAfterFailedWatchesRestartsBackoff() throws Exception
  {
    // Expired history reported as an ERROR event in the watch.
    assertExpiredHistoryAfterFailedWatchesRestartsBackoff(
        () -> new MockWatchResult(ImmutableList.of(new Watch.Response<>(WatchResult.ERROR, null)), false, false)
    );
  }

  private void assertExpiredHistoryAfterFailedWatchesRestartsBackoff(Supplier<WatchResult> expiredWatch) throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    CountDownLatch lastWatchStarted = new CountDownLatch(1);

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new DiscoveryDruidNodeList("v1", ImmutableMap.of()))
            .times(3);
    // An outage fails three watches. When it ends, the history has expired. The watch after the next list expires too.
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andThrow(new RE(new ApiException(503, "unavailable"), "watch failed"))
            .times(3)
            .andAnswer(expiredWatch::get)
            .times(2)
            .andAnswer(() -> {
              lastWatchStarted.countDown();
              return new MockWatchResult(Collections.emptyList(), false, false);
            });
    EasyMock.replay(mockK8sApiClient);

    RecordingBackoff backoff = new RecordingBackoff(100, 10_000);
    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        () -> backoff
    );
    discoveryProvider.start();
    discoveryProvider.getForNodeRole(NodeRole.ROUTER, true);
    Assert.assertTrue(lastWatchStarted.await(30, TimeUnit.SECONDS));
    List<Long> failureDelays = ImmutableList.copyOf(backoff.failureDelays);
    discoveryProvider.stop();

    // The first expiry starts over from 100ms rather than adding 800ms; the second one, right after a list, backs off.
    Assert.assertEquals(ImmutableList.of(100L, 200L, 400L, 100L, 200L), failureDelays);
    EasyMock.verify(mockK8sApiClient);
  }

  @Test(timeout = 60_000)
  public void testStopDoesNotWaitForBackoff() throws Exception
  {
    String labelSelector = "druidDiscoveryAnnouncement-cluster-identifier=druid-cluster,druidDiscoveryAnnouncement-router=true";
    CountDownLatch watchFailed = new CountDownLatch(1);

    K8sApiClient mockK8sApiClient = EasyMock.createMock(K8sApiClient.class);
    EasyMock.expect(mockK8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, NodeRole.ROUTER, Duration.millis(30000)))
            .andReturn(new DiscoveryDruidNodeList("v1", ImmutableMap.of()));
    EasyMock.expect(mockK8sApiClient.watchPods(podInfo.getPodNamespace(), labelSelector, "v1", NodeRole.ROUTER, Duration.millis(30000)))
            .andAnswer(() -> {
              watchFailed.countDown();
              throw new RE(new ApiException(503, "unavailable"), "watch failed");
            });
    EasyMock.replay(mockK8sApiClient);

    // Every wait after a failure is a full minute.
    K8sDruidNodeDiscoveryProvider discoveryProvider = new K8sDruidNodeDiscoveryProvider(
        podInfo,
        discoveryConfig,
        mockK8sApiClient,
        () -> new K8sWatchBackoff(60_000, 60_000, () -> 1.0)
    );
    discoveryProvider.start();
    discoveryProvider.getForNodeRole(NodeRole.ROUTER, true);
    Assert.assertTrue(watchFailed.await(30, TimeUnit.SECONDS));

    // stop() gives up on the watch thread after 15s.
    long startNanos = System.nanoTime();
    discoveryProvider.stop();
    long stopMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    Assert.assertTrue(StringUtils.format("stop took %dms", stopMs), stopMs < 10_000);
    EasyMock.verify(mockK8sApiClient);
  }

  /**
   * Backoff with jitter pinned to its maximum, recording the waits the watcher asks for.
   */
  private static class RecordingBackoff extends K8sWatchBackoff
  {
    private final List<Long> failureDelays = Collections.synchronizedList(new ArrayList<>());
    private final List<Long> failureLimits = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger reconnects = new AtomicInteger();

    private final long healthyMillis;

    RecordingBackoff(long baseDelayMillis, long maxDelayMillis)
    {
      this(baseDelayMillis, maxDelayMillis, HEALTHY_WATCH_MILLIS);
    }

    RecordingBackoff(long baseDelayMillis, long maxDelayMillis, long healthyMillis)
    {
      super(baseDelayMillis, maxDelayMillis, () -> 1.0);
      this.healthyMillis = healthyMillis;
    }

    @Override
    public boolean watchEnded(long openMillis)
    {
      return super.watchEnded(openMillis >= healthyMillis ? HEALTHY_WATCH_MILLIS : 0);
    }

    @Override
    public long nextFailureDelayMillis(@Nullable Throwable cause, long limitMillis)
    {
      final long delay = super.nextFailureDelayMillis(cause, limitMillis);
      failureLimits.add(limitMillis);
      failureDelays.add(delay);
      return delay;
    }

    @Override
    public long nextReconnectDelayMillis()
    {
      reconnects.incrementAndGet();
      return super.nextReconnectDelayMillis();
    }
  }

  private static class MockListener implements DruidNodeDiscovery.Listener
  {
    List<Event> events;
    private boolean failed = false;
    private String failReason;

    public MockListener(List<Event> events)
    {
      this.events = Lists.newArrayList(events);
    }

    @Override
    public void nodeViewInitialized()
    {
      assertNextEvent(Event.inited());
    }

    @Override
    public void nodeViewInitializedTimedOut()
    {
      nodeViewInitialized();
    }

    @Override
    public void nodesAdded(Collection<DiscoveryDruidNode> nodes)
    {
      List<DiscoveryDruidNode> l = Lists.newArrayList(nodes);
      Collections.sort(l, (n1, n2) -> n1.getDruidNode().getHostAndPortToUse().compareTo(n2.getDruidNode().getHostAndPortToUse()));

      for (DiscoveryDruidNode node : l) {
        assertNextEvent(Event.added(node));
      }
    }

    @Override
    public void nodesRemoved(Collection<DiscoveryDruidNode> nodes)
    {
      List<DiscoveryDruidNode> l = Lists.newArrayList(nodes);
      Collections.sort(l, (n1, n2) -> n1.getDruidNode().getHostAndPortToUse().compareTo(n2.getDruidNode().getHostAndPortToUse()));

      for (DiscoveryDruidNode node : l) {
        assertNextEvent(Event.deleted(node));
      }
    }

    private void assertNextEvent(Event actual)
    {
      if (!failed && !events.isEmpty()) {
        Event expected = events.remove(0);
        failed = !actual.equals(expected);
        if (failed) {
          failReason = StringUtils.format("Failed Equals [%s] and [%s]", expected, actual);
        }
      }
    }

    public void assertSuccess() throws Exception
    {
      while (!events.isEmpty()) {
        Assert.assertFalse(failReason, failed);
        LOGGER.info("Waiting  for events to finish.");
        Thread.sleep(1000);
      }

      Assert.assertFalse(failReason, failed);
    }

    static class Event
    {
      String type;
      DiscoveryDruidNode node;

      private Event(String type, DiscoveryDruidNode node)
      {
        this.type = type;
        this.node = node;
      }

      static Event inited()
      {
        return new Event("inited", null);
      }

      static Event added(DiscoveryDruidNode node)
      {
        return new Event("added", node);
      }

      static Event deleted(DiscoveryDruidNode node)
      {
        return new Event("deleted", node);
      }

      @Override
      public boolean equals(Object o)
      {
        if (this == o) {
          return true;
        }
        if (o == null || getClass() != o.getClass()) {
          return false;
        }
        Event event = (Event) o;
        return type.equals(event.type) &&
               Objects.equals(node, event.node);
      }

      @Override
      public int hashCode()
      {
        return Objects.hash(type, node);
      }

      @Override
      public String toString()
      {
        return "Event{" +
               "type='" + type + '\'' +
               ", node=" + node +
               '}';
      }
    }
  }

  private static class MockWatchResult implements WatchResult
  {
    private List<Watch.Response<DiscoveryDruidNodeAndResourceVersion>> results;

    private volatile boolean timeoutOnStart;
    private volatile boolean timeooutOnEmptyResults;
    private volatile boolean endCleanly;
    private volatile boolean closeCalled = false;

    public MockWatchResult(
        List<Watch.Response<DiscoveryDruidNodeAndResourceVersion>> results,
        boolean timeoutOnStart,
        boolean timeooutOnEmptyResults
    )
    {
      this.results = Lists.newArrayList(results);
      this.timeoutOnStart = timeoutOnStart;
      this.timeooutOnEmptyResults = timeooutOnEmptyResults;
    }

    /**
     * A watch that returns the given results and then ends without an error, as when the API server closes it.
     */
    static MockWatchResult endingCleanly(List<Watch.Response<DiscoveryDruidNodeAndResourceVersion>> results)
    {
      MockWatchResult result = new MockWatchResult(results, false, false);
      result.endCleanly = true;
      return result;
    }

    @Override
    public boolean hasNext() throws SocketTimeoutException
    {
      if (timeoutOnStart) {
        throw new SocketTimeoutException("testing timeout on start!!!");
      }

      if (results.isEmpty()) {
        if (endCleanly) {
          return false;
        } else if (timeooutOnEmptyResults) {
          throw new SocketTimeoutException("testing timeout on end!!!");
        } else {
          try {
            Thread.sleep(Long.MAX_VALUE);
            return false; // just making compiler happy, will never reach this.
          }
          catch (InterruptedException ex) {
            throw new RuntimeException(ex);
          }
        }
      } else {
        return true;
      }
    }

    @Override
    public Watch.Response<DiscoveryDruidNodeAndResourceVersion> next()
    {
      return results.remove(0);
    }

    @Override
    public void close()
    {
      closeCalled = true;
    }

    public void assertSuccess()
    {
      Assert.assertTrue("close() not called", closeCalled);
    }
  }
}
