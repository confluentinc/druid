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
import com.google.inject.Inject;
import io.kubernetes.client.util.Watch;
import org.apache.druid.concurrent.LifecycleLock;
import org.apache.druid.discovery.BaseNodeRoleWatcher;
import org.apache.druid.discovery.DiscoveryDruidNode;
import org.apache.druid.discovery.DruidNodeDiscovery;
import org.apache.druid.discovery.DruidNodeDiscoveryProvider;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.ManageLifecycle;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.concurrent.Execs;
import org.apache.druid.java.util.common.lifecycle.LifecycleStart;
import org.apache.druid.java.util.common.lifecycle.LifecycleStop;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.server.DruidNode;
import org.apache.druid.utils.CloseableUtils;

import java.io.Closeable;
import java.net.SocketTimeoutException;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

@ManageLifecycle
public class K8sDruidNodeDiscoveryProvider extends DruidNodeDiscoveryProvider
{
  private static final Logger LOGGER = new Logger(K8sDruidNodeDiscoveryProvider.class);

  private final PodInfo podInfo;
  private final K8sDiscoveryConfig discoveryConfig;

  private final K8sApiClient k8sApiClient;

  private ScheduledExecutorService listenerExecutor;

  private final ConcurrentHashMap<NodeRole, NodeRoleWatcher> nodeTypeWatchers = new ConcurrentHashMap<>();

  private final LifecycleLock lifecycleLock = new LifecycleLock();

  private final Supplier<K8sWatchBackoff> backoffFactory;

  @Inject
  public K8sDruidNodeDiscoveryProvider(
      PodInfo podInfo,
      K8sDiscoveryConfig discoveryConfig,
      K8sApiClient k8sApiClient
  )
  {
    this(
        podInfo,
        discoveryConfig,
        k8sApiClient,
        () -> new K8sWatchBackoff(
            discoveryConfig.getWatcherRetryBaseDelay().getMillis(),
            discoveryConfig.getWatcherRetryMaxDelay().getMillis()
        )
    );
  }

  /**
   * Waits up to {@code watcherErrorRetryWaitMS} (at random) between attempts, without growing.
   */
  @VisibleForTesting
  K8sDruidNodeDiscoveryProvider(
      PodInfo podInfo,
      K8sDiscoveryConfig discoveryConfig,
      K8sApiClient k8sApiClient,
      long watcherErrorRetryWaitMS
  )
  {
    this(
        podInfo,
        discoveryConfig,
        k8sApiClient,
        () -> new K8sWatchBackoff(watcherErrorRetryWaitMS, watcherErrorRetryWaitMS)
    );
  }

  @VisibleForTesting
  K8sDruidNodeDiscoveryProvider(
      PodInfo podInfo,
      K8sDiscoveryConfig discoveryConfig,
      K8sApiClient k8sApiClient,
      Supplier<K8sWatchBackoff> backoffFactory
  )
  {
    this.podInfo = podInfo;
    this.discoveryConfig = discoveryConfig;
    this.k8sApiClient = k8sApiClient;
    this.backoffFactory = backoffFactory;
  }

  @Override
  public BooleanSupplier getForNode(DruidNode node, NodeRole nodeRole)
  {
    return () -> k8sApiClient.listPods(
        podInfo.getPodNamespace(),
        K8sDruidNodeAnnouncer.getLabelSelectorForNode(discoveryConfig, nodeRole, node),
        nodeRole, discoveryConfig.getTerminatingStateCheckDuration()
    ).getDruidNodes().containsKey(node.getHostAndPortToUse());
  }

  @Override
  public DruidNodeDiscovery getForNodeRole(NodeRole nodeType)
  {
    return getForNodeRole(nodeType, true);
  }

  @VisibleForTesting
  NodeRoleWatcher getForNodeRole(NodeRole nodeType, boolean startAfterCreation)
  {
    Preconditions.checkState(lifecycleLock.awaitStarted(1, TimeUnit.MILLISECONDS));

    return nodeTypeWatchers.computeIfAbsent(
        nodeType,
        nType -> {
          LOGGER.info("Creating NodeRoleWatcher for role[%s].", nType);
          NodeRoleWatcher nodeRoleWatcher = new NodeRoleWatcher(
              listenerExecutor,
              nType,
              podInfo,
              discoveryConfig,
              k8sApiClient,
              backoffFactory.get()
          );
          if (startAfterCreation) {
            nodeRoleWatcher.start();
          }
          LOGGER.info("Created NodeRoleWatcher for role[%s].", nType);
          return nodeRoleWatcher;
        }
    );
  }

  @LifecycleStart
  public void start()
  {
    if (!lifecycleLock.canStart()) {
      throw new ISE("can't start.");
    }

    try {
      LOGGER.info("starting");

      // This is single-threaded to ensure that all listener calls are executed precisely in the oder of add/remove
      // event occurences.
      listenerExecutor = Execs.scheduledSingleThreaded("K8sDruidNodeDiscoveryProvider-ListenerExecutor");

      LOGGER.info("started");

      lifecycleLock.started();
    }
    finally {
      lifecycleLock.exitStart();
    }
  }

  @LifecycleStop
  public void stop()
  {
    if (!lifecycleLock.canStop()) {
      throw new ISE("can't stop.");
    }

    LOGGER.info("stopping");

    for (NodeRoleWatcher watcher : nodeTypeWatchers.values()) {
      watcher.stop();
    }
    listenerExecutor.shutdownNow();

    LOGGER.info("stopped");
  }

  @VisibleForTesting
  static class NodeRoleWatcher implements DruidNodeDiscovery
  {
    private static final Logger LOGGER = new Logger(NodeRoleWatcher.class);

    private final PodInfo podInfo;
    private final K8sDiscoveryConfig discoveryConfig;

    private final K8sApiClient k8sApiClient;

    private ExecutorService watchExecutor;

    private final LifecycleLock lifecycleLock = new LifecycleLock();

    private static final Closeable STOP_MARKER = () -> {};

    /**
     * How long {@link BaseNodeRoleWatcher} waits for the first list before it reports the role as initialized without
     * any nodes.
     */
    private static final long INITIALIZATION_TIMEOUT_MILLIS =
        TimeUnit.SECONDS.toMillis(BaseNodeRoleWatcher.DEFAULT_TIMEOUT_SECONDS);

    /**
     * Limit on the wait between failed lists within {@link #INITIALIZATION_TIMEOUT_MILLIS}, low enough to list again
     * before the timeout if the API server comes back.
     */
    @VisibleForTesting
    static final long INITIALIZATION_RETRY_LIMIT_MILLIS = 5_000;

    private final NodeRole nodeRole;
    private final BaseNodeRoleWatcher baseNodeRoleWatcher;

    // Used only from the watch thread.
    private final K8sWatchBackoff backoff;

    // Set before stop() interrupts the watch thread.
    private volatile boolean stopping = false;

    NodeRoleWatcher(
        ScheduledExecutorService listenerExecutor,
        NodeRole nodeRole,
        PodInfo podInfo,
        K8sDiscoveryConfig discoveryConfig,
        K8sApiClient k8sApiClient,
        K8sWatchBackoff backoff
    )
    {
      this.podInfo = podInfo;
      this.discoveryConfig = discoveryConfig;
      this.k8sApiClient = k8sApiClient;

      this.nodeRole = nodeRole;
      this.baseNodeRoleWatcher = BaseNodeRoleWatcher.create(listenerExecutor, nodeRole);

      this.backoff = backoff;
    }

    private void watch()
    {
      String labelSelector = K8sDruidNodeAnnouncer.getLabelSelectorForNodeRole(discoveryConfig, nodeRole);
      boolean cacheInitialized = false;

      if (!lifecycleLock.awaitStarted()) {
        LOGGER.error("Lifecycle not started, Exited Watch for role[%s].", nodeRole);
        return;
      }

      // Create a scheduled executor for periodic listing
      ScheduledExecutorService periodicListExecutor = Execs.scheduledSingleThreaded(
          "K8sDruidNodeDiscoveryProvider-PeriodicList-" + nodeRole.getJsonName()
      );

      // Schedule periodic listing every minute
      periodicListExecutor.scheduleAtFixedRate(() -> {
        try {
          if (lifecycleLock.awaitStarted(1, TimeUnit.MILLISECONDS)) {
            LOGGER.info("Performing periodic pod listing for NodeRole [%s]", nodeRole);
            DiscoveryDruidNodeList list = k8sApiClient.listPods(
                podInfo.getPodNamespace(), 
                labelSelector, 
                nodeRole, discoveryConfig.getTerminatingStateCheckDuration()
            );
            baseNodeRoleWatcher.resetNodes(list.getDruidNodes());
          }
        }
        catch (Throwable ex) {
          LOGGER.error(ex, "Error during periodic pod listing for NodeRole [%s]", nodeRole);
        }
      }, 120000, discoveryConfig.getPeriodicListInterval().getMillis(), TimeUnit.MILLISECONDS);

      final long startNanos = System.nanoTime();
      while (lifecycleLock.awaitStarted(1, TimeUnit.MILLISECONDS)) {
        try {
          DiscoveryDruidNodeList list = k8sApiClient.listPods(podInfo.getPodNamespace(), labelSelector, nodeRole, discoveryConfig.getTerminatingStateCheckDuration());
          baseNodeRoleWatcher.resetNodes(list.getDruidNodes());

          if (!cacheInitialized) {
            baseNodeRoleWatcher.cacheInitialized();
            cacheInitialized = true;
          }

          keepWatching(
              labelSelector,
              list.getResourceVersion()
          );
        }
        catch (Throwable ex) {
          if (stopping) {
            // Interrupted by stop(), not a failed list.
            break;
          }
          final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
          final long delayMillis =
              backoff.nextFailureDelayMillis(ex, listRetryLimitMillis(cacheInitialized, elapsedMillis));
          LOGGER.error(
              ex,
              "Failed to list pods for role[%s], retrying in [%,d]ms (consecutive failures[%d]).",
              nodeRole,
              delayMillis,
              backoff.getConsecutiveFailures()
          );
          sleep(delayMillis);
        }
      }

      periodicListExecutor.shutdownNow();
      LOGGER.info("Exited Watch for role[%s].", nodeRole);
    }

    /**
     * Limit on the wait after a failed list. It is lower while a list can still beat the initialization timeout. After
     * that the full backoff applies, so processes started during a long outage don't keep retrying quickly.
     */
    @VisibleForTesting
    static long listRetryLimitMillis(boolean cacheInitialized, long elapsedMillis)
    {
      return !cacheInitialized && elapsedMillis < INITIALIZATION_TIMEOUT_MILLIS
             ? INITIALIZATION_RETRY_LIMIT_MILLIS
             : Long.MAX_VALUE;
    }

    private void keepWatching(String labelSelector, String resourceVersion)
    {
      String nextResourceVersion = resourceVersion;
      boolean resuming = false;
      while (lifecycleLock.awaitStarted(1, TimeUnit.MILLISECONDS)) {
        // Whether an earlier watch since the last list has ended, so this one may ask for history that has expired.
        final boolean resumed = resuming;
        resuming = true;
        try {
          WatchResult iter =
              k8sApiClient.watchPods(
                  podInfo.getPodNamespace(),
                  labelSelector,
                  nextResourceVersion,
                  nodeRole,
                  discoveryConfig.getTerminatingStateCheckDuration()
              );

          if (iter == null) {
            // The watch history we would resume from has expired (410 Gone), so start over with a full list. Every
            // watcher gets this at once when the API server comes back after an outage, so spread the lists out.
            final long delayMillis = nextExpiredHistoryDelayMillis(resumed);
            LOGGER.info(
                "Watch history for role[%s] expired, listing pods again in [%,d]ms.",
                nodeRole,
                delayMillis
            );
            sleep(delayMillis);
            return;
          }

          boolean restartWatch = false;
          boolean errorEvent = false;
          boolean healthy = false;
          final long openedNanos = System.nanoTime();
          try {
            while (iter.hasNext()) {
              Watch.Response<DiscoveryDruidNodeAndResourceVersion> item = iter.next();
              if (item != null && item.type != null && item.object != null) {
                switch (item.type) {
                  case WatchResult.ADDED:
                    baseNodeRoleWatcher.childAdded(item.object.getNode());
                    break;
                  case WatchResult.DELETED:
                  case WatchResult.NOT_READY:
                    // Use skipIfUnknown=true for all k8s discovery removals.
                    // DELETED can fire after NOT_READY (so the service is already removed), or before ADDED (pod deleted before becoming ready).
                    // NOT_READY can repeat during CrashLoopBackOff. None of these warrant the error-level logging that
                    // comes with trying to remove an unknown service.
                    baseNodeRoleWatcher.childRemoved(item.object.getNode(), true);
                    break;
                  default:
                }

                // This should be updated after the action has been dealt with successfully
                nextResourceVersion = item.object.getResourceVersion();

              } else {
                // Try again by starting the watch from the beginning. This can happen if the
                // watch goes bad.
                LOGGER.debug("Received NULL item while watching role[%s]. Restarting watch.", this.nodeRole);
                restartWatch = true;
                errorEvent = item != null && WatchResult.ERROR.equals(item.type);
                break;
              }
            }
          }
          finally {
            healthy = backoff.watchEnded(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - openedNanos));
            iter.close();
          }

          if (restartWatch) {
            // Back off so a pod with an undeserializable announcement can't drive a tight relist loop. An ERROR event
            // is usually how the API server reports expired history, so treat it the same as a 410.
            final long delayMillis =
                errorEvent ? nextExpiredHistoryDelayMillis(resumed) : backoff.nextFailureDelayMillis(null);
            LOGGER.info(
                "Restarting watch for role[%s] with a full list in [%,d]ms (consecutive failures[%d]).",
                nodeRole,
                delayMillis,
                backoff.getConsecutiveFailures()
            );
            sleep(delayMillis);
            return;
          }

          // The API server closed the watch without an error, as it does periodically and when it restarts. Resume
          // from where we were, after a short random wait so that watchers closed together don't reconnect together. If
          // it closed soon after opening, back off in case that keeps happening.
          sleep(healthy ? backoff.nextReconnectDelayMillis() : backoff.nextFailureDelayMillis(null));
        }
        catch (SocketTimeoutException ex) {
          // socket read timeout can happen normally due to k8s not having anything new to push leading to socket
          // read timeout, so no error log
          sleep(backoff.nextReconnectDelayMillis());
        }
        catch (Throwable ex) {
          final long delayMillis = backoff.nextFailureDelayMillis(ex);
          LOGGER.error(
              ex,
              "Error while watching role[%s], retrying in [%,d]ms (consecutive failures[%d]).",
              nodeRole,
              delayMillis,
              backoff.getConsecutiveFailures()
          );
          sleep(delayMillis);
        }
      }
    }

    /**
     * How long to wait before listing again because the watch history has expired. If we were resuming, such as after an
     * outage, the API server is back and the waits before this one have already spread the watchers out, so start over
     * from the base delay. If the history expired right after a list, keep backing off instead of listing in a loop.
     */
    private long nextExpiredHistoryDelayMillis(boolean resumed)
    {
      if (resumed) {
        backoff.reset();
      }
      return backoff.nextFailureDelayMillis(null);
    }

    private void sleep(long ms)
    {
      if (stopping) {
        return;
      }
      try {
        Thread.sleep(ms);
      }
      catch (InterruptedException e) {
        // When stopping, leave the interrupt flag clear: the watch loops then see that the lifecycle has stopped and
        // exit, while with the flag set LifecycleLock.awaitStarted() would throw.
        if (!stopping) {
          Thread.currentThread().interrupt();
        }
      }
    }

    public void start()
    {
      if (!lifecycleLock.canStart()) {
        throw new ISE("can't start.");
      }

      try {
        LOGGER.info("Starting NodeRoleWatcher for role[%s]...", nodeRole);
        this.watchExecutor = Execs.singleThreaded(this.getClass().getName() + nodeRole.getJsonName());
        watchExecutor.submit(this::watch);
        lifecycleLock.started();
        LOGGER.info("Started NodeRoleWatcher for role[%s].", nodeRole);
      }
      finally {
        lifecycleLock.exitStart();
      }

    }

    public void stop()
    {
      if (!lifecycleLock.canStop()) {
        throw new ISE("can't stop.");
      }

      try {
        LOGGER.info("Stopping NodeRoleWatcher for role[%s]...", nodeRole);
        // STOP_MARKER cannot throw exceptions on close(), so this is OK.
        CloseableUtils.closeAndSuppressExceptions(STOP_MARKER, e -> {});
        stopping = true;
        watchExecutor.shutdownNow();

        if (!watchExecutor.awaitTermination(15, TimeUnit.SECONDS)) {
          LOGGER.warn("Failed to stop watchExecutor for role[%s]", nodeRole);
        }
        LOGGER.info("Stopped NodeRoleWatcher for role[%s].", nodeRole);
      }
      catch (Exception ex) {
        LOGGER.error(ex, "Failed to stop NodeRoleWatcher for role[%s].", nodeRole);
      }
    }

    @Override
    public Collection<DiscoveryDruidNode> getAllNodes()
    {
      return baseNodeRoleWatcher.getAllNodes();
    }

    @Override
    public void registerListener(Listener listener)
    {
      baseNodeRoleWatcher.registerListener(listener);
    }
  }
}
