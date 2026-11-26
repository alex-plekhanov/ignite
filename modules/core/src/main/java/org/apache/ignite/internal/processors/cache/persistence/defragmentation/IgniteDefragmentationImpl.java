/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.internal.processors.cache.persistence.defragmentation;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.failure.FailureContext;
import org.apache.ignite.failure.FailureType;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.cache.persistence.IgniteCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.cache.persistence.defragmentation.CachePartitionDefragmentationManager.Status;
import org.apache.ignite.internal.processors.cache.persistence.defragmentation.maintenance.DefragmentationWorkflowCallback;
import org.apache.ignite.internal.processors.cluster.DiscoveryDataClusterState;
import org.apache.ignite.internal.util.future.GridFutureAdapter;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.maintenance.MaintenanceAction;
import org.apache.ignite.maintenance.MaintenanceRegistry;
import org.apache.ignite.maintenance.MaintenanceTask;
import org.apache.ignite.thread.IgniteThread;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.processors.cache.persistence.defragmentation.maintenance.DefragmentationParameters.DEFRAGMENTATION_MNTC_TASK_NAME;
import static org.apache.ignite.internal.processors.cache.persistence.defragmentation.maintenance.DefragmentationParameters.fromStore;
import static org.apache.ignite.internal.processors.cache.persistence.defragmentation.maintenance.DefragmentationParameters.toStore;

/**
 * Defragmentation operation service implementation.
 */
public class IgniteDefragmentationImpl implements IgniteDefragmentation {
    /** Kernal context. */
    private final GridKernalContext ctx;

    /** Serializes local admission, activation checks and cancellation. */
    private final Object mux = new Object();

    /** Current operation. Guarded by mux. */
    private LocalOperation localOperation;

    /** Last result, without cache group or page memory references. Guarded by mux. */
    private DefragmentationStatus lastLocalStatus;

    /** Worker of the isolated maintenance workflow. */
    private volatile CachePartitionDefragmentationManager maintenanceWorker;

    /** Any cleanup failure that makes it unsafe to activate local storage. */
    private volatile Throwable cleanupFailure;

    /** Whether the node is stopping. Guarded by mux. */
    private boolean stopping;

    /** */
    public IgniteDefragmentationImpl(GridKernalContext ctx) {
        this.ctx = ctx;
    }

    /** {@inheritDoc} */
    @Override public void startLocalDefragmentation(List<String> cacheNames) throws IgniteCheckedException {
        List<String> caches = new ArrayList<>(cacheNames);
        LocalOperation operation = reserveLocalDefragmentation();

        try {
            Thread thread = new IgniteThread(ctx.igniteInstanceName(), "defragmentation-thread", () -> {
                try {
                    runLocalDefragmentation(operation, caches);
                }
                catch (IgniteCheckedException | RuntimeException e) {
                    ctx.log(getClass()).error("Local defragmentation failed", e);
                }
            });

            thread.setDaemon(true);
            thread.start();
        }
        catch (RuntimeException | Error e) {
            finishLocalOperation(operation, e);

            throw e;
        }
    }

    /** {@inheritDoc} */
    @Override public void defragmentLocally(List<String> cacheNames) throws IgniteCheckedException {
        runLocalDefragmentation(reserveLocalDefragmentation(), cacheNames);
    }

    /** Reserves the local storage before returning control to the caller. */
    private LocalOperation reserveLocalDefragmentation() throws IgniteCheckedException {
        IgniteCacheDatabaseSharedManager database = ctx.cache().context().database();

        if (!(database instanceof GridCacheDatabaseSharedManager))
            throw new IgniteCheckedException("Local defragmentation requires a persistent server.");

        GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)database;
        LocalOperation operation = new LocalOperation(db);

        synchronized (mux) {
            if (ctx.clientNode() || ctx.isStopping() || stopping || ctx.maintenanceRegistry().isMaintenanceMode())
                throw new IgniteCheckedException("Local defragmentation requires a running inactive cluster.");

            if (localOperation != null)
                throw new IgniteCheckedException("Local defragmentation is already running.");

            localOperation = operation;

            DiscoveryDataClusterState state = ctx.state().clusterState();

            if (state.state() != ClusterState.INACTIVE || state.transition()) {
                localOperation = null;

                throw new IgniteCheckedException("Local defragmentation requires a stable inactive cluster.");
            }

            if (!db.cleanlyDeactivated()) {
                localOperation = null;

                throw new IgniteCheckedException("Local storage requires a confirmed clean deactivation. " +
                    "Activate and deactivate the cluster before retrying.");
            }
        }

        return operation;
    }

    /** Runs a reserved operation and releases its storage before completing it. */
    private void runLocalDefragmentation(LocalOperation operation, List<String> cacheNames) throws IgniteCheckedException {
        GridCacheDatabaseSharedManager db = operation.db;
        Throwable failure = null;

        try {
            try {
                db.openDefragmentationStorage(cacheNames);

                CachePartitionDefragmentationManager worker = db.createDefragmentationWorker(cacheNames);

                synchronized (mux) {
                    operation.worker = worker;

                    if (operation.cancelRequested)
                        worker.requestCancellation();
                }

                worker.executeDefragmentation();
            }
            finally {
                try {
                    db.closeDefragmentationStorage();

                    if (operation.worker != null) {
                        if (!operation.worker.resourcesReleased()) {
                            throw new IgniteCheckedException("Failed to close temporary defragmentation resources.",
                                operation.worker.completionFuture().error());
                        }

                        operation.worker.cleanupFiles();
                    }
                }
                catch (IgniteCheckedException | RuntimeException | Error e) {
                    db.invalidateCleanDeactivation();

                    cleanupFailure = e;

                    ctx.failure().process(new FailureContext(FailureType.CRITICAL_ERROR, e));

                    throw e;
                }
            }
        }
        catch (Throwable e) {
            failure = e;

            throw e;
        }
        finally {
            finishLocalOperation(operation, failure);
        }
    }

    /** Publishes completion only after all local resources and files have been handled. */
    private void finishLocalOperation(LocalOperation operation, @Nullable Throwable failure) {
        try {
            String outcome;

            if (failure != null)
                outcome = "Local defragmentation failed: " + failure.getMessage();
            else if (operation.worker.cancelled())
                outcome = "Local defragmentation cancelled.";
            else
                outcome = "Local defragmentation completed.";

            DefragmentationStatus result = statusSnapshot(operation.status(), operation.startTime,
                System.currentTimeMillis(), outcome);

            synchronized (mux) {
                lastLocalStatus = result;
            }
        }
        finally {
            synchronized (mux) {
                localOperation = null;
            }

            operation.completion.onDone(failure);
        }
    }

    /** {@inheritDoc} */
    @Override public boolean localDefragmentationInProgress() {
        synchronized (mux) {
            return localOperation != null;
        }
    }

    /** {@inheritDoc} */
    @Override public boolean cancelLocalDefragmentation() throws IgniteCheckedException {
        LocalOperation operation;

        synchronized (mux) {
            operation = localOperation;

            if (operation == null)
                return false;

            operation.cancelRequested = true;

            if (operation.worker != null)
                operation.worker.requestCancellation();
        }

        operation.completion.getUninterruptibly();

        return true;
    }

    /** {@inheritDoc} */
    @Override public void checkCanActivate() throws IgniteCheckedException {
        if (localDefragmentationInProgress())
            throw new IgniteCheckedException("Cannot activate the cluster while local defragmentation is running.");

        if (cleanupFailure != null)
            throw new IgniteCheckedException(
                "Local defragmentation did not close its storage safely.", cleanupFailure);
    }

    /** {@inheritDoc} */
    @Override public void onNodeStopping() {
        synchronized (mux) {
            stopping = true;
        }

        try {
            cancelLocalDefragmentation();
        }
        catch (IgniteCheckedException e) {
            U.warn(ctx.log(getClass()), "Local defragmentation failed while stopping the node.", e);
        }

        CachePartitionDefragmentationManager worker = maintenanceWorker;

        if (worker != null)
            worker.cancel();
    }

    /** {@inheritDoc} */
    @Override public boolean maintenanceScheduled() {
        return ctx.maintenanceRegistry().activeMaintenanceTask(DEFRAGMENTATION_MNTC_TASK_NAME) != null;
    }

    /** {@inheritDoc} */
    @Override public void registerMaintenanceWorkflow(GridCacheDatabaseSharedManager dbMgr)
        throws IgniteCheckedException {
        ctx.maintenanceRegistry().registerWorkflowCallbackIfTaskExists(DEFRAGMENTATION_MNTC_TASK_NAME, task -> {
            CachePartitionDefragmentationManager worker =
                dbMgr.createDefragmentationWorker(fromStore(task).cacheNames());

            maintenanceWorker = worker;

            return new DefragmentationWorkflowCallback(ctx, dbMgr, worker);
        });
    }

    /** {@inheritDoc} */
    @Override public IgniteInternalFuture<?> maintenanceCompletionFuture() {
        return maintenanceWorker.completionFuture();
    }

    /** @return Current worker, if one has been prepared. */
    private @Nullable CachePartitionDefragmentationManager worker() {
        synchronized (mux) {
            return localOperation == null ? maintenanceWorker : localOperation.worker;
        }
    }

    /** {@inheritDoc} */
    @Override public ScheduleResult schedule(List<String> cacheNames) throws IgniteCheckedException {
        final MaintenanceRegistry maintenanceRegistry = ctx.maintenanceRegistry();

        MaintenanceTask oldTask;

        try {
            oldTask = maintenanceRegistry.registerMaintenanceTask(toStore(cacheNames != null ? cacheNames : Collections.emptyList()));
        }
        catch (IgniteCheckedException e) {
            throw new IgniteCheckedException("Scheduling failed: " + e.getMessage());
        }

        return oldTask != null ? ScheduleResult.SUCCESS_SUPERSEDED_PREVIOUS : ScheduleResult.SUCCESS;
    }

    /** {@inheritDoc} */
    @Override public CancelResult cancel() throws IgniteCheckedException {
        final MaintenanceRegistry maintenanceRegistry = ctx.maintenanceRegistry();

        if (!maintenanceRegistry.isMaintenanceMode()) {
            if (cancelLocalDefragmentation())
                return CancelResult.CANCELLED;

            boolean deleted = maintenanceRegistry.unregisterMaintenanceTask(DEFRAGMENTATION_MNTC_TASK_NAME);

            return deleted ? CancelResult.CANCELLED_SCHEDULED : CancelResult.SCHEDULED_NOT_FOUND;
        }
        else {
            List<MaintenanceAction<?>> actions;

            try {
                actions = maintenanceRegistry.actionsForMaintenanceTask(DEFRAGMENTATION_MNTC_TASK_NAME);
            }
            catch (IgniteException e) {
                return CancelResult.COMPLETED_OR_CANCELLED;
            }

            Optional<MaintenanceAction<?>> stopAct = actions.stream().filter(a -> "stop".equals(a.name())).findAny();

            assert stopAct.isPresent();

            try {
                Object res = stopAct.get().execute();

                assert res instanceof Boolean;

                boolean cancelled = (Boolean)res;

                return cancelled ? CancelResult.CANCELLED : CancelResult.COMPLETED_OR_CANCELLED;
            }
            catch (Exception e) {
                throw new IgniteCheckedException("Exception occurred: " + e.getMessage(), e);
            }
        }
    }

    /** {@inheritDoc} */
    @Override public DefragmentationStatus status() throws IgniteCheckedException {
        if (ctx.maintenanceRegistry().isMaintenanceMode()) {
            CachePartitionDefragmentationManager worker = maintenanceWorker;

            if (worker == null)
                throw new IgniteCheckedException("There's no active defragmentation process on the node.");

            Status status = worker.status();
            long finish = status.getFinishTs();

            return statusSnapshot(status, status.getStartTs(), finish == 0 ? System.currentTimeMillis() : finish, null);
        }

        LocalOperation operation;
        boolean cancelRequested;

        synchronized (mux) {
            operation = localOperation;

            if (operation == null && lastLocalStatus != null)
                return lastLocalStatus;

            cancelRequested = operation != null && operation.cancelRequested;
        }

        if (operation == null && ctx.state().clusterState().lastState() == ClusterState.INACTIVE)
            throw new IgniteCheckedException("No local defragmentation has been started on this node.");

        if (operation == null)
            throw new IgniteCheckedException("Node is not in maintenance mode.");

        return statusSnapshot(operation.status(), operation.startTime, System.currentTimeMillis(),
            cancelRequested ? "Local defragmentation cancellation requested." : "Local defragmentation is running.");
    }

    /** Creates a detached snapshot of progress and timing. */
    private DefragmentationStatus statusSnapshot(
        @Nullable Status status,
        long startTs,
        long finishTs,
        @Nullable String localState
    ) {
        long elapsedTime = finishTs - startTs;

        if (status == null) {
            return new DefragmentationStatus(Collections.emptyMap(), Collections.emptyMap(), Collections.emptySet(),
                Collections.emptySet(), 0, 0, startTs, elapsedTime, localState);
        }

        Map<String, CompletedDefragmentationInfo> completedCaches = new HashMap<>();
        Map<String, InProgressDefragmentationInfo> progressCaches = new HashMap<>();

        status.getFinishedGroups().forEach((context, progress) -> {
            final String name = context.cacheOrGroupName();

            final long oldSize = progress.getOldSize();
            final long newSize = progress.getNewSize();
            final long cgElapsedTime = progress.getFinishTs() - progress.getStartTs();

            final CompletedDefragmentationInfo info = new CompletedDefragmentationInfo(cgElapsedTime, oldSize, newSize);
            completedCaches.put(name, info);
        });

        status.getProgressGroups().forEach((context, progress) -> {
            final String name = context.cacheOrGroupName();

            final long cgElapsedTime = System.currentTimeMillis() - progress.getStartTs();
            final int partsTotal = progress.getPartsTotal();
            final int partsCompleted = progress.getPartsCompleted();

            final InProgressDefragmentationInfo info = new InProgressDefragmentationInfo(cgElapsedTime, partsCompleted, partsTotal);
            progressCaches.put(name, info);
        });

        return new DefragmentationStatus(
            Collections.unmodifiableMap(completedCaches),
            Collections.unmodifiableMap(progressCaches),
            Collections.unmodifiableSet(status.getScheduledGroups()),
            Collections.unmodifiableSet(status.getSkippedGroups()),
            status.getTotalPartitionCount(),
            status.getDefragmentedPartitionCount(),
            startTs,
            elapsedTime,
            localState
        );
    }

    /** {@inheritDoc} */
    @Override public boolean inProgress() {
        if (localDefragmentationInProgress())
            return true;

        CachePartitionDefragmentationManager worker = maintenanceWorker;

        return worker != null && !worker.completionFuture().isDone();
    }

    /** {@inheritDoc} */
    @Override public int processedPartitions() {
        CachePartitionDefragmentationManager worker = worker();

        if (worker != null)
            return worker.processedPartitions();

        synchronized (mux) {
            return localOperation != null || lastLocalStatus == null ? 0 : lastLocalStatus.getProcessedPartitions();
        }
    }

    /** {@inheritDoc} */
    @Override public int totalPartitions() {
        CachePartitionDefragmentationManager worker = worker();

        if (worker != null)
            return worker.totalPartitions();

        synchronized (mux) {
            return localOperation != null || lastLocalStatus == null ? 0 : lastLocalStatus.getTotalPartitions();
        }
    }

    /** {@inheritDoc} */
    @Override public long startTime() {
        synchronized (mux) {
            if (localOperation != null)
                return localOperation.startTime;

            if (lastLocalStatus != null)
                return lastLocalStatus.getStartTs();
        }

        CachePartitionDefragmentationManager worker = maintenanceWorker;

        return worker == null ? 0 : worker.startTime();
    }

    /** State owned by one local invocation from admission through storage cleanup. */
    private static class LocalOperation {
        /** Source storage. */
        private final GridCacheDatabaseSharedManager db;

        /** Time of admission. */
        private final long startTime = System.currentTimeMillis();

        /** Completes after closing source storage and cleaning up the temporary files. */
        private final GridFutureAdapter<Void> completion = new GridFutureAdapter<>();

        /** Published once storage is open and the worker has been prepared. */
        private volatile CachePartitionDefragmentationManager worker;

        /** Cancellation requested before or during execution. Guarded by the service lock. */
        private boolean cancelRequested;

        /** @param db Source storage. */
        private LocalOperation(GridCacheDatabaseSharedManager db) {
            this.db = db;
        }

        /** @return Progress if a worker has been prepared. */
        private @Nullable Status status() {
            CachePartitionDefragmentationManager worker = this.worker;

            return worker == null ? null : worker.status();
        }
    }
}
