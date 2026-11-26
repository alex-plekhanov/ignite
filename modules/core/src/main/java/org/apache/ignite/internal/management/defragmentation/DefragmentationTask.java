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

package org.apache.ignite.internal.management.defragmentation;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compute.ComputeJob;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.management.defragmentation.DefragmentationCommand.DefragmentationCancelCommandArg;
import org.apache.ignite.internal.management.defragmentation.DefragmentationCommand.DefragmentationStatusCommandArg;
import org.apache.ignite.internal.processors.cache.persistence.defragmentation.IgniteDefragmentation;
import org.apache.ignite.internal.processors.cluster.DiscoveryDataClusterState;
import org.apache.ignite.internal.processors.task.GridInternal;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorJob;
import org.apache.ignite.internal.visor.VisorMultiNodeTask;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.cluster.ClusterState.INACTIVE;
import static org.apache.ignite.internal.processors.cache.GridCacheUtils.extractDataStorage;

/** */
@GridInternal
public class DefragmentationTask extends VisorMultiNodeTask
    <DefragmentationStatusCommandArg, DefragmentationTaskResult, DefragmentationTaskResult> {
    /** Serial version uid. */
    private static final long serialVersionUID = 0L;

    /** Whether the command was mapped to all persistent servers. */
    private boolean clusterWide;

    /** {@inheritDoc} */
    @Override protected Map<? extends ComputeJob, ClusterNode> map0(
        List<ClusterNode> subgrid,
        VisorTaskArgument<DefragmentationStatusCommandArg> arg
    ) {
        GridKernalContext ctx = ignite.context();
        DiscoveryDataClusterState state = ctx.state().clusterState();
        boolean maintenance = ctx.maintenanceRegistry().isMaintenanceMode();
        boolean start = taskArg instanceof DefragmentationStartCommandArg;

        if (start && (maintenance || state.transition() || state.state() != INACTIVE))
            throw new IgniteException("Starting defragmentation requires a stable inactive cluster outside maintenance mode.");

        clusterWide = !maintenance && state.lastState() == INACTIVE && !(taskArg instanceof DefragmentationScheduleCommandArg);

        if (!clusterWide)
            return super.map0(subgrid, arg);

        Map<ComputeJob, ClusterNode> jobs = new LinkedHashMap<>();

        for (ClusterNode node : subgrid) {
            if (node.isClient() || !CU.isPersistenceEnabled(extractDataStorage(node, ctx.marshallerContext().jdkMarshaller(),
                U.resolveClassLoader(ctx.config()))))
                continue;

            // Preserve cancellation of a scheduled task on the connected node only.
            jobs.put(new DefragmentationJob(taskArg, debug, !arg.getNodes().contains(node.id())), node);
        }

        if (jobs.isEmpty())
            throw new IgniteException("No persistent server nodes are available for defragmentation.");

        return jobs;
    }

    /** {@inheritDoc} */
    @Override protected VisorJob<DefragmentationStatusCommandArg, DefragmentationTaskResult> job(
        DefragmentationStatusCommandArg arg
    ) {
        return new DefragmentationJob(arg, debug, false);
    }

    /** {@inheritDoc} */
    @Nullable @Override protected DefragmentationTaskResult reduce0(List<ComputeJobResult> results) {
        if (clusterWide || taskArg instanceof DefragmentationScheduleCommandArg) {
            StringBuilder msg = new StringBuilder();
            boolean success = true;

            for (ComputeJobResult res : results) {
                msg.append(res.getNode().consistentId()).append(":\n");

                DefragmentationTaskResult data = res.getData();

                if (data == null) {
                    success = false;
                    msg.append("    err=").append(res.getException()).append('\n');
                }
                else {
                    success &= data.isSuccess();
                    msg.append("    success=").append(data.isSuccess()).append('\n');
                    msg.append("    msg=").append(data.getMessage()).append('\n');
                }
            }

            return new DefragmentationTaskResult(!clusterWide || success, msg.toString());
        }

        assert results.size() == 1;

        ComputeJobResult res = results.get(0);

        if (res.getException() == null)
            return res.getData();

        throw res.getException();
    }

    /** */
    private static class DefragmentationJob extends VisorJob<DefragmentationStatusCommandArg, DefragmentationTaskResult> {
        /** Serial version uid. */
        private static final long serialVersionUID = 0L;

        /** Whether cancellation is restricted to a running local operation. */
        private final boolean cancelLocalOnly;

        /**
         * Create job with specified argument.
         *
         * @param arg Job argument.
         * @param debug Flag indicating whether debug information should be printed into node log.
         * @param cancelLocalOnly Whether cancellation is restricted to a running local operation.
         */
        protected DefragmentationJob(@Nullable DefragmentationStatusCommandArg arg, boolean debug, boolean cancelLocalOnly) {
            super(arg, debug);

            this.cancelLocalOnly = cancelLocalOnly;
        }

        /** {@inheritDoc} */
        @Override protected DefragmentationTaskResult run(
            @Nullable DefragmentationStatusCommandArg arg
        ) throws IgniteException {
            if (arg instanceof DefragmentationScheduleCommandArg)
                return runSchedule((DefragmentationScheduleCommandArg)arg);

            if (arg instanceof DefragmentationStartCommandArg)
                return runStart((DefragmentationStartCommandArg)arg);

            if (arg instanceof DefragmentationCancelCommandArg)
                return runCancel();

            if (arg instanceof DefragmentationStatusCommandArg)
                return runStatus();

            throw new IllegalArgumentException("Operation: " + arg);
        }

        /** Starts defragmentation in the background on this node. */
        private DefragmentationTaskResult runStart(DefragmentationStartCommandArg arg) {
            List<String> caches = F.isEmpty(arg.caches()) ? Collections.emptyList() : Arrays.asList(arg.caches());

            try {
                ignite.context().defragmentation().startLocalDefragmentation(caches);

                return new DefragmentationTaskResult(true, "Local defragmentation started.");
            }
            catch (IgniteCheckedException e) {
                return new DefragmentationTaskResult(false, e.getMessage());
            }
        }

        /** */
        private DefragmentationTaskResult runSchedule(DefragmentationScheduleCommandArg arg) {
            final IgniteDefragmentation defragmentation = ignite.context().defragmentation();

            final IgniteDefragmentation.ScheduleResult scheduleResult;

            try {
                scheduleResult = defragmentation.schedule(F.isEmpty(arg.caches()) ? null : Arrays.asList(arg.caches()));
            }
            catch (IgniteCheckedException e) {
                return new DefragmentationTaskResult(false, e.getMessage());
            }

            String msg;

            switch (scheduleResult) {
                case SUCCESS_SUPERSEDED_PREVIOUS:
                    msg = "Scheduling completed successfully. Previously scheduled task has been removed.";
                    break;
                case SUCCESS:
                default:
                    msg = "Scheduling completed successfully.";
                    break;
            }

            return new DefragmentationTaskResult(true, msg);
        }

        /** */
        private DefragmentationTaskResult runStatus() {
            final IgniteDefragmentation defragmentation = ignite.context().defragmentation();

            try {
                return new DefragmentationTaskResult(true, defragmentation.status().toString());
            }
            catch (IgniteCheckedException e) {
                return new DefragmentationTaskResult(false, e.getMessage());
            }
        }

        /** */
        private DefragmentationTaskResult runCancel() {
            final IgniteDefragmentation defragmentation = ignite.context().defragmentation();

            try {
                if (cancelLocalOnly) {
                    boolean cancelled = defragmentation.cancelLocalDefragmentation();

                    return new DefragmentationTaskResult(true, cancelled ? "Defragmentation cancelled successfully."
                        : "No running local defragmentation on this node.");
                }

                final IgniteDefragmentation.CancelResult cancelResult = defragmentation.cancel();

                String msg;

                switch (cancelResult) {
                    case SCHEDULED_NOT_FOUND:
                        msg = "Scheduled defragmentation task is not found.";
                        break;
                    case CANCELLED:
                        msg = "Defragmentation cancelled successfully.";
                        break;
                    case COMPLETED_OR_CANCELLED:
                        msg = "Defragmentation is already completed or has been cancelled previously.";
                        break;
                    case CANCELLED_SCHEDULED:
                    default:
                        msg = "Scheduled defragmentation task cancelled successfully.";
                        break;
                }

                return new DefragmentationTaskResult(true, msg);
            }
            catch (IgniteCheckedException e) {
                return new DefragmentationTaskResult(false, e.getMessage());
            }
        }
    }
}
