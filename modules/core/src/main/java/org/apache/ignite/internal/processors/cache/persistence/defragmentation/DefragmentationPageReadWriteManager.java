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

import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.processors.cache.persistence.checkpoint.CheckpointProgress;
import org.apache.ignite.internal.processors.cache.persistence.pagemem.PageReadWriteManagerImpl;
import org.apache.ignite.lang.IgniteOutClosure;
import org.jetbrains.annotations.Nullable;

/** */
public class DefragmentationPageReadWriteManager extends PageReadWriteManagerImpl {
    /** Progress supplied by the checkpointer that owns these stores. */
    private volatile IgniteOutClosure<CheckpointProgress> checkpointProgress = () -> null;

    /**
     * @param ctx Kernal context.
     * @param name name.
     */
    public DefragmentationPageReadWriteManager(GridKernalContext ctx, String name) {
        super(ctx, new PageStoreMap(), name);
    }

    /** @param checkpointProgress Progress of the assigned checkpointer. */
    public void checkpointProgress(IgniteOutClosure<CheckpointProgress> checkpointProgress) {
        this.checkpointProgress = checkpointProgress;
    }

    /** @return Checkpoint progress if checkpointing has started. */
    public @Nullable CheckpointProgress checkpointProgress() {
        return checkpointProgress.apply();
    }

    /** */
    public PageStoreMap pageStoreMap() {
        return (PageStoreMap)pageStores;
    }
}
