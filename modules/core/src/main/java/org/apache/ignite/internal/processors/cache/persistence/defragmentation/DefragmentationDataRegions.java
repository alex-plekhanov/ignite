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
import java.util.List;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_DEFRAGMENTATION_REGION_SIZE_PERCENTAGE;
import static org.apache.ignite.IgniteSystemProperties.getInteger;
import static org.apache.ignite.internal.util.IgniteUtils.GB;

/** Data region configuration for one local defragmentation run. */
public class DefragmentationDataRegions {
    /** Default percentage of the largest configured region reserved for defragmentation. */
    public static final int DFLT_DEFRAGMENTATION_REGION_SIZE_PERCENTAGE = 60;

    /** Region for the new partition and index data. */
    public static final String PART_REGION_NAME = "defragPartitionsDataRegion";

    /** Region for link mappings. */
    public static final String MAPPING_REGION_NAME = "defragMappingDataRegion";

    /** Resized default source region. */
    public final DataRegionConfiguration defaultRegion;

    /** Resized named source regions. */
    public final DataRegionConfiguration[] namedRegions;

    /** Temporary partition and index region. */
    public final DataRegionConfiguration partitions;

    /** Temporary link mapping region. */
    public final DataRegionConfiguration mappings;

    /**
     * @param memCfg Original storage configuration.
     * @param log Logger.
     */
    public DefragmentationDataRegions(DataStorageConfiguration memCfg, IgniteLogger log) {
        int defragmentationPercentage = getInteger(
            IGNITE_DEFRAGMENTATION_REGION_SIZE_PERCENTAGE, DFLT_DEFRAGMENTATION_REGION_SIZE_PERCENTAGE);

        List<DataRegionConfiguration> regionConfs = new ArrayList<>();

        regionConfs.add(new DataRegionConfiguration(memCfg.getDefaultDataRegionConfiguration()));

        if (memCfg.getDataRegionConfigurations() != null) {
            for (DataRegionConfiguration region : memCfg.getDataRegionConfigurations())
                regionConfs.add(new DataRegionConfiguration(region));
        }

        long totalDefrRegionSize = 0;
        long totalRegionsSize = 0;

        for (DataRegionConfiguration regionCfg : regionConfs) {
            totalDefrRegionSize = Math.max(
                totalDefrRegionSize,
                (long)(regionCfg.getMaxSize() * 0.01 * defragmentationPercentage)
            );

            totalRegionsSize += regionCfg.getMaxSize();
        }

        double shrinkPercentage = 1d * (totalRegionsSize - totalDefrRegionSize) / totalRegionsSize;

        for (DataRegionConfiguration region : regionConfs) {
            long newSize = (long)(region.getMaxSize() * shrinkPercentage);
            long newInitSize = Math.min(region.getInitialSize(), newSize);

            if (log.isInfoEnabled()) {
                log.info("Region size was reassigned by defragmentation reason: " +
                    "region = '" + region.getName() + "', " +
                    "oldInitialSize = '" + region.getInitialSize() + "', " +
                    "newInitialSize = '" + newInitSize + "', " +
                    "oldMaxSize = '" + region.getMaxSize() + "', " +
                    "newMaxSize = '" + newSize
                );
            }

            region.setMaxSize(newSize);
            region.setInitialSize(newInitSize);
            region.setCheckpointPageBufferSize(0);
        }

        long mappingRegionSize = Math.min(GB, (long)(totalDefrRegionSize * 0.1));

        defaultRegion = regionConfs.remove(0);
        namedRegions = regionConfs.toArray(new DataRegionConfiguration[0]);
        partitions = temporaryRegion(PART_REGION_NAME, totalDefrRegionSize - mappingRegionSize);
        mappings = temporaryRegion(MAPPING_REGION_NAME, mappingRegionSize);
    }

    /**
     * @param name Region name.
     * @param size Region size in bytes.
     * @return Temporary persistent region.
     */
    private static DataRegionConfiguration temporaryRegion(String name, long size) {
        return new DataRegionConfiguration().setName(name).setInitialSize(size).setMaxSize(size)
            .setPersistenceEnabled(true).setLazyMemoryAllocation(false);
    }
}
