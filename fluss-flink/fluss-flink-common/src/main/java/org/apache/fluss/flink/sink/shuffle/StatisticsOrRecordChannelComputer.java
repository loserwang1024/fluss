/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.flink.sink.shuffle;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.flink.row.RowWithOp;
import org.apache.fluss.flink.sink.ChannelComputer;
import org.apache.fluss.flink.sink.serializer.FlussSerializationSchema;
import org.apache.fluss.flink.sink.serializer.SerializerInitContextImpl;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.RowType;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * {@link ChannelComputer} for {@link StatisticsOrRecord} which will change shuffle based on shuffle
 * key traffic weights.
 */
@Internal
public class StatisticsOrRecordChannelComputer<InputT, K>
        implements ChannelComputer<StatisticsOrRecord<InputT, K>> {
    private static final Logger LOG =
            LoggerFactory.getLogger(StatisticsOrRecordChannelComputer.class);

    private static final double RANGE_LOAD_FACTOR = 1.25;
    private static final int RANGE_LOAD_DECAY_RECORDS_PER_CHANNEL = 32;

    private final @Nullable DataLakeFormat lakeFormat;
    private final RowType flussRowType;
    private final List<String> bucketKeys;
    private final ShuffleKeyExtractor<K> keyExtractor;
    private final FlussSerializationSchema<InputT> serializationSchema;
    private final int bucketNum;

    private transient int downstreamNumChannels;
    private transient KeyEncoder bucketKeyEncoder;
    private transient MapPartitioner delegatePartitioner;
    private transient AtomicLong roundRobinCounter;
    private transient BucketingFunction bucketingFunction;
    private transient Random random;

    public StatisticsOrRecordChannelComputer(
            RowType flussRowType,
            List<String> bucketKeys,
            ShuffleKeyExtractor<K> keyExtractor,
            int bucketNum,
            @Nullable DataLakeFormat lakeFormat,
            FlussSerializationSchema<InputT> serializationSchema) {
        checkArgument(keyExtractor != null, "Shuffle key extractor cannot be null.");
        this.flussRowType = flussRowType;
        this.bucketKeys = bucketKeys;
        this.keyExtractor = keyExtractor;
        this.bucketNum = bucketNum;
        this.lakeFormat = lakeFormat;
        this.serializationSchema = serializationSchema;
    }

    @Override
    public void setup(int numChannels) {
        LOG.info("Setting up with {} downstream channels", numChannels);
        this.downstreamNumChannels = numChannels;
        this.bucketingFunction = BucketingFunction.of(lakeFormat);
        this.bucketKeyEncoder = KeyEncoder.ofBucketKeyEncoder(flussRowType, bucketKeys, lakeFormat);
        try {
            this.serializationSchema.open(
                    new SerializerInitContextImpl(flussRowType, keyExtractor.isRange()));
        } catch (Exception e) {
            throw new FlussRuntimeException(e);
        }
        this.random = ThreadLocalRandom.current();
    }

    @Override
    public int channel(StatisticsOrRecord<InputT, K> wrapper) {
        if (wrapper == null) {
            throw new FlussRuntimeException("StatisticsOrRecord wrapper must not be null");
        }

        try {
            if (wrapper.isStatistics()) {
                this.delegatePartitioner = delegatePartitioner(wrapper.statistics());
                return (int)
                        (roundRobinCounter(downstreamNumChannels).getAndIncrement()
                                % downstreamNumChannels);
            } else {
                if (delegatePartitioner == null) {
                    delegatePartitioner = delegatePartitioner(null);
                }

                RowWithOp rowWithOp = serializationSchema.serialize(wrapper.record());
                InternalRow row = rowWithOp.getRow();
                K key = keyExtractor.getKey(row);
                return delegatePartitioner.select(key, rowWithOp, downstreamNumChannels);
            }
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    String.format(
                            "Failed to serialize static or record of type '%s' in FlinkRowDataChannelComputer: %s",
                            wrapper.getClass().getName(), e.getMessage()),
                    e);
        }
    }

    private boolean useBucketAssignment() {
        return !keyExtractor.isRange() && bucketKeys != null && !bucketKeys.isEmpty();
    }

    private AtomicLong roundRobinCounter(int numChannels) {
        if (roundRobinCounter == null) {
            // randomize the starting point to avoid synchronization across subtasks
            this.roundRobinCounter = new AtomicLong(new Random().nextInt(numChannels));
        }

        return roundRobinCounter;
    }

    private MapPartitioner delegatePartitioner(@Nullable DataStatistics<K> statistics) {
        return statistics == null
                ? new MapPartitioner()
                : new MapPartitioner(assignment(downstreamNumChannels, statistics.result()));
    }

    Map<K, PartitionAssignment> assignment(int downstreamParallelism, Map<K, Long> statistics) {
        statistics.forEach(
                (key, value) ->
                        checkArgument(
                                value > 0, "Invalid statistics: weight is 0 for key %s", key));

        long totalWeight = statistics.values().stream().mapToLong(l -> l).sum();
        long targetWeightPerSubtask =
                (long) Math.ceil(((double) totalWeight) / downstreamParallelism);

        return buildAssignment(
                downstreamParallelism,
                orderedStatistics(statistics),
                targetWeightPerSubtask,
                useBucketAssignment(),
                bucketNum);
    }

    private Map<K, Long> orderedStatistics(Map<K, Long> statistics) {
        if (!keyExtractor.isRange()) {
            return statistics;
        }
        Map<K, Long> ordered = new TreeMap<>(keyExtractor.comparator());
        ordered.putAll(statistics);
        return ordered;
    }

    Map<K, PartitionAssignment> buildAssignment(
            int downstreamParallelism,
            Map<K, Long> dataStatistics,
            long targetWeightPerSubtask,
            boolean useBucketAssignment,
            int bucketNum) {
        Map<K, PartitionAssignment> assignmentMap = new HashMap<>(dataStatistics.size());
        Iterator<K> mapKeyIterator = dataStatistics.keySet().iterator();
        int subtaskId = 0;
        K currentKey = null;
        long keyRemainingWeight = 0L;
        long subtaskRemainingWeight = targetWeightPerSubtask;
        List<Integer> assignedSubtasks = new ArrayList<>();
        List<Long> subtaskWeights = new ArrayList<>();
        while (mapKeyIterator.hasNext() || currentKey != null) {
            // This should never happen because target weight is calculated using ceil function.
            if (subtaskId >= downstreamParallelism) {
                LOG.error(
                        "Internal algorithm error: exhausted subtasks with unassigned keys left. downstream parallelism: {}, "
                                + "target weight per subtask: {}, data statistics: {}",
                        downstreamParallelism,
                        targetWeightPerSubtask,
                        dataStatistics);
                throw new IllegalStateException(
                        "Internal algorithm error: exhausted subtasks with unassigned keys left");
            }

            if (currentKey == null) {
                currentKey = mapKeyIterator.next();
                keyRemainingWeight = dataStatistics.get(currentKey);
            }

            assignedSubtasks.add(subtaskId);
            if (keyRemainingWeight < subtaskRemainingWeight) {
                // assign the remaining weight of the key to the current subtask
                subtaskWeights.add(keyRemainingWeight);
                subtaskRemainingWeight -= keyRemainingWeight;
                keyRemainingWeight = 0L;
            } else {
                // filled up the current subtask
                long assignedWeight = subtaskRemainingWeight;
                keyRemainingWeight -= subtaskRemainingWeight;

                subtaskWeights.add(assignedWeight);
                // move on to the next subtask
                subtaskId += 1;
                subtaskRemainingWeight = targetWeightPerSubtask;
            }

            checkState(
                    assignedSubtasks.size() == subtaskWeights.size(),
                    "List size mismatch: assigned subtasks = %s, subtask weights = %s",
                    assignedSubtasks,
                    subtaskWeights);

            if (keyRemainingWeight == 0) {
                // finishing up the assignment for the current key
                PartitionAssignment keyAssignment =
                        useBucketAssignment
                                ? new WeightedBucketIdAssignment(
                                        assignedSubtasks,
                                        subtaskWeights,
                                        bucketNum,
                                        bucketKeyEncoder,
                                        bucketingFunction,
                                        random)
                                : new WeightedRandomAssignment(
                                        assignedSubtasks, subtaskWeights, random);
                assignmentMap.put(currentKey, keyAssignment);
                assignedSubtasks = new ArrayList<>();
                subtaskWeights = new ArrayList<>();
                currentKey = null;
            }
        }

        LOG.debug("Assignment map: {}", assignmentMap);
        return assignmentMap;
    }

    @Override
    public String toString() {
        return keyExtractor.isRange() ? "RANGE_DYNAMIC" : "PARTITION_DYNAMIC";
    }

    private class MapPartitioner {

        private final Map<K, PartitionAssignment> assignments;
        @Nullable private final RangeRouting rangeRouting;

        public MapPartitioner() {
            this(new HashMap<>());
        }

        public MapPartitioner(Map<K, PartitionAssignment> assignments) {
            this.assignments = assignments;
            this.rangeRouting = keyExtractor.isRange() ? new RangeRouting(assignments) : null;
        }

        int select(K key, RowWithOp rowWithOp, int numChannels) {
            PartitionAssignment keyAssignment = assignments.get(key);
            if (rangeRouting != null) {
                return rangeRouting.select(key, rowWithOp, keyAssignment);
            }
            if (keyAssignment == null) {
                int defaultSubtaskCount = Math.min(bucketNum, numChannels);
                LOG.debug(
                        "Encountered new partition: {}.  choose {} subtasks for it.",
                        key,
                        defaultSubtaskCount);
                int randomStart = Math.abs(key.hashCode()) % numChannels;
                List<Integer> assignedSubtasks = new ArrayList<>(defaultSubtaskCount);
                List<Long> subtaskWeights = new ArrayList<>(defaultSubtaskCount);
                for (int i = 0; i < defaultSubtaskCount; i++) {
                    assignedSubtasks.add((randomStart + i) % numChannels);
                    subtaskWeights.add(1L);
                }
                keyAssignment =
                        useBucketAssignment()
                                ? new WeightedBucketIdAssignment(
                                        assignedSubtasks,
                                        subtaskWeights,
                                        bucketNum,
                                        bucketKeyEncoder,
                                        bucketingFunction,
                                        random)
                                : new WeightedRandomAssignment(
                                        assignedSubtasks, subtaskWeights, random);
                assignments.put(key, keyAssignment);
            }

            return keyAssignment.select(rowWithOp.getRow());
        }
    }

    /** Local traffic protection for unknown range keys, independent of checkpoint statistics. */
    private class RangeRouting {
        private final NavigableMap<K, PartitionAssignment> orderedAssignments;
        private final long[] sentWeights = new long[downstreamNumChannels];
        private long totalSentWeight;
        private long recordsSinceDecay;
        private long neighborCounter;

        RangeRouting(Map<K, PartitionAssignment> assignments) {
            orderedAssignments = new TreeMap<>(keyExtractor.comparator());
            orderedAssignments.putAll(assignments);
            neighborCounter = roundRobinCounter(downstreamNumChannels).get();
        }

        int select(K key, RowWithOp row, @Nullable PartitionAssignment assignment) {
            int channel;
            if (assignment != null) {
                channel = assignment.select(row.getRow());
            } else if (orderedAssignments.isEmpty()) {
                // Keep cold starts strictly round-robin, even for differently sized records.
                channel = nextGlobalChannel();
            } else {
                channel = selectUnknown(key);
            }

            Long estimatedSize = row.getEstimatedSizeInBytes();
            long weight = estimatedSize == null ? 1 : Math.max(1L, estimatedSize);
            sentWeights[channel] += weight;
            totalSentWeight += weight;
            if (++recordsSinceDecay
                    >= (long) RANGE_LOAD_DECAY_RECORDS_PER_CHANNEL * downstreamNumChannels) {
                totalSentWeight = 0;
                for (int i = 0; i < sentWeights.length; i++) {
                    sentWeights[i] /= 2;
                    totalSentWeight += sentWeights[i];
                }
                recordsSinceDecay = 0;
            }
            return channel;
        }

        private int selectUnknown(K key) {
            WeightedRandomAssignment lower = neighbor(key, orderedAssignments.lowerKey(key));
            WeightedRandomAssignment higher = neighbor(key, orderedAssignments.higherKey(key));
            int first = downstreamNumChannels;
            int last = -1;
            if (lower != null) {
                first = lower.assignedSubtasks.get(0);
                last = lower.assignedSubtasks.get(lower.assignedSubtasks.size() - 1);
            }
            if (higher != null) {
                first = Math.min(first, higher.assignedSubtasks.get(0));
                last =
                        Math.max(
                                last,
                                higher.assignedSubtasks.get(higher.assignedSubtasks.size() - 1));
            }
            // Ordered weighted packing assigns contiguous task intervals. Adjacent keys' intervals
            // touch or overlap, so their union needs neither a set nor a per-unknown-key cache.
            double budget = RANGE_LOAD_FACTOR * totalSentWeight / downstreamNumChannels;
            int channel = selectWithinBudget(first, last, budget);
            // Keep global rotation independent of neighbor attempts, otherwise repeatedly trying
            // an overloaded neighbor can skip the same global tasks on every fallback.
            for (int i = 0; channel < 0 && i < downstreamNumChannels; i++) {
                int candidate = nextGlobalChannel();
                if (sentWeights[candidate] <= budget) {
                    channel = candidate;
                }
            }
            // With a budget above the mean, at least one task is eligible globally.
            checkState(channel >= 0, "No range shuffle channel within the load budget.");
            return channel;
        }

        @Nullable
        private WeightedRandomAssignment neighbor(K key, @Nullable K neighborKey) {
            if (neighborKey == null || !keyExtractor.samePartition(key, neighborKey)) {
                return null;
            }
            // RANGE_DYNAMIC always uses weighted random assignment, even with bucket keys.
            return (WeightedRandomAssignment) orderedAssignments.get(neighborKey);
        }

        private int selectWithinBudget(int first, int last, double budget) {
            for (int i = first; i <= last; i++) {
                int channel =
                        first + (int) Math.floorMod(neighborCounter++, (long) last - first + 1);
                if (sentWeights[channel] <= budget) {
                    return channel;
                }
            }
            return -1;
        }

        private int nextGlobalChannel() {
            return (int)
                    Math.floorMod(
                            roundRobinCounter(downstreamNumChannels).getAndIncrement(),
                            (long) downstreamNumChannels);
        }
    }

    @VisibleForTesting
    void setRandom(Random random) {
        this.random = random;
    }
}
