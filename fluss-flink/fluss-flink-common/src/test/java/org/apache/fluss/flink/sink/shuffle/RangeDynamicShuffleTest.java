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

import org.apache.fluss.config.StatisticsColumnsConfig;
import org.apache.fluss.flink.row.RowWithOp;
import org.apache.fluss.flink.sink.serializer.RowDataSerializationSchema;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordBatchStatistics;
import org.apache.fluss.record.LogRecordBatchStatisticsTestUtils;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.types.Row;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.apache.fluss.flink.sink.shuffle.StatisticsOrRecord.fromRecord;
import static org.apache.fluss.flink.sink.shuffle.StatisticsOrRecord.fromStatistics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests typed range keys, statistics exchange and weighted routing. */
class RangeDynamicShuffleTest {
    private static final RowType ROW_TYPE =
            RowType.builder()
                    .field("dt", DataTypes.STRING())
                    .field("region", DataTypes.STRING())
                    .field("device_id", DataTypes.INT())
                    .field("payload", DataTypes.BYTES())
                    .build();

    @Test
    void testDefaultAndExplicitColumns() {
        StatisticsColumnsConfig statistics =
                StatisticsColumnsConfig.of(Arrays.asList("region", "device_id", "dt"));
        assertThat(extractor(Collections.singletonList("dt"), statistics, null).getColumns())
                .containsExactly("dt", "region", "device_id");
        assertThat(extractor(Collections.emptyList(), statistics, null).getColumns())
                .containsExactly("region", "device_id", "dt");
        assertThat(
                        extractor(
                                        Collections.singletonList("dt"),
                                        StatisticsColumnsConfig.disabled(),
                                        null)
                                .getColumns())
                .containsExactly("dt");
        assertThat(
                        extractor(
                                        Collections.singletonList("dt"),
                                        statistics,
                                        "device_id, dt, payload")
                                .getColumns())
                .containsExactly("dt", "device_id", "payload");
        assertThat(
                        extractor(
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.disabled(),
                                        "device_id")
                                .getColumns())
                .containsExactly("device_id");
        assertThat(
                        extractor(
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.all(),
                                        "device_id")
                                .getColumns())
                .containsExactly("device_id");
    }

    @Test
    void testInvalidConfigurations() {
        assertThatThrownBy(
                        () ->
                                extractor(
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.disabled(),
                                        null))
                .hasMessageContaining("RANGE_DYNAMIC requires");
        assertThatThrownBy(
                        () ->
                                extractor(
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.all(),
                                        null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sink.range-distribution.columns")
                .hasMessageContaining("table.statistics.columns");
        for (String columns : Arrays.asList("", "device_id,", "device_id,device_id", "missing")) {
            assertThatThrownBy(
                            () ->
                                    extractor(
                                            Collections.emptyList(),
                                            StatisticsColumnsConfig.disabled(),
                                            columns))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(
                        () ->
                                RangeShuffleKeyExtractor.create(
                                        RowType.builder()
                                                .field("items", DataTypes.ARRAY(DataTypes.INT()))
                                                .build(),
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.disabled(),
                                        "items"))
                .hasMessageContaining("Unsupported RANGE_DYNAMIC column type");
    }

    @Test
    void testTypedOrderingAndOwnedKeys() {
        RangeShuffleKeyExtractor extractor =
                extractor(
                        Collections.singletonList("dt"),
                        StatisticsColumnsConfig.disabled(),
                        "region,device_id,payload");
        byte[] region = new byte[] {'a'};
        byte[] payload = new byte[] {1};
        GenericRow input =
                GenericRow.of(
                        BinaryString.fromString("2026-11-16"),
                        BinaryString.fromBytes(region),
                        2,
                        payload);
        Row key = extractor.getKey(input);
        Row equal = extractor.getKey(input);
        region[0] = 'z';
        payload[0] = 2;
        input.setField(2, 10);
        assertThat(key).isEqualTo(equal);
        assertThat((byte[]) key.getField(1)).containsExactly((byte) 'a');
        assertThat((byte[]) key.getField(3)).containsExactly((byte) 1);
        assertThat(key.hashCode()).isEqualTo(equal.hashCode());
        assertThat(extractor.compare(key, extractor.getKey(input))).isNegative();
        RangeShuffleKeyExtractor numbers =
                extractor(Collections.emptyList(), StatisticsColumnsConfig.disabled(), "device_id");
        assertThat(numbers.compare(Row.of(2), Row.of(10))).isNegative();
        assertThat(numbers.compare(Row.of(-10), Row.of(2))).isNegative();
        assertThat(numbers.compare(Row.of((Object) null), Row.of(-10))).isNegative();
        RangeShuffleKeyExtractor bytes =
                extractor(Collections.emptyList(), StatisticsColumnsConfig.disabled(), "payload");
        assertThat(bytes.compare(Row.of(new byte[] {127}), Row.of(new byte[] {(byte) 128})))
                .isNegative();
    }

    @Test
    void testStatisticsSerializationAndCopy() throws Exception {
        RowType type =
                RowType.builder()
                        .field("amount", DataTypes.DECIMAL(20, 3))
                        .field("time", DataTypes.TIMESTAMP(9))
                        .field("instant", DataTypes.TIMESTAMP_LTZ(9))
                        .field("name", DataTypes.STRING())
                        .build();
        RangeShuffleKeyExtractor extractor =
                RangeShuffleKeyExtractor.create(
                        type,
                        Collections.emptyList(),
                        StatisticsColumnsConfig.of(type.getFieldNames()),
                        null);
        Row key =
                extractor.getKey(
                        GenericRow.of(
                                Decimal.fromBigDecimal(new BigDecimal("123.456"), 20, 3),
                                TimestampNtz.fromLocalDateTime(
                                        LocalDateTime.of(2026, 11, 16, 1, 2, 3, 123456789)),
                                TimestampLtz.fromInstant(
                                        Instant.parse("2026-11-16T01:02:03.123456789Z")),
                                BinaryString.fromString("hello")));
        DataStatistics<Row> statistics = new DataStatistics<>();
        statistics.add(key, 17);
        statistics.add(new Row(4), 3);
        DataStatisticsSerializer<Row> serializer =
                new DataStatisticsSerializer<>(extractor.createSerializer());
        byte[] bytes = StatisticsUtil.serializeDataStatistics(statistics, serializer);
        assertThat(StatisticsUtil.deserializeDataStatistics(bytes, serializer))
                .isEqualTo(statistics);
        DataStatistics<Row> copy = serializer.copy(statistics);
        ((byte[]) key.getField(3))[0] = 'x';
        assertThat(copy).isEqualTo(StatisticsUtil.deserializeDataStatistics(bytes, serializer));

        DataOutputSerializer out = new DataOutputSerializer(128);
        TypeSerializerSnapshot.writeVersionedSnapshot(out, serializer.snapshotConfiguration());
        TypeSerializerSnapshot<DataStatistics<Row>> snapshot =
                TypeSerializerSnapshot.readVersionedSnapshot(
                        new DataInputDeserializer(out.getCopyOfBuffer()),
                        getClass().getClassLoader());
        TypeSerializer<DataStatistics<Row>> restored = snapshot.restoreSerializer();
        assertThat(restored).isEqualTo(serializer);
        assertThat(StatisticsUtil.deserializeDataStatistics(bytes, restored)).isEqualTo(copy);
    }

    @Test
    void testOrderedWeightedAssignment() {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        Map<Row, Long> weights = new HashMap<>();
        weights.put(Row.of(40), 10L);
        weights.put(Row.of(20), 60L);
        weights.put(Row.of(10), 10L);
        weights.put(Row.of(30), 20L);
        Map<Row, PartitionAssignment> assignments = computer.assignment(4, weights);
        assertAssignment(assignments.get(Row.of(10)), new Integer[] {0}, new Long[] {10L});
        assertAssignment(
                assignments.get(Row.of(20)), new Integer[] {0, 1, 2}, new Long[] {15L, 25L, 20L});
        assertAssignment(assignments.get(Row.of(30)), new Integer[] {2, 3}, new Long[] {5L, 15L});
        assertAssignment(assignments.get(Row.of(40)), new Integer[] {3}, new Long[] {10L});
        computer.channel(fromStatistics(new DataStatistics<>(weights)));
        assertThat(computer.channel(fromRecord(record(10)))).isZero();
        assertThat(computer.channel(fromRecord(record(40)))).isEqualTo(3);
    }

    @Test
    void testUnseenKeysStayWithinLoadBudgetAfterStatistics() {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        Map<Row, Long> weights = new HashMap<>();
        weights.put(Row.of(10), 25L);
        weights.put(Row.of(20), 75L);
        computer.channel(fromStatistics(new DataStatistics<>(weights)));
        for (int key : new int[] {5, 15, 30}) {
            int[] counts = new int[4];
            for (int i = 0; i < 1000; i++) {
                counts[computer.channel(fromRecord(record(key)))]++;
            }
            for (int count : counts) {
                // Three neighboring tasks may each approach the budget, leaving less traffic
                // for the fourth task. Protection bounds skew rather than forcing equal shares.
                assertThat(count).as("unknown key %s", key).isBetween(1, 340);
            }
            assertThat(computer.channel(fromRecord(record(10)))).isZero();
        }

        weights.put(Row.of(20), 50L);
        weights.put(Row.of(30), 25L);
        computer.channel(fromStatistics(new DataStatistics<>(weights)));
        assertThat(computer.channel(fromRecord(record(30)))).isEqualTo(3);
    }

    @Test
    void testMonotonicUnseenKeysStayBalancedAcrossStatisticsUpdates() {
        for (int direction : new int[] {-1, 1}) {
            StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
            for (int window = 0; window < 3; window++) {
                Map<Row, Long> weights = new HashMap<>();
                for (int key = window * 100; key < (window + 1) * 100; key++) {
                    weights.put(Row.of(direction * key), 1L);
                }
                computer.channel(fromStatistics(new DataStatistics<>(weights)));
                int[] counts = new int[4];
                for (int key = (window + 1) * 100; key < (window + 2) * 100; key++) {
                    counts[computer.channel(fromRecord(record(direction * key)))]++;
                }
                for (int count : counts) {
                    assertThat(count)
                            .as("direction %s, window %s", direction, window)
                            .isBetween(18, 34);
                }
            }
        }
    }

    @Test
    void testRestartUsesRoundRobinUntilStatisticsArrive() throws Exception {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        Map<Row, Long> weights = new HashMap<>();
        weights.put(Row.of(10), 25L);
        weights.put(Row.of(20), 75L);
        computer.channel(fromStatistics(new DataStatistics<>(weights)));
        assertThat(computer.channel(fromRecord(record(10)))).isZero();

        StatisticsOrRecordChannelComputer<RowData, Row> restarted =
                InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(computer), getClass().getClassLoader());
        restarted.setup(4);
        assertEvenDistribution(restarted, 10);
        restarted.channel(fromStatistics(new DataStatistics<>(weights)));
        assertThat(restarted.channel(fromRecord(record(10)))).isZero();
        for (int i = 0; i < 3; i++) {
            assertThat(restarted.channel(fromRecord(record(30)))).isBetween(1, 3);
        }
    }

    @Test
    void testUnknownKeysPreferAdjacentTasks() {
        for (int key : new int[] {5, 15, 25, 35, 45}) {
            StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
            applyBalancedStatistics(computer);
            warmUp(computer);
            int[] counts = new int[4];
            for (int i = 0; i < 4; i++) {
                counts[computer.channel(fromRecord(record(key)))]++;
            }
            int first = Math.max(0, (key - 10) / 10);
            int last = Math.min(3, key / 10);
            for (int task = 0; task < 4; task++) {
                assertThat(counts[task])
                        .isEqualTo(task >= first && task <= last ? 4 / (last - first + 1) : 0);
            }
        }
    }

    @Test
    void testAdjacentHotKeysShareCandidateTasksWithoutDuplicates() {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        Map<Row, Long> weights = new HashMap<>();
        weights.put(Row.of(10), 10L);
        weights.put(Row.of(20), 35L);
        weights.put(Row.of(30), 35L);
        weights.put(Row.of(40), 20L);
        computer.channel(fromStatistics(new DataStatistics<>(weights)));
        // The neighboring assignments are {0, 1} and {1, 2, 3}.
        int[] counts = new int[4];
        for (int i = 0; i < 40; i++) {
            counts[computer.channel(fromRecord(record(25)))]++;
        }
        assertThat(counts).containsOnly(10);
    }

    @Test
    void testColdStartAndEmptyStatisticsKeepRoundRobinForVariableSizes() {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        for (int round = 0; round < 2; round++) {
            int[] counts = new int[4];
            for (int i = 0; i < 40; i++) {
                GenericRowData row = record(i);
                row.setField(3, new byte[i % 4 == 0 ? 10000 : 1]);
                counts[computer.channel(fromRecord(row))]++;
            }
            assertThat(counts).containsOnly(10);
            applyBalancedStatistics(computer);
            computer.channel(fromRecord(record(10)));
            computer.channel(fromStatistics(new DataStatistics<>()));
        }
    }

    @Test
    void testUnknownKeysWithMissingOrZeroEstimatedSizeStillConsumeBudget() {
        RowType rowType = RowType.builder().field("key", DataTypes.STRING()).build();
        RangeShuffleKeyExtractor extractor =
                RangeShuffleKeyExtractor.create(
                        rowType,
                        Collections.emptyList(),
                        StatisticsColumnsConfig.disabled(),
                        "key");
        for (boolean estimateSize : new boolean[] {true, false}) {
            RowDataSerializationSchema serializer =
                    new RowDataSerializationSchema(true, false) {
                        @Override
                        public RowWithOp serialize(RowData value) throws Exception {
                            RowWithOp row = super.serialize(value);
                            return estimateSize
                                    ? row
                                    : new RowWithOp(row.getRow(), row.getOperationType());
                        }
                    };
            StatisticsOrRecordChannelComputer<RowData, Row> computer =
                    new StatisticsOrRecordChannelComputer<>(
                            rowType, Collections.emptyList(), extractor, 4, null, serializer);
            computer.setup(4);
            Map<Row, Long> weights = new HashMap<>();
            weights.put(Row.of(new byte[] {'b'}), 50L);
            weights.put(Row.of(new byte[] {'c'}), 50L);
            computer.channel(fromStatistics(new DataStatistics<>(weights)));
            int[] counts = new int[4];
            for (int i = 0; i < 1000; i++) {
                counts[computer.channel(fromRecord(GenericRowData.of((Object) null)))]++;
            }
            for (int count : counts) {
                assertThat(count).isBetween(180, 340);
            }
        }
    }

    @Test
    void testPartitionPrefixUsesTypedNullSafeComparison() {
        RangeShuffleKeyExtractor extractor =
                extractor(
                        Arrays.asList("dt", "region"),
                        StatisticsColumnsConfig.disabled(),
                        "device_id");
        Row key = Row.of(null, new byte[] {'a'}, 10);
        assertThat(extractor.samePartition(key, Row.of(null, new byte[] {'a'}, 20))).isTrue();
        assertThat(extractor.samePartition(key, Row.of(null, new byte[] {'b'}, 10))).isFalse();
        assertThat(extractor.samePartition(key, Row.of(new byte[] {'p'}, new byte[] {'a'}, 10)))
                .isFalse();
        assertThat(
                        extractor(
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.disabled(),
                                        "device_id")
                                .samePartition(Row.of(1), Row.of(2)))
                .isTrue();
    }

    @Test
    void testNeighborRoutingPreservesBatchStatisticsAndPruning() throws Exception {
        StatisticsOrRecordChannelComputer<RowData, Row> computer =
                new StatisticsOrRecordChannelComputer<>(
                        ROW_TYPE,
                        Collections.emptyList(),
                        extractor(
                                Collections.emptyList(),
                                StatisticsColumnsConfig.disabled(),
                                "device_id"),
                        1,
                        null,
                        new RowDataSerializationSchema(true, false));
        computer.setup(4);
        applyBalancedStatistics(computer);
        List<List<Object[]>> batches = new ArrayList<>();
        for (int task = 0; task < 4; task++) {
            batches.add(new ArrayList<>());
        }
        // A single physical partition and bucket: each writer builds its own batch.
        for (int i = 0; i < 20; i++) {
            for (int key = 10; key <= 40; key += 10) {
                batches.get(computer.channel(fromRecord(record(key)))).add(new Object[] {key});
            }
        }
        for (int key = 41; key <= 44; key++) {
            batches.get(computer.channel(fromRecord(record(key)))).add(new Object[] {key});
        }
        RowType type = RowType.builder().field("device_id", DataTypes.INT()).build();
        Predicate predicate = new PredicateBuilder(type).greaterOrEqual(0, 41);
        int skipped = 0;
        try (LogRecordReadContext context =
                LogRecordReadContext.createArrowReadContext(
                        type, 1, new TestingSchemaGetter(1, type))) {
            for (int task = 0; task < 4; task++) {
                LogRecordBatch batch =
                        LogRecordBatchStatisticsTestUtils.createLogRecordsWithStatistics(
                                        batches.get(task), type)
                                .batches()
                                .iterator()
                                .next();
                LogRecordBatchStatistics statistics = batch.getStatistics(context).get();
                assertThat(statistics.getMinValues().getInt(0)).isEqualTo((task + 1) * 10);
                assertThat(statistics.getMaxValues().getInt(0))
                        .isEqualTo(task == 3 ? 44 : (task + 1) * 10);
                if (!predicate.test(
                        batches.get(task).size(),
                        statistics.getMinValues(),
                        statistics.getMaxValues(),
                        statistics.getNullCounts())) {
                    skipped++;
                }
            }
        }
        assertThat(skipped).isEqualTo(3);
    }

    @Test
    void testKnownTrafficAndRecordBytesProtectUnknownRouting() {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        applyBalancedStatistics(computer);
        warmUp(computer);
        GenericRowData large = record(10);
        large.setField(3, new byte[10000]);
        assertThat(computer.channel(fromRecord(large))).isZero();
        int[] counts = new int[4];
        for (int i = 0; i < 30; i++) {
            counts[computer.channel(fromRecord(record(5)))]++;
        }
        assertThat(counts).containsExactly(0, 10, 10, 10);
        // Load protection must not override a known key's exact assignment.
        assertThat(computer.channel(fromRecord(record(10)))).isZero();
    }

    @Test
    void testLoadHistoryDecaysAndResetsWithStatistics() {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        applyBalancedStatistics(computer);
        GenericRowData large = record(10);
        large.setField(3, new byte[1000000]);
        assertThat(computer.channel(fromRecord(large))).isZero();
        for (int i = 0; i < 3000; i++) {
            computer.channel(fromRecord(record(5)));
        }
        int[] recent = new int[4];
        for (int i = 0; i < 1000; i++) {
            recent[computer.channel(fromRecord(record(5)))]++;
        }
        for (int count : recent) {
            assertThat(count).isBetween(180, 340);
        }
        computer.channel(fromRecord(large));
        applyBalancedStatistics(computer);
        assertThat(computer.channel(fromRecord(record(5)))).isZero();
    }

    @Test
    void testReappearingKeyAndNewHotKeyUseUpdatedAssignments() {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        applyBalancedStatistics(computer);
        Map<Row, Long> weights = new HashMap<>();
        weights.put(Row.of(10), 25L);
        weights.put(Row.of(30), 25L);
        weights.put(Row.of(40), 50L);
        computer.channel(fromStatistics(new DataStatistics<>(weights)));
        assertThat(computer.channel(fromRecord(record(20)))).isBetween(0, 1);
        // A formerly unknown key becomes hot and is split by the next weighted assignment.
        computer.channel(
                fromStatistics(new DataStatistics<>(Collections.singletonMap(Row.of(20), 100L))));
        int[] counts = new int[4];
        for (int i = 0; i < 10000; i++) {
            counts[computer.channel(fromRecord(record(20)))]++;
        }
        for (int count : counts) {
            assertThat(count).isBetween(2300, 2700);
        }
    }

    @Test
    void testNeighborsStayWithinPhysicalPartition() {
        RangeShuffleKeyExtractor extractor =
                extractor(
                        Arrays.asList("dt", "region"),
                        StatisticsColumnsConfig.disabled(),
                        "device_id");
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer(extractor);
        Map<Row, Long> weights = new HashMap<>();
        for (int i = 0; i < 4; i++) {
            weights.put(Row.of(new byte[] {'p'}, new byte[] {(byte) ('a' + i)}, 20), 25L);
        }
        for (int key : new int[] {5, 30}) {
            computer.channel(fromStatistics(new DataStatistics<>(weights)));
            for (int i = 0; i < 20; i++) {
                for (int partition = 0; partition < 4; partition++) {
                    computer.channel(
                            fromRecord(
                                    partitionRecord(
                                            "p", String.valueOf((char) ('a' + partition)), 20)));
                }
            }
            for (int i = 0; i < 4; i++) {
                assertThat(computer.channel(fromRecord(partitionRecord("p", "b", key))))
                        .isEqualTo(1);
            }
        }
        // A new physical partition has no neighbors, even between two existing partitions.
        computer.channel(fromStatistics(new DataStatistics<>(weights)));
        int[] counts = new int[4];
        for (int i = 0; i < 40; i++) {
            counts[computer.channel(fromRecord(partitionRecord("p", "bb", 20)))]++;
        }
        assertThat(counts).containsOnly(10);
    }

    @Test
    void testCompositeStatisticsAggregation() {
        RangeShuffleKeyExtractor extractor =
                extractor(
                        Collections.singletonList("dt"),
                        StatisticsColumnsConfig.of(Arrays.asList("region", "device_id")),
                        null);
        DataStatisticsSerializer<Row> serializer =
                new DataStatisticsSerializer<>(extractor.createSerializer());
        AggregatedStatisticsTracker<Row> tracker =
                new AggregatedStatisticsTracker<>("range", 2, extractor.createSerializer());
        Row key =
                extractor.getKey(
                        GenericRow.of(
                                BinaryString.fromString("p1"),
                                BinaryString.fromString("us"),
                                2,
                                null));
        DataStatistics<Row> first = new DataStatistics<>(Collections.singletonMap(key, 5L));
        DataStatistics<Row> second = new DataStatistics<>(Collections.singletonMap(key, 7L));
        assertThat(
                        tracker.updateAndCheckCompletion(
                                0, StatisticsEvent.createStatisticsEvent(1, first, serializer)))
                .isNull();
        assertThat(
                        tracker.updateAndCheckCompletion(
                                        1,
                                        StatisticsEvent.createStatisticsEvent(
                                                1, second, serializer))
                                .result())
                .containsOnlyKeys(key)
                .containsEntry(key, 12L);
    }

    @Test
    void testColdStartHotBucketKeyAndStatisticsReplacement() {
        StatisticsOrRecordChannelComputer<RowData, Row> computer = computer();
        int[] counts = new int[4];
        for (int i = 0; i < 40; i++) {
            counts[computer.channel(fromRecord(record(10)))]++;
        }
        assertThat(counts).containsOnly(10);
        computer.channel(
                fromStatistics(new DataStatistics<>(Collections.singletonMap(Row.of(10), 100L))));
        counts = new int[4];
        for (int i = 0; i < 10000; i++) {
            counts[computer.channel(fromRecord(record(10)))]++;
        }
        // All rows have the same bucket key. They must still use all four writer subtasks.
        for (int count : counts) {
            assertThat(count).isBetween(2300, 2700);
        }
        Map<Row, Long> changed = new HashMap<>();
        changed.put(Row.of(10), 25L);
        changed.put(Row.of(20), 75L);
        computer.channel(fromStatistics(new DataStatistics<>(changed)));
        assertThat(computer.channel(fromRecord(record(10)))).isZero();
    }

    @Test
    void testOperatorCollectsCompositeKeysAndResetsEachCheckpoint() throws Exception {
        RangeShuffleKeyExtractor extractor =
                extractor(
                        Collections.singletonList("dt"),
                        StatisticsColumnsConfig.of(Arrays.asList("region", "device_id")),
                        null);
        DataStatisticsOperatorFactory<RowData, Row> factory =
                new DataStatisticsOperatorFactory<>(
                        ROW_TYPE, extractor, new RowDataSerializationSchema(true, false));
        try (OneInputStreamOperatorTestHarness<RowData, StatisticsOrRecord<RowData, Row>> harness =
                new OneInputStreamOperatorTestHarness<>(factory, 1, 1, 0)) {
            harness.open();
            GenericRowData reused = record(2);
            harness.processElement(new StreamRecord<>(reused));
            reused.setField(2, 10);
            harness.processElement(new StreamRecord<>(reused));
            DataStatisticsOperator<RowData, Row> operator =
                    (DataStatisticsOperator<RowData, Row>) harness.getOperator();
            assertThat(operator.getLocalStatistics().result()).hasSize(2);
            assertThat(operator.getLocalStatistics().result().keySet())
                    .extracting(key -> key.getField(2))
                    .containsExactlyInAnyOrder(2, 10);
            harness.snapshot(1, 0);
            assertThat(operator.getLocalStatistics().isEmpty()).isTrue();
            assertThat(harness.getRecordOutput()).hasSize(2);
            DataStatistics<Row> global =
                    new DataStatistics<>(
                            Collections.singletonMap(
                                    extractor.getKey(
                                            GenericRow.of(
                                                    BinaryString.fromString("2026-11-16"),
                                                    BinaryString.fromString("region"),
                                                    10,
                                                    null)),
                                    20L));
            operator.handleOperatorEvent(
                    StatisticsEvent.createStatisticsEvent(
                            1,
                            global,
                            new DataStatisticsSerializer<>(extractor.createSerializer())));
            assertThat(harness.getRecordOutput())
                    .last()
                    .satisfies(
                            record -> assertThat(record.getValue().statistics()).isEqualTo(global));
        }
    }

    @Test
    void testEmptyAndNullRowsHavePositiveWeights() throws Exception {
        RowType type = RowType.builder().field("key", DataTypes.STRING()).build();
        RangeShuffleKeyExtractor extractor =
                RangeShuffleKeyExtractor.create(
                        type,
                        Collections.emptyList(),
                        StatisticsColumnsConfig.of(type.getFieldNames()),
                        null);
        DataStatisticsOperatorFactory<RowData, Row> factory =
                new DataStatisticsOperatorFactory<>(
                        type, extractor, new RowDataSerializationSchema(true, false));
        try (OneInputStreamOperatorTestHarness<RowData, StatisticsOrRecord<RowData, Row>> harness =
                new OneInputStreamOperatorTestHarness<>(factory, 1, 1, 0)) {
            harness.open();
            harness.processElement(new StreamRecord<>(GenericRowData.of((Object) null)));
            harness.processElement(
                    new StreamRecord<>(GenericRowData.of(StringData.fromString(""))));
            DataStatisticsOperator<RowData, Row> operator =
                    (DataStatisticsOperator<RowData, Row>) harness.getOperator();
            assertThat(operator.getLocalStatistics().result().values())
                    .containsExactlyInAnyOrder(1L, 1L);
        }
    }

    private static RangeShuffleKeyExtractor extractor(
            java.util.List<String> partitions,
            StatisticsColumnsConfig statistics,
            String explicit) {
        return RangeShuffleKeyExtractor.create(ROW_TYPE, partitions, statistics, explicit);
    }

    private static StatisticsOrRecordChannelComputer<RowData, Row> computer() {
        return computer(
                extractor(
                        Collections.emptyList(), StatisticsColumnsConfig.disabled(), "device_id"));
    }

    private static StatisticsOrRecordChannelComputer<RowData, Row> computer(
            RangeShuffleKeyExtractor extractor) {
        StatisticsOrRecordChannelComputer<RowData, Row> computer =
                new StatisticsOrRecordChannelComputer<>(
                        ROW_TYPE,
                        Collections.singletonList("device_id"),
                        extractor,
                        4,
                        null,
                        new RowDataSerializationSchema(true, false));
        computer.setup(4);
        computer.setRandom(new Random(37));
        return computer;
    }

    private static void applyBalancedStatistics(
            StatisticsOrRecordChannelComputer<RowData, Row> computer) {
        Map<Row, Long> weights = new HashMap<>();
        for (int key = 10; key <= 40; key += 10) {
            weights.put(Row.of(key), 25L);
        }
        computer.channel(fromStatistics(new DataStatistics<>(weights)));
    }

    private static void warmUp(StatisticsOrRecordChannelComputer<RowData, Row> computer) {
        for (int i = 0; i < 20; i++) {
            for (int key = 10; key <= 40; key += 10) {
                computer.channel(fromRecord(record(key)));
            }
        }
    }

    private static GenericRowData partitionRecord(String dt, String region, int deviceId) {
        GenericRowData row = record(deviceId);
        row.setField(0, StringData.fromString(dt));
        row.setField(1, StringData.fromString(region));
        return row;
    }

    private static GenericRowData record(int deviceId) {
        return GenericRowData.of(
                StringData.fromString("2026-11-16"),
                StringData.fromString("region"),
                deviceId,
                new byte[] {1});
    }

    private static void assertEvenDistribution(
            StatisticsOrRecordChannelComputer<RowData, Row> computer, int deviceId) {
        int[] counts = new int[4];
        for (int i = 0; i < 40; i++) {
            counts[computer.channel(fromRecord(record(deviceId)))]++;
        }
        assertThat(counts).containsOnly(10);
    }

    private static void assertAssignment(
            PartitionAssignment assignment, Integer[] subtasks, Long[] weights) {
        WeightedRandomAssignment weighted = (WeightedRandomAssignment) assignment;
        assertThat(weighted.assignedSubtasks).containsExactly(subtasks);
        assertThat(weighted.subtaskWeights).containsExactly(weights);
    }
}
