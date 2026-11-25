package com.streamaml.features;

import com.streamaml.avro.CanonicalTx;
import com.streamaml.avro.FeatureVector;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * The M04 feature job: {@code tx.canonical} -> dedupe by tx_id -> OUT/IN legs -> per-account
 * event-time sort and features -> join halves -> {@code tx.features} (the transactions of late legs -> {@code tx.late}).
 *
 * <pre>
 * flink run -d -c com.streamaml.features.FeatureJob flink-features-0.1.0.jar \
 *   --bootstrap redpanda:9092 --registry http://redpanda:8081 --run-id r1 [--bounded true --idleness-ms 0]
 * </pre>
 *
 * Source and operators are wired here; the two blocks marked OWNER: human (checkpoint configuration
 * and the sinks) are written by you (CLAUDE.md rule 4).
 */
public final class FeatureJob {

    /**
     * Registry subjects of the output values. Fixed names, whatever the topic prefix: the schemas are the
     * contracts' (a prefixed scratch topic must not create a subject of its own).
     */
    static final String FEATURES_SUBJECT = "tx.features-value";

    static final String CANONICAL_SUBJECT = "tx.canonical-value";

    /**
     * Kafka transaction timeout of the sinks: below the broker's transaction.max.timeout.ms of 900000
     * (read from Redpanda by results/M04/hi_small/preflight_eos.json) and the value the EOS probe ran with.
     */
    private static final String TRANSACTION_TIMEOUT_MS = "600000";

    private FeatureJob() {}

    public static void main(String[] args) throws Exception {
        JobConfig cfg = JobConfig.parse(args);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(cfg.parallelism);

        // ===== OWNER: human BEGIN (checkpoint configuration) ================================
        configureCheckpointing(env, cfg);
        // ===== OWNER: human END =============================================================

        DataStream<CanonicalTx> transactions =
                env.fromSource(buildSource(cfg), watermarkStrategy(cfg), "tx.canonical");

        SingleOutputStreamOperator<CanonicalTx> unique = transactions
                .keyBy(CanonicalTx::getTxId)
                .process(new DedupeFunction())
                .name("dedupe-by-tx-id");

        SingleOutputStreamOperator<Partial> partials = unique.flatMap(new LegSplitter())
                .name("legs")
                .keyBy(leg -> leg.accountKey)
                .process(new AccountFeatureFunction())
                .name("account-features");

        DataStream<CanonicalTx> lateTransactions = partials.getSideOutput(AccountFeatureFunction.LATE);

        DataStream<FeatureVector> vectors = partials
                .keyBy(p -> p.txId)
                .process(new JoinHalvesFunction())
                .name("join-halves");

        // ===== OWNER: human BEGIN (sinks: delivery guarantee, transactions) =================
        attachSinks(cfg, vectors, lateTransactions);
        // ===== OWNER: human END =============================================================

        env.execute("aml-features-" + cfg.runId);
    }

    /**
     * Event time = the transaction's event_ts_ms. The bound is in EVENT time. Idleness (wall clock) is a
     * parameter: 0 = off, which parity and restart runs require (an idle partition would let the watermark
     * run past legs that have not arrived).
     */
    static WatermarkStrategy<CanonicalTx> watermarkStrategy(JobConfig cfg) {
        WatermarkStrategy<CanonicalTx> strategy = WatermarkStrategy
                .<CanonicalTx>forBoundedOutOfOrderness(cfg.ooo())
                .withTimestampAssigner((tx, recordTs) -> tx.getEventTsMs());
        return cfg.idlenessMs > 0 ? strategy.withIdleness(Duration.ofMillis(cfg.idlenessMs)) : strategy;
    }

    /**
     * Reads {@code tx.canonical} from the earliest offset. The Kafka source builds one watermark per
     * split (partition) and its operator emits the minimum over its splits; a finished split of a
     * bounded source is dropped from that minimum and the source ends with MAX_WATERMARK (checked in the
     * Flink 1.20.5 sources, see D18).
     */
    static KafkaSource<CanonicalTx> buildSource(JobConfig cfg) {
        KafkaSourceBuilder<CanonicalTx> builder = KafkaSource.<CanonicalTx>builder()
                .setBootstrapServers(cfg.bootstrap)
                .setTopics(cfg.canonicalTopic())
                .setGroupId(cfg.topicPrefix + "aml-features-" + cfg.runId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(
                        ConfluentRegistryAvroDeserializationSchema.forSpecific(CanonicalTx.class, cfg.registryUrl))
                .setProperty("isolation.level", "read_committed");
        if (cfg.bounded) {
            builder.setBounded(OffsetsInitializer.latest());
        }
        return builder.build();
    }

    /**
     * OWNER: human. The checkpoint block of manual section 5: interval and mode, minimum pause,
     * timeout, externalized checkpoints retained on cancellation, state backend, checkpoint storage.
     * Names verified against Flink 1.20.5: {@code CheckpointConfig#setExternalizedCheckpointRetention(
     * ExternalizedCheckpointRetention)} (the older setExternalizedCheckpointCleanup is deprecated).
     */
    static void configureCheckpointing(StreamExecutionEnvironment env, JobConfig cfg) {
        env.enableCheckpointing(cfg.checkpointMs, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpoints = env.getCheckpointConfig();
        checkpoints.setMinPauseBetweenCheckpoints(cfg.checkpointMs / 2);
        // 300 s, not 120 s: RocksDB checkpoints of the parity run took up to 118,950 ms (parity.json run, D55), and a
        // checkpoint that times out is a failure that sends the job back to the last good one.
        checkpoints.setCheckpointTimeout(300_000);
        checkpoints.setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        // D55 (updated): RocksDB with incremental checkpoints. The heap backend ran the TaskManager out of memory
        // within 11 s of a bounded parity run. Needs managed memory on the TaskManager (FLINK_TM_MANAGED_SIZE).
        env.setStateBackend(new EmbeddedRocksDBStateBackend(true));
        checkpoints.setCheckpointStorage(cfg.checkpointDir);
    }

    /**
     * OWNER: human. KafkaSink for {@code tx.features} (key = tx_id, value = Confluent Avro
     * FeatureVector) with {@code cfg.exactlyOnce()} choosing EXACTLY_ONCE or AT_LEAST_ONCE, a
     * transactional-id prefix unique per deployment ({@code cfg.runId}), {@code transaction.timeout.ms}
     * at or below the broker's 900000 ms cap (measured: preflight_eos.json), and a sink for the late
     * transactions ({@code cfg.lateTopic()}, Confluent Avro {@code CanonicalTx} under the subject
     * {@code tx.canonical-value}'s schema: no contract change, D18; one record per late leg).
     */
    static void attachSinks(
            JobConfig cfg, DataStream<FeatureVector> vectors, DataStream<CanonicalTx> lateTransactions) {
        DeliveryGuarantee guarantee =
                cfg.exactlyOnce() ? DeliveryGuarantee.EXACTLY_ONCE : DeliveryGuarantee.AT_LEAST_ONCE;

        SerializationSchema<FeatureVector> featureKey = v -> txIdKey(v.getTxId());
        KafkaSink<FeatureVector> featuresSink = KafkaSink.<FeatureVector>builder()
                .setBootstrapServers(cfg.bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.<FeatureVector>builder()
                        .setTopic(cfg.featuresTopic())
                        .setKeySerializationSchema(featureKey)
                        .setValueSerializationSchema(ConfluentRegistryAvroSerializationSchema.forSpecific(
                                FeatureVector.class, FEATURES_SUBJECT, cfg.registryUrl))
                        .build())
                .setDeliveryGuarantee(guarantee)
                .setTransactionalIdPrefix(cfg.runId + "-features")
                .setProperty("transaction.timeout.ms", TRANSACTION_TIMEOUT_MS)
                .build();
        vectors.sinkTo(featuresSink).name("tx.features");

        // A second sink in the same job needs its own transactional-id prefix: ids are
        // prefix-subtaskId-checkpointId (TransactionalIdFactory), so equal prefixes would fence each other.
        SerializationSchema<CanonicalTx> lateKey = tx -> txIdKey(tx.getTxId());
        KafkaSink<CanonicalTx> lateSink = KafkaSink.<CanonicalTx>builder()
                .setBootstrapServers(cfg.bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.<CanonicalTx>builder()
                        .setTopic(cfg.lateTopic())
                        .setKeySerializationSchema(lateKey)
                        .setValueSerializationSchema(ConfluentRegistryAvroSerializationSchema.forSpecific(
                                CanonicalTx.class, CANONICAL_SUBJECT, cfg.registryUrl))
                        .build())
                .setDeliveryGuarantee(guarantee)
                .setTransactionalIdPrefix(cfg.runId + "-late")
                .setProperty("transaction.timeout.ms", TRANSACTION_TIMEOUT_MS)
                .build();
        lateTransactions.sinkTo(lateSink).name("tx.late");
    }

    /** The record key of both output topics: the tx_id as decimal text (UTF-8). */
    private static byte[] txIdKey(long txId) {
        return Long.toString(txId).getBytes(StandardCharsets.UTF_8);
    }
}
