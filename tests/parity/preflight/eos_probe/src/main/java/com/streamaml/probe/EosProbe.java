package com.streamaml.probe;

import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Throwaway preflight (M04 P1(b)): Kafka -> Kafka with no state, to see whether exactly-once
 * survives a TaskManager kill on Redpanda. Arguments: --bootstrap --in --out --mode eos|alo
 * --checkpoint-ms --prefix [--parallelism N].
 */
public final class EosProbe {

    private EosProbe() {}

    public static void main(String[] args) throws Exception {
        Map<String, String> arg = parse(args);
        String bootstrap = require(arg, "bootstrap");
        String in = require(arg, "in");
        String out = require(arg, "out");
        String mode = require(arg, "mode");
        long checkpointMs = Long.parseLong(require(arg, "checkpoint-ms"));
        String prefix = require(arg, "prefix");
        int parallelism = Integer.parseInt(arg.getOrDefault("parallelism", "4"));
        boolean eos = switch (mode) {
            case "eos" -> true;
            case "alo" -> false;
            default -> throw new IllegalArgumentException("--mode must be eos or alo, got " + mode);
        };

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.enableCheckpointing(checkpointMs, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(checkpointMs / 2);
        env.getCheckpointConfig().setCheckpointTimeout(120_000);

        KafkaSource<String> source =
                KafkaSource.<String>builder()
                        .setBootstrapServers(bootstrap)
                        .setTopics(in)
                        .setGroupId(prefix + "-probe")
                        .setStartingOffsets(OffsetsInitializer.earliest())
                        .setValueOnlyDeserializer(new SimpleStringSchema())
                        .setProperty("isolation.level", "read_committed")
                        .build();

        KafkaSink<String> sink =
                KafkaSink.<String>builder()
                        .setBootstrapServers(bootstrap)
                        .setRecordSerializer(
                                KafkaRecordSerializationSchema.builder()
                                        .setTopic(out)
                                        .setValueSerializationSchema(new SimpleStringSchema())
                                        .build())
                        .setDeliveryGuarantee(
                                eos ? DeliveryGuarantee.EXACTLY_ONCE : DeliveryGuarantee.AT_LEAST_ONCE)
                        .setTransactionalIdPrefix(prefix)
                        .setProperty("transaction.timeout.ms", "600000")
                        .build();

        DataStream<String> ids =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "probe-source");
        ids.sinkTo(sink).name("probe-sink-" + mode);
        env.execute("m04-eos-probe-" + mode + "-" + prefix);
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            if (!args[i].startsWith("--")) {
                throw new IllegalArgumentException("expected --name value, got " + args[i]);
            }
            map.put(args[i].substring(2), args[i + 1]);
        }
        return map;
    }

    private static String require(Map<String, String> arg, String name) {
        String value = arg.get(name);
        if (value == null) {
            throw new IllegalArgumentException("missing --" + name);
        }
        return value;
    }
}
