package com.streamaml.features;

import java.io.Serializable;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * The job's settings, parsed from {@code --name value} arguments. Pure (no Flink types) so it is unit
 * tested. Every setting that a run records in its results file is here: nothing is read from the
 * environment.
 *
 * <p>{@code --topic-prefix} names the input topic's prefix; {@code --output-prefix} (default: the same)
 * the output topics, so several runs can read one filled input and each write to its own outputs.
 *
 * <p>Correctness runs (parity, restart) use {@code --bounded true --idleness-ms 0}: the source stops
 * at the topic's latest offsets and each source subtask then emits the final MAX watermark, so sparse
 * tail days are flushed instead of dropped as late (D18). A real-time run is unbounded and keeps
 * idleness on.
 */
public final class JobConfig implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Set<String> KNOWN = Set.of(
            "bootstrap", "registry", "topic-prefix", "output-prefix", "ooo-ms", "idleness-ms", "bounded", "mode",
            "checkpoint-ms", "checkpoint-dir", "parallelism", "run-id");

    public final String bootstrap;
    public final String registryUrl;
    public final String topicPrefix;
    /** Prefix of the output topics (tx.features, tx.late); defaults to {@link #topicPrefix}. */
    public final String outputPrefix;
    /** Out-of-orderness bound in EVENT time, milliseconds. */
    public final long oooMs;
    /** Source idleness timeout in wall-clock milliseconds; 0 = idleness off. */
    public final long idlenessMs;
    public final boolean bounded;
    /** "eos" or "alo". */
    public final String mode;
    public final long checkpointMs;
    public final String checkpointDir;
    public final int parallelism;
    /** Unique per deployment; becomes the Kafka transactional-id prefix and the consumer group. */
    public final String runId;

    private JobConfig(Map<String, String> a) {
        this.bootstrap = require(a, "bootstrap");
        this.registryUrl = require(a, "registry");
        this.topicPrefix = a.getOrDefault("topic-prefix", "");
        this.outputPrefix = a.getOrDefault("output-prefix", this.topicPrefix);
        this.oooMs = Long.parseLong(a.getOrDefault("ooo-ms", "120000"));
        this.idlenessMs = Long.parseLong(a.getOrDefault("idleness-ms", "0"));
        this.bounded = Boolean.parseBoolean(a.getOrDefault("bounded", "false"));
        this.mode = a.getOrDefault("mode", "eos");
        this.checkpointMs = Long.parseLong(a.getOrDefault("checkpoint-ms", "5000"));
        this.checkpointDir = a.getOrDefault("checkpoint-dir", "file:///flink-checkpoints");
        this.parallelism = Integer.parseInt(a.getOrDefault("parallelism", "4"));
        this.runId = require(a, "run-id");
        if (!mode.equals("eos") && !mode.equals("alo")) {
            throw new IllegalArgumentException("--mode must be eos or alo, got " + mode);
        }
        if (oooMs < 0 || idlenessMs < 0 || checkpointMs <= 0 || parallelism <= 0) {
            throw new IllegalArgumentException("ooo-ms and idleness-ms must be >= 0, checkpoint-ms and parallelism > 0");
        }
    }

    public static JobConfig parse(String[] args) {
        Map<String, String> map = new HashMap<>();
        if (args.length % 2 != 0) {
            throw new IllegalArgumentException("arguments come in --name value pairs");
        }
        for (int i = 0; i < args.length; i += 2) {
            if (!args[i].startsWith("--")) {
                throw new IllegalArgumentException("expected --name, got " + args[i]);
            }
            String name = args[i].substring(2);
            if (!KNOWN.contains(name)) {
                throw new IllegalArgumentException("unknown argument --" + name);
            }
            map.put(name, args[i + 1]);
        }
        return new JobConfig(map);
    }

    public boolean exactlyOnce() {
        return mode.equals("eos");
    }

    public Duration ooo() {
        return Duration.ofMillis(oooMs);
    }

    public String canonicalTopic() {
        return topicPrefix + "tx.canonical";
    }

    public String featuresTopic() {
        return outputPrefix + "tx.features";
    }

    public String lateTopic() {
        return outputPrefix + "tx.late";
    }

    private static String require(Map<String, String> a, String name) {
        String v = a.get(name);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("missing --" + name);
        }
        return v;
    }
}
