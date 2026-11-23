package com.streamaml.features;

import com.streamaml.avro.CanonicalTx;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * OWNER: human (CLAUDE.md rule 4). Drops repeated transactions; keyed by {@code tx_id}.
 *
 * <p>The connectors are at-least-once, so the same {@code tx_id} can arrive twice (D15); a repeat
 * would double-count every window of both accounts.
 *
 * <p>BRIEF. State: {@code ValueState<Boolean> seen}. On an element: if {@code seen} is set, count a
 * duplicate and return; otherwise set it, register an EVENT-time timer at {@code eventTsMs +
 * RETENTION_MS} and emit the transaction. In {@code onTimer}: clear {@code seen}. Why event-time
 * timers and not state TTL: TTL is processing-time based; at thousands of times real speed 48 hours of
 * event time pass in about a minute of wall time, so a processing-time TTL would keep state for the
 * whole run or expire it long before a late duplicate arrives (D15). Be ready to explain this and what
 * happens to a duplicate that arrives after the timer fired.
 */
public class DedupeFunction extends KeyedProcessFunction<Long, CanonicalTx, CanonicalTx> {

    private static final long serialVersionUID = 1L;

    /** How long a seen tx_id is remembered, in event time. */
    public static final long RETENTION_MS = 48L * 3_600_000L;

    private transient ValueState<Boolean> seen;
    private transient Counter duplicatesDropped;

    @Override
    public void open(Configuration parameters) {
        seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Types.BOOLEAN));
        duplicatesDropped = getRuntimeContext().getMetricGroup().counter("duplicates_dropped");
    }

    @Override
    public void processElement(CanonicalTx tx, Context ctx, Collector<CanonicalTx> out) throws Exception {
        // TODO(human): drop a repeat (count it in duplicatesDropped), otherwise remember it, register the
        // event-time cleanup timer at tx.getEventTsMs() + RETENTION_MS, and emit tx.
        throw new UnsupportedOperationException("TODO(human): DedupeFunction.processElement");
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<CanonicalTx> out) throws Exception {
        // TODO(human): forget the tx_id.
        throw new UnsupportedOperationException("TODO(human): DedupeFunction.onTimer");
    }

    /** Duplicates dropped so far by this parallel instance (the metric's value). */
    public long duplicatesDropped() {
        return duplicatesDropped.getCount();
    }
}
