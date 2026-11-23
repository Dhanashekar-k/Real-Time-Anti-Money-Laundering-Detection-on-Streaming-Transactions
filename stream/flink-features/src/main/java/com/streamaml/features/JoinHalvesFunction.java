package com.streamaml.features;

import com.streamaml.avro.FeatureVector;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * OWNER: human (CLAUDE.md rule 4). Joins the OUT and IN partials of a transaction; keyed by tx_id.
 *
 * <p>BRIEF. {@code ValueState<Partial> first}. The first half to arrive is stored; when the second
 * arrives, build the {@link FeatureVector}: the 9 tx features from {@link FeatureMath#txFeatures}
 * (computed from the transaction's own fields carried in the partial), the OUT partial's values and the
 * IN partial's values placed with {@link FeatureLayout#vectorIndex}, {@code spec_version} =
 * {@link FeatureNames#SPEC_VERSION}, the timestamps ({@code features_ts_ms} is the wall clock at
 * emission); emit, clear the state, delete the orphan timer. A self-transfer produces both halves on
 * the same account in the same callback; both still go through the join.
 *
 * <p>ORPHAN TIMER: EVENT time (decided, D18). Register an event-time timer at the transaction's own
 * timestamp when the first half arrives. Both partials are emitted when the upstream watermark reaches that
 * timestamp, so once the watermark here passes it the partner has arrived or never will: if the timer fires
 * with a half still stored, count an orphan and drop it (it should never happen: a leg was late or lost;
 * it must be 0 in a parity run). When the second half arrives, delete the timer. A processing-time timer
 * is NOT used: restored after downtime it fires at once and would drop a half the source rewind would have
 * completed ({@code JoinHalvesFunctionTest} has the 10-minute processing-time jump).
 */
public class JoinHalvesFunction extends KeyedProcessFunction<Long, Partial, FeatureVector> {

    private static final long serialVersionUID = 1L;

    protected transient ValueState<Partial> first;
    private transient Counter orphanHalves;

    @Override
    public void open(Configuration parameters) {
        first = getRuntimeContext().getState(new ValueStateDescriptor<>("first", TypeInformation.of(Partial.class)));
        orphanHalves = getRuntimeContext().getMetricGroup().counter("orphan_halves");
    }

    @Override
    public void processElement(Partial half, Context ctx, Collector<FeatureVector> out) throws Exception {
        // TODO(human): store the first half and register the EVENT-time orphan timer at half.eventTsMs;
        // on the second half merge,
        // emit the FeatureVector, clear the state and delete the timer.
        throw new UnsupportedOperationException("TODO(human): JoinHalvesFunction.processElement");
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<FeatureVector> out) throws Exception {
        // TODO(human): the orphan timer: count it in orphanHalves, drop the stored half.
        throw new UnsupportedOperationException("TODO(human): JoinHalvesFunction.onTimer");
    }

    /** Orphan halves dropped so far by this parallel instance. */
    public long orphanHalves() {
        return orphanHalves.getCount();
    }
}
