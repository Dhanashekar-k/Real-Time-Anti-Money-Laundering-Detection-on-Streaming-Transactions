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
 * <p>ORPHAN TIMER (decision for you, my recommendation in docs/decisions.md D18). The manual registers
 * a PROCESSING-time timer of 5 minutes when the first half arrives and, if it fires, counts an orphan
 * and drops the half (it should never happen: a leg was late or lost). A processing-time timer restored
 * from a checkpoint is overdue after downtime and fires at once, so a restart could drop a half whose
 * partner the source rewind would have regenerated, and the restart test would show it as lost. The
 * alternative is an EVENT-time timer at the transaction's own timestamp: both partials are emitted when
 * the upstream watermark reaches that timestamp, so once the watermark here passes it, the partner has
 * arrived or never will. Pick one, say why, and keep {@link #orphanHalves()} honest: it must be 0 in a
 * parity run.
 */
public class JoinHalvesFunction extends KeyedProcessFunction<Long, Partial, FeatureVector> {

    private static final long serialVersionUID = 1L;

    /** The manual's processing-time orphan timeout, if you keep that design. */
    public static final long ORPHAN_PROCESSING_TIMEOUT_MS = 5L * 60_000L;

    protected transient ValueState<Partial> first;
    private transient Counter orphanHalves;

    @Override
    public void open(Configuration parameters) {
        first = getRuntimeContext().getState(new ValueStateDescriptor<>("first", TypeInformation.of(Partial.class)));
        orphanHalves = getRuntimeContext().getMetricGroup().counter("orphan_halves");
    }

    @Override
    public void processElement(Partial half, Context ctx, Collector<FeatureVector> out) throws Exception {
        // TODO(human): store the first half and register the orphan timer; on the second half merge,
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
