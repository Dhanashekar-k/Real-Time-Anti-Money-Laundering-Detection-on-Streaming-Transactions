package com.streamaml.features;

import com.streamaml.avro.CanonicalTx;
import java.util.List;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * OWNER: human (CLAUDE.md rule 4). The core of the job; keyed by {@code account_key}.
 *
 * <p>BRIEF. Legs of one account arrive from many partitions in no guaranteed order. The watermark
 * says "nothing with a timestamp at or below this will arrive any more, except late ones", so when the
 * timer for timestamp {@code ts} fires the account holds EVERY leg with that timestamp and all earlier
 * ones. Processing them in {@code (event_ts, tx_id, dir)} order therefore gives exactly the oracle's
 * order, whatever order Kafka delivered them in. Be ready to explain that, and why a receiver's
 * features need this buffering while a sender's mostly do not.
 *
 * <p>{@code processElement(leg)}: FIRST, before anything is buffered, if {@code leg.eventTsMs <=
 * ctx.timerService().currentWatermark()} the leg is late: send {@code leg.tx} (the originating
 * {@link CanonicalTx}, carried on the leg for exactly this, D18) to {@link #LATE}, count it, return.
 * Otherwise add the leg to {@code pending[ts]} and register an event-time timer at {@code ts} (Flink
 * deduplicates timers per key and timestamp).
 *
 * <p><b>Do not let the CanonicalTx into the retained state.</b> {@code Leg.tx} is a transit field: it
 * may sit in {@code pending} until the watermark passes, but the entries you append to
 * {@link AccountLog} must hold only the feature-relevant values (spec.yaml legs.entry_fields), never the
 * transaction record, or the 31% to 38% heap figure of the P1(c) state budget (D55) no longer holds.
 *
 * <p>{@code onTimer(ts)}: take {@code pending[ts]}, sort by {@code (tx_id, direction)} (OUT before IN),
 * remove the entry. For each group with the same tx_id: for every leg evict the log to that leg's time
 * per window and emit a {@link Partial} (features as of just BEFORE the transaction, spec.yaml
 * {@code visibility}); then append the group's legs (a self-transfer's two legs are both computed
 * before either is appended, D43). Re-arm the cleanup timer at {@code lastTs + 72 h + 1 ms}; when the
 * cleanup fires with nothing pending, clear the window entries and aggregates but KEEP
 * {@code first_seen_ts} and {@code last_in_ts}.
 *
 * <p>WALKING SKELETON: compute only {@code out_count_1h} and {@code in_count_1h} (partial slots
 * 0 and 3 of the role: the vector is ordered by feature and then window, so out_count_{1h,24h,72h}
 * come before in_count_{1h,24h,72h}; see {@link FeatureLayout}); leave every other slot null. The structure
 * (buffer, sort, evict, append) is the final one.
 *
 * <p>Arithmetic goes through {@link FeatureMath} (null rules, one division, D42). The state layout is
 * {@link AccountLog}; read its brief (single evictable structure).
 */
public class AccountFeatureFunction extends KeyedProcessFunction<String, Leg, Partial> {

    private static final long serialVersionUID = 1L;

    /**
     * The originating transaction of every leg that arrived at or below the watermark (D18). One record per
     * late leg: a transaction whose OUT and IN legs are both late appears twice (they are on two accounts
     * and are late independently), so a consumer of {@code tx.late} must not assume one record per tx_id.
     */
    public static final OutputTag<CanonicalTx> LATE =
            new OutputTag<>("late-transactions", TypeInformation.of(CanonicalTx.class));

    /** The longest window, in event time: entries older than this are evicted. */
    public static final long STATE_RETENTION_MS = 72L * 3_600_000L;

    /** Legs buffered by event timestamp until the watermark passes it. */
    protected transient MapState<Long, List<Leg>> pending;
    /** The account's retained entries and aggregates (layout: {@link AccountLog}). */
    protected transient ValueState<AccountLog> log;
    /** The event time at which the cleanup timer is registered (so it can be deleted and re-armed). */
    protected transient ValueState<Long> cleanupTimer;

    private transient Counter lateLegs;

    @Override
    public void open(Configuration parameters) {
        pending = getRuntimeContext()
                .getMapState(new MapStateDescriptor<>("pending", Types.LONG, Types.LIST(TypeInformation.of(Leg.class))));
        log = getRuntimeContext().getState(new ValueStateDescriptor<>("log", TypeInformation.of(AccountLog.class)));
        cleanupTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("cleanupTimer", Types.LONG));
        lateLegs = getRuntimeContext().getMetricGroup().counter("late_legs");
    }

    @Override
    public void processElement(Leg leg, Context ctx, Collector<Partial> out) throws Exception {
        // TODO(human): late check -> LATE side output + lateLegs.inc(); else buffer in `pending` and
        // register the event-time timer at leg.eventTsMs.
        throw new UnsupportedOperationException("TODO(human): AccountFeatureFunction.processElement");
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Partial> out) throws Exception {
        // TODO(human): sort pending[timestamp], emit partials from the pre-transaction state, append,
        // evict, re-arm cleanup; a cleanup timer clears the window but keeps first_seen and last_in.
        throw new UnsupportedOperationException("TODO(human): AccountFeatureFunction.onTimer");
    }

    /** Late legs counted so far by this parallel instance. */
    public long lateLegs() {
        return lateLegs.getCount();
    }
}
