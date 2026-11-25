package com.streamaml.features;

import com.streamaml.avro.CanonicalTx;
import java.util.ArrayList;
import java.util.Comparator;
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
 * <p>FEATURES: every account and relational feature of spec.yaml is computed (the 36 account features
 * and the role's two relational features of each {@link Partial}, see {@link FeatureLayout}): counts, sums,
 * distinct counterparties, pass-through ratio, average hold, cross-currency share, format shares, account
 * age, {@code log_empty}, and the new-counterparty, returned-funds and amount-vs-average features. The
 * windowed values are read from {@link AccountLog}'s running aggregates; the two relational features that
 * are 0 for a self-transfer (D43) get their 0 here.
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

    // Partial slot of every account feature, per role (index = direction: 0 = OUT/s_, 1 = IN/r_) and window.
    private static final String[] WINDOW_NAMES = {"1h", "24h", "72h"};
    private static final int[][] OUT_COUNT = windowed("out_count");
    private static final int[][] IN_COUNT = windowed("in_count");
    private static final int[][] OUT_SUM = windowed("out_sum_usd_cents");
    private static final int[][] IN_SUM = windowed("in_sum_usd_cents");
    private static final int[][] DISTINCT_OUT = windowed("distinct_out_cp");
    private static final int[][] DISTINCT_IN = windowed("distinct_in_cp");
    private static final int[][] PASS_THROUGH = windowed("pass_through_ratio");
    private static final int[][] AVG_HOLD = windowed("avg_hold_minutes");
    private static final int[][] CROSS_CURRENCY = windowed("cross_currency_share");
    private static final int[][] FORMAT_SHARE = formatShares();
    private static final int[] ACCOUNT_AGE = perRole("account_age_minutes");
    private static final int[] LOG_EMPTY = perRole("log_empty");
    private static final int[] NEW_COUNTERPARTY = perRole("new_counterparty_72h");
    private static final int RETURNED_FUNDS = FeatureLayout.slotOf(FeatureLayout.IN, "r_returned_funds_24h");
    private static final int AMOUNT_VS_OUT_AVG = FeatureLayout.slotOf(FeatureLayout.OUT, "s_amount_vs_out_avg_72h");
    private static final long MS_PER_MINUTE = 60_000L;

    private static String prefix(int role) {
        return role == FeatureLayout.OUT ? "s_" : "r_";
    }

    private static int[] perRole(String name) {
        int[] slots = new int[2];
        for (int role = FeatureLayout.OUT; role <= FeatureLayout.IN; role++) {
            slots[role] = FeatureLayout.slotOf(role, prefix(role) + name);
        }
        return slots;
    }

    private static int[][] windowed(String base) {
        int[][] slots = new int[2][WINDOW_NAMES.length];
        for (int role = FeatureLayout.OUT; role <= FeatureLayout.IN; role++) {
            for (int w = 0; w < WINDOW_NAMES.length; w++) {
                slots[role][w] = FeatureLayout.slotOf(role, prefix(role) + base + "_" + WINDOW_NAMES[w]);
            }
        }
        return slots;
    }

    private static int[][] formatShares() {
        int[][] slots = new int[2][FeatureMath.PAYMENT_FORMATS.size()];
        for (int role = FeatureLayout.OUT; role <= FeatureLayout.IN; role++) {
            for (int f = 0; f < slots[role].length; f++) {
                slots[role][f] = FeatureLayout.slotOf(
                        role, prefix(role) + "format_share_" + FeatureMath.PAYMENT_FORMATS.get(f) + "_72h");
            }
        }
        return slots;
    }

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
        long ts = leg.eventTsMs;
        if (ts <= ctx.timerService().currentWatermark()) {
            ctx.output(LATE, leg.tx);
            lateLegs.inc();
            return;
        }
        leg.tx = null; // transit field, only needed for the late output above; do not buffer the transaction
        List<Leg> legs = pending.get(ts);
        if (legs == null) {
            legs = new ArrayList<>();
        }
        legs.add(leg);
        pending.put(ts, legs);
        ctx.timerService().registerEventTimeTimer(ts);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Partial> out) throws Exception {
        List<Leg> legs = pending.get(timestamp);
        if (legs != null) {
            AccountLog accountLog = log.value();
            if (accountLog == null) {
                accountLog = new AccountLog();
            }
            legs.sort(Comparator.comparingLong((Leg l) -> l.txId).thenComparingInt(l -> l.direction));
            int from = 0;
            while (from < legs.size()) {
                int to = from + 1;
                while (to < legs.size() && legs.get(to).txId == legs.get(from).txId) {
                    to++;
                }
                // two legs of one transaction on one account = a self-transfer (D43)
                boolean self = to - from == 2;
                // every leg of the transaction sees the log as of just before it ...
                for (int i = from; i < to; i++) {
                    Leg leg = legs.get(i);
                    accountLog.evictTo(leg.eventTsMs);
                    Partial partial = Partial.of(leg);
                    fill(partial, accountLog, leg, self);
                    out.collect(partial);
                }
                // ... and only then do they enter it (both legs of a self-transfer, D43)
                for (int i = from; i < to; i++) {
                    Leg leg = legs.get(i);
                    accountLog.append(
                            leg.txId,
                            leg.eventTsMs,
                            leg.direction,
                            leg.counterpartyKey,
                            leg.amountUsdCents,
                            FeatureMath.currencyCode(leg.paymentCurrency),
                            FeatureMath.currencyCode(leg.receivingCurrency),
                            FeatureMath.paymentFormatCode(leg.paymentFormat),
                            self);
                }
                from = to;
            }
            log.update(accountLog);
            pending.remove(timestamp);

            Long armed = cleanupTimer.value();
            if (armed != null && !pending.contains(armed)) {
                ctx.timerService().deleteEventTimeTimer(armed);
            }
            long next = timestamp + STATE_RETENTION_MS + 1;
            ctx.timerService().registerEventTimeTimer(next);
            cleanupTimer.update(next);
            return;
        }

        Long armed = cleanupTimer.value();
        if (armed != null && armed == timestamp && pending.isEmpty()) {
            AccountLog accountLog = log.value();
            if (accountLog != null) {
                accountLog.clearWindows();
                log.update(accountLog);
            }
            cleanupTimer.clear();
        }
    }

    /**
     * Every account feature of {@code leg}'s role and the role's relational features, from the log as of just
     * before the transaction (already evicted to the leg's time). Counts and sums are 0 on an empty window;
     * ratios and averages are null when the denominator is 0 (spec null_policy); one division each (D40).
     */
    private static void fill(Partial partial, AccountLog log, Leg leg, boolean self) {
        int role = leg.direction;
        Double[] v = partial.values;
        for (int w = 0; w < WINDOW_NAMES.length; w++) {
            long outSum = log.sum(w, FeatureLayout.OUT);
            long inSum = log.sum(w, FeatureLayout.IN);
            int outCount = log.count(w, FeatureLayout.OUT);
            int inCount = log.count(w, FeatureLayout.IN);
            v[OUT_COUNT[role][w]] = (double) outCount;
            v[IN_COUNT[role][w]] = (double) inCount;
            v[OUT_SUM[role][w]] = (double) outSum;
            v[IN_SUM[role][w]] = (double) inSum;
            v[DISTINCT_OUT[role][w]] = (double) log.distinctCounterparties(w, FeatureLayout.OUT);
            v[DISTINCT_IN[role][w]] = (double) log.distinctCounterparties(w, FeatureLayout.IN);
            v[PASS_THROUGH[role][w]] = FeatureMath.ratioOrNull(outSum, inSum);
            v[AVG_HOLD[role][w]] = FeatureMath.avgHoldMinutes(log.holdTotalMs(w), log.holdCount(w));
            v[CROSS_CURRENCY[role][w]] = FeatureMath.ratioOrNull(log.crossCurrencyCount(w), (long) outCount + inCount);
        }
        int outCount72 = log.count(AccountLog.W72H, FeatureLayout.OUT);
        for (int f = 0; f < FeatureMath.PAYMENT_FORMATS.size(); f++) {
            v[FORMAT_SHARE[role][f]] = FeatureMath.ratioOrNull(log.outFormatCount72(f), outCount72);
        }
        v[ACCOUNT_AGE[role]] =
                log.neverSeen() ? null : FeatureMath.divide(leg.eventTsMs - log.firstSeenTs, MS_PER_MINUTE);
        v[LOG_EMPTY[role]] = log.neverSeen() ? 1.0 : 0.0;

        if (role == FeatureLayout.OUT) {
            v[NEW_COUNTERPARTY[role]] = !self && !log.hasCounterparty(FeatureLayout.OUT, leg.counterpartyKey) ? 1.0 : 0.0;
            v[AMOUNT_VS_OUT_AVG] = FeatureMath.amountVsAverage(
                    leg.amountUsdCents, log.sum(AccountLog.W72H, FeatureLayout.OUT), outCount72);
        } else {
            v[NEW_COUNTERPARTY[role]] = !self && !log.hasCounterparty(FeatureLayout.IN, leg.counterpartyKey) ? 1.0 : 0.0;
            v[RETURNED_FUNDS] = !self
                            && log.hasCounterpartyWithin(
                                    FeatureLayout.OUT, leg.counterpartyKey, AccountLog.W24H, leg.eventTsMs)
                    ? 1.0
                    : 0.0;
        }
    }

    /** Late legs counted so far by this parallel instance. */
    public long lateLegs() {
        return lateLegs.getCount();
    }
}
