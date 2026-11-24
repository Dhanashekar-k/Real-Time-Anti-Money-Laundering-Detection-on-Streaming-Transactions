package com.streamaml.features;

import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInfoFactory;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.MapTypeInfo;

/**
 * OWNER: human (the state layout of AccountFeatureFunction). Scaffold only: the fields are yours.
 *
 * <p>BRIEF (D55). Per account, in ONE structure: the retained entries (spec.yaml legs.entry_fields:
 * tx_id, event_ts_ms, direction, counterparty, amount, currencies, payment_format, hold_ms), the running
 * aggregates per window and direction, {@code first_seen_ts} and {@code last_in_ts} (these two outlive
 * the window: account_age and hold_minutes need them after the entries are gone).
 *
 * <p>Two constraints from the measurements:
 * <ul>
 *   <li><b>A single evictable structure, not three separate 1h/24h/72h multisets.</b> State at the
 *       HI-Small peak was 31% to 38% of the TaskManager heap with ONE 72 h counterparty multiset per
 *       direction (results/M04/hi_small/preflight_state_size.json). Keeping a separate multiset per
 *       window can make the multiset part up to about 3 times larger and trips the 50%-of-heap RocksDB
 *       trigger (D55). Keep one multiset per direction over the 72 h entries and derive the 1 h and
 *       24 h distinct counts from the entries (or one structure with a per-counterparty last-seen), not
 *       from three copies.
 *   <li><b>The HashMap backend copies a state object the first time it is touched after a checkpoint
 *       starts</b> (CopyOnWriteStateMap calls the state serializer's {@code copy}); the hub account has
 *       about 60,000 entries in one window. Make the class a Flink POJO (public no-arg constructor,
 *       public fields or getters/setters, field types Flink understands) so {@code copy} is a field copy,
 *       not a Kryo round trip, and measure checkpoint duration in the bench.
 * </ul>
 */
public class AccountLog {

    // LAYOUT (every windowed feature reads these; nothing is kept per window except small running numbers).
    //  - Entries: parallel primitive arrays, oldest first (appends arrive in (event_ts, tx_id, dir) order, so
    //    the arrays are sorted by time). Entries [head, size) are live, head == cursor[W72H]. Only the
    //    counterparty key is a String; currencies and the payment format are stored as vocabulary codes;
    //    the CanonicalTx is never kept.
    //  - One cursor per window into the SAME arrays (cursor[w] = first entry inside window w). Legs of an
    //    account are processed in non-decreasing event time, so the cursors only move forward. Each window
    //    keeps running aggregates that are added to on append and subtracted from when the cursor passes
    //    an entry (exact int64, D40): OUT/IN counts and sums, the hold total and count, the cross-currency
    //    count, and the distinct counterparties per direction.
    //  - ONE counterparty table per direction over the 72 h entries (self-transfers left out, D43):
    //    counterparty -> {entries in 72 h, event_ts of its newest entry, tx_id of its newest entry}. The
    //    1 h and 24 h distinct counts are derived from it, not from copies: a counterparty is inside window W
    //    exactly when its newest entry is (newest ts > t - W); it enters W when an entry is appended while
    //    it is not inside, and leaves W when the cursor passes its newest entry (identified by tx_id).
    //  - Format counts of OUT entries in the 72 h window (for the format shares).
    //  - firstSeenTs and lastInTs are never evicted.

    /** "No value": no entry yet ({@code firstSeenTs}, {@code lastInTs}) or no hold ({@code holdMs}). */
    public static final long NONE = Long.MIN_VALUE;

    public static final int W1H = 0;
    public static final int W24H = 1;
    public static final int W72H = 2;
    public static final long[] WINDOW_MS = {3_600_000L, 86_400_000L, 259_200_000L};

    private static final int INITIAL_CAPACITY = 4;
    private static final int COUNT = 0;
    private static final int NEWEST_TS = 1;
    private static final int NEWEST_TX = 2;

    // ---- the retained entries, parallel arrays (spec.yaml legs.entry_fields); live part is [head, size)
    public long[] txId = new long[INITIAL_CAPACITY];
    public long[] eventTs = new long[INITIAL_CAPACITY];
    public byte[] direction = new byte[INITIAL_CAPACITY];
    public String[] counterparty = new String[INITIAL_CAPACITY];
    public long[] amountUsdCents = new long[INITIAL_CAPACITY];
    public byte[] paymentCurrency = new byte[INITIAL_CAPACITY];
    public byte[] receivingCurrency = new byte[INITIAL_CAPACITY];
    public byte[] paymentFormat = new byte[INITIAL_CAPACITY];
    public long[] holdMs = new long[INITIAL_CAPACITY];
    public boolean[] selfTransfer = new boolean[INITIAL_CAPACITY];
    public int size;

    // ---- window cursors and the running aggregates of each window (index = W1H, W24H, W72H)
    public int[] cursor = new int[3];
    public int[] outCount = new int[3];
    public int[] inCount = new int[3];
    public long[] outSum = new long[3];
    public long[] inSum = new long[3];
    public long[] holdTotalMs = new long[3];
    public int[] holdCount = new int[3];
    public int[] crossCount = new int[3];
    public int[] distinctOut = new int[3];
    public int[] distinctIn = new int[3];

    /** OUT entries of the 72 h window per payment-format code. */
    public int[] outFormatCount72 = new int[FeatureMath.PAYMENT_FORMATS.size()];

    // ---- the counterparty tables over the 72 h entries, self-transfers excluded
    // A bare Map field is typed by Flink as GenericType, i.e. copied and serialised by Kryo (checked with
    // TypeInformation.of). The @TypeInfo factory gives it MapTypeInfo(String, long[]) instead.
    @TypeInfo(CounterpartyTable.class)
    public Map<String, long[]> outCounterparties = new HashMap<>();

    @TypeInfo(CounterpartyTable.class)
    public Map<String, long[]> inCounterparties = new HashMap<>();

    // ---- outlive the window
    public long firstSeenTs = NONE;
    public long lastInTs = NONE;

    public AccountLog() {}

    /** True if the account has never had an entry (spec log_empty); stays false after eviction. */
    public boolean neverSeen() {
        return firstSeenTs == NONE;
    }

    /** Number of entries of direction {@code dir} (FeatureLayout.OUT / IN) inside window {@code window}. */
    public int count(int window, int dir) {
        return dir == FeatureLayout.OUT ? outCount[window] : inCount[window];
    }

    /** Sum of amount_usd_cents of the entries of direction {@code dir} inside the window. */
    public long sum(int window, int dir) {
        return dir == FeatureLayout.OUT ? outSum[window] : inSum[window];
    }

    /** Distinct counterparties among the entries of direction {@code dir} inside the window (no self-transfers). */
    public int distinctCounterparties(int window, int dir) {
        return dir == FeatureLayout.OUT ? distinctOut[window] : distinctIn[window];
    }

    /** Sum of hold_ms over the OUT entries of the window that have a hold (exact int64). */
    public long holdTotalMs(int window) {
        return holdTotalMs[window];
    }

    /** How many OUT entries of the window have a hold. */
    public int holdCount(int window) {
        return holdCount[window];
    }

    /** Entries (both directions) of the window whose payment and receiving currency differ. */
    public int crossCurrencyCount(int window) {
        return crossCount[window];
    }

    /** OUT entries of the 72 h window with payment format code {@code formatCode}. */
    public int outFormatCount72(int formatCode) {
        return outFormatCount72[formatCode];
    }

    /** True if {@code key} is a counterparty of a (non-self) entry of direction {@code dir} in the 72 h window. */
    public boolean hasCounterparty(int dir, String key) {
        return (dir == FeatureLayout.OUT ? outCounterparties : inCounterparties).containsKey(key);
    }

    /**
     * True if {@code key} is a counterparty of a (non-self) entry of direction {@code dir} inside window
     * {@code window} as seen at time {@code t}: its newest entry is newer than {@code t - W}.
     */
    public boolean hasCounterpartyWithin(int dir, String key, int window, long t) {
        long[] v = (dir == FeatureLayout.OUT ? outCounterparties : inCounterparties).get(key);
        return v != null && v[NEWEST_TS] > t - WINDOW_MS[window];
    }

    /**
     * Moves every window's start forward to time {@code t}: entries with {@code event_ts <= t - W} leave
     * window W (start exclusive, spec.yaml windows). The 72 h cursor is the physical head: an entry that
     * leaves the 72 h window is dropped from the arrays and from the counterparty table. {@code t} must
     * not be smaller than a previous call's.
     */
    public void evictTo(long t) {
        for (int w = 0; w < WINDOW_MS.length; w++) {
            long boundary = t - WINDOW_MS[w];
            while (cursor[w] < size && eventTs[cursor[w]] <= boundary) {
                leave(w, cursor[w]);
                cursor[w]++;
            }
        }
        compact();
    }

    /**
     * Appends one entry (a leg of a transaction that is now in the past); call {@link #evictTo} with the
     * entry's time first. The entry is inside every window. For an OUT entry {@code holdMs} is the time
     * since the most recent IN entry appended before it ({@link #NONE} if there is none, evicted ones
     * still count); an IN entry then becomes the last IN.
     */
    public void append(
            long tx,
            long ts,
            int dir,
            String counterpartyKey,
            long amount,
            int payCurrencyCode,
            int recvCurrencyCode,
            int formatCode,
            boolean self) {
        if (size == txId.length) {
            grow();
        }
        int i = size++;
        txId[i] = tx;
        eventTs[i] = ts;
        direction[i] = (byte) dir;
        counterparty[i] = counterpartyKey;
        amountUsdCents[i] = amount;
        paymentCurrency[i] = (byte) payCurrencyCode;
        receivingCurrency[i] = (byte) recvCurrencyCode;
        paymentFormat[i] = (byte) formatCode;
        holdMs[i] = dir == FeatureLayout.OUT && lastInTs != NONE ? ts - lastInTs : NONE;
        selfTransfer[i] = self;

        Map<String, long[]> table = dir == FeatureLayout.OUT ? outCounterparties : inCounterparties;
        long[] newest = self ? null : table.get(counterpartyKey);
        for (int w = 0; w < WINDOW_MS.length; w++) {
            if (dir == FeatureLayout.OUT) {
                outCount[w]++;
                outSum[w] += amount;
                if (holdMs[i] != NONE) {
                    holdTotalMs[w] += holdMs[i];
                    holdCount[w]++;
                }
            } else {
                inCount[w]++;
                inSum[w] += amount;
            }
            if (payCurrencyCode != recvCurrencyCode) {
                crossCount[w]++;
            }
            // a counterparty enters window w when none of its earlier entries is still inside it
            if (!self && (newest == null || newest[NEWEST_TS] <= ts - WINDOW_MS[w])) {
                (dir == FeatureLayout.OUT ? distinctOut : distinctIn)[w]++;
            }
        }
        if (dir == FeatureLayout.OUT) {
            outFormatCount72[formatCode]++;
        }
        if (!self) {
            if (newest == null) {
                newest = new long[3];
                table.put(counterpartyKey, newest);
            }
            newest[COUNT]++;
            newest[NEWEST_TS] = ts;
            newest[NEWEST_TX] = tx;
        }
        if (firstSeenTs == NONE) {
            firstSeenTs = ts;
        }
        if (dir == FeatureLayout.IN) {
            lastInTs = ts;
        }
    }

    /** Drops the entries and aggregates (the cleanup timer); {@code firstSeenTs} and {@code lastInTs} stay. */
    public void clearWindows() {
        Arrays.fill(counterparty, 0, size, null);
        size = 0;
        Arrays.fill(cursor, 0);
        Arrays.fill(outCount, 0);
        Arrays.fill(inCount, 0);
        Arrays.fill(outSum, 0);
        Arrays.fill(inSum, 0);
        Arrays.fill(holdTotalMs, 0);
        Arrays.fill(holdCount, 0);
        Arrays.fill(crossCount, 0);
        Arrays.fill(distinctOut, 0);
        Arrays.fill(distinctIn, 0);
        Arrays.fill(outFormatCount72, 0);
        outCounterparties.clear();
        inCounterparties.clear();
    }

    /** Tells Flink the type of the counterparty tables: Map<String, long[]> with its own serializer, not Kryo. */
    public static class CounterpartyTable extends TypeInfoFactory<Map<String, long[]>> {
        @Override
        public TypeInformation<Map<String, long[]>> createTypeInfo(
                Type t, Map<String, TypeInformation<?>> genericParameters) {
            return new MapTypeInfo<>(Types.STRING, PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO);
        }
    }

    /** Entry {@code i} leaves window {@code w}: subtract it from that window's aggregates. */
    private void leave(int w, int i) {
        boolean out = direction[i] == FeatureLayout.OUT;
        if (out) {
            outCount[w]--;
            outSum[w] -= amountUsdCents[i];
            if (holdMs[i] != NONE) {
                holdTotalMs[w] -= holdMs[i];
                holdCount[w]--;
            }
            if (w == W72H) {
                outFormatCount72[paymentFormat[i]]--;
            }
        } else {
            inCount[w]--;
            inSum[w] -= amountUsdCents[i];
        }
        if (paymentCurrency[i] != receivingCurrency[i]) {
            crossCount[w]--;
        }
        if (!selfTransfer[i]) {
            Map<String, long[]> table = out ? outCounterparties : inCounterparties;
            long[] newest = table.get(counterparty[i]);
            // the counterparty leaves window w when its newest entry does (tx_id identifies the entry)
            if (newest[NEWEST_TX] == txId[i]) {
                (out ? distinctOut : distinctIn)[w]--;
            }
            if (w == W72H && --newest[COUNT] == 0) {
                table.remove(counterparty[i]);
            }
        }
    }

    private void grow() {
        int capacity = txId.length * 2;
        txId = Arrays.copyOf(txId, capacity);
        eventTs = Arrays.copyOf(eventTs, capacity);
        direction = Arrays.copyOf(direction, capacity);
        counterparty = Arrays.copyOf(counterparty, capacity);
        amountUsdCents = Arrays.copyOf(amountUsdCents, capacity);
        paymentCurrency = Arrays.copyOf(paymentCurrency, capacity);
        receivingCurrency = Arrays.copyOf(receivingCurrency, capacity);
        paymentFormat = Arrays.copyOf(paymentFormat, capacity);
        holdMs = Arrays.copyOf(holdMs, capacity);
        selfTransfer = Arrays.copyOf(selfTransfer, capacity);
    }

    /** Shifts the live entries to the front once the evicted prefix is at least half of the array. */
    private void compact() {
        int head = cursor[W72H];
        if (head == 0 || head * 2 < size) {
            return;
        }
        int live = size - head;
        System.arraycopy(txId, head, txId, 0, live);
        System.arraycopy(eventTs, head, eventTs, 0, live);
        System.arraycopy(direction, head, direction, 0, live);
        System.arraycopy(counterparty, head, counterparty, 0, live);
        System.arraycopy(amountUsdCents, head, amountUsdCents, 0, live);
        System.arraycopy(paymentCurrency, head, paymentCurrency, 0, live);
        System.arraycopy(receivingCurrency, head, receivingCurrency, 0, live);
        System.arraycopy(paymentFormat, head, paymentFormat, 0, live);
        System.arraycopy(holdMs, head, holdMs, 0, live);
        System.arraycopy(selfTransfer, head, selfTransfer, 0, live);
        Arrays.fill(counterparty, live, size, null);
        for (int w = 0; w < cursor.length; w++) {
            cursor[w] -= head;
        }
        size = live;
    }
}
