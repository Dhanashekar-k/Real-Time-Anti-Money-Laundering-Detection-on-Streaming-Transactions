package com.streamaml.features;

import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInfoFactory;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;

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

    // LAYOUT (walking skeleton: counts; the sums, distinct counts and shares will read the same entries).
    //  - Entries: parallel primitive arrays, oldest first (appends arrive in (event_ts, tx_id, dir) order, so
    //    the arrays are sorted by time). Entries [head, size) are live, head == cursor[W72H]. Only the
    //    counterparty key is a String; currencies and the payment format are stored as vocabulary codes;
    //    the CanonicalTx is never kept.
    //  - One cursor per window into the SAME arrays (cursor[w] = first entry inside window w) plus the number
    //    of OUT and IN entries in [cursor[w], size): the 1 h and 24 h counts are derived from the 72 h
    //    entries by moving two indices, not kept as extra copies. Legs of an account are processed in
    //    non-decreasing event time, which is what makes cursors that only move forward correct.
    //  - One counterparty multiset per direction over the 72 h entries (self-transfers left out, D43).
    //  - firstSeenTs and lastInTs are never evicted.

    /** "No value": no entry yet ({@code firstSeenTs}, {@code lastInTs}) or no hold ({@code holdMs}). */
    public static final long NONE = Long.MIN_VALUE;

    public static final int W1H = 0;
    public static final int W24H = 1;
    public static final int W72H = 2;
    public static final long[] WINDOW_MS = {3_600_000L, 86_400_000L, 259_200_000L};

    private static final int INITIAL_CAPACITY = 4;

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

    // ---- window cursors and the per-direction entry counts inside each window
    public int[] cursor = new int[3];
    public int[] outCount = new int[3];
    public int[] inCount = new int[3];

    // ---- the counterparty multisets over the 72 h entries (counterparty -> entries), self-transfers excluded
    // A bare Map field is typed by Flink as GenericType, i.e. copied and serialised by Kryo (checked with
    // TypeInformation.of). The @TypeInfo factory gives it MapTypeInfo(String, Integer) instead.
    @TypeInfo(CounterpartyMultiset.class)
    public Map<String, Integer> outCounterparties = new HashMap<>();

    @TypeInfo(CounterpartyMultiset.class)
    public Map<String, Integer> inCounterparties = new HashMap<>();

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

    /**
     * Moves every window's start forward to time {@code t}: entries with {@code event_ts <= t - W} leave
     * window W (start exclusive, spec.yaml windows). The 72 h cursor is the physical head: an entry that
     * leaves the 72 h window leaves its multiset and is dropped from the arrays. {@code t} must not be
     * smaller than a previous call's.
     */
    public void evictTo(long t) {
        for (int w = 0; w < WINDOW_MS.length; w++) {
            long boundary = t - WINDOW_MS[w];
            while (cursor[w] < size && eventTs[cursor[w]] <= boundary) {
                int i = cursor[w];
                if (direction[i] == FeatureLayout.OUT) {
                    outCount[w]--;
                } else {
                    inCount[w]--;
                }
                if (w == W72H && !selfTransfer[i]) {
                    decrement(direction[i] == FeatureLayout.OUT ? outCounterparties : inCounterparties, counterparty[i]);
                }
                cursor[w]++;
            }
        }
        compact();
    }

    /**
     * Appends one entry (a leg of a transaction that is now in the past). The entry is inside every window.
     * For an OUT entry {@code holdMs} is the time since the most recent IN entry appended before it
     * ({@link #NONE} if there is none, evicted ones still count); an IN entry then becomes the last IN.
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
        for (int w = 0; w < WINDOW_MS.length; w++) {
            if (dir == FeatureLayout.OUT) {
                outCount[w]++;
            } else {
                inCount[w]++;
            }
        }
        if (!self) {
            (dir == FeatureLayout.OUT ? outCounterparties : inCounterparties).merge(counterpartyKey, 1, Integer::sum);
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
        outCounterparties.clear();
        inCounterparties.clear();
    }

    /** Tells Flink the type of the multiset fields: Map<String, Integer> with its own serializer, not Kryo. */
    public static class CounterpartyMultiset extends TypeInfoFactory<Map<String, Integer>> {
        @Override
        public TypeInformation<Map<String, Integer>> createTypeInfo(
                Type t, Map<String, TypeInformation<?>> genericParameters) {
            return Types.MAP(Types.STRING, Types.INT);
        }
    }

    private static void decrement(Map<String, Integer> multiset, String key) {
        int remaining = multiset.get(key) - 1;
        if (remaining == 0) {
            multiset.remove(key);
        } else {
            multiset.put(key, remaining);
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
