import java.io.BufferedReader;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.HashMap;

/**
 * M04 preflight P1(c): a STAND-IN for the per-account state, used only to estimate heap.
 *
 * <p>Run as {@code java -Xmx<N>m StateSizer.java <shape.csv> <accountsEver> <shared|fresh>}. The
 * shape file has one row per account that holds anything at the measured moment: {@code
 * account,dequeEntries,outElems,outDistinct,inElems,inDistinct}. For each such account it builds a
 * deque of entry objects (the fields of spec.yaml legs.entry_fields) and two counterparty multisets,
 * plus a first-seen/last-in record for every account ever seen, all in HashMaps keyed by an account
 * string. {@code shared}: every entry points at one counterparty String per distinct counterparty;
 * {@code fresh}: each entry holds its own String copy, as freshly deserialised legs would.
 *
 * <p>This is NOT the production class (a human writes AccountFeatureFunction's state), and it
 * excludes Flink's per-key state-table entries. Prints one JSON line: retained bytes after GC,
 * bytes per leg, GC time while building, or {@code "oom": true} with how far it got.
 */
public final class StateSizer {

    /** One leg in an account's log (spec.yaml legs.entry_fields). */
    static final class Entry {
        long txId;
        long ts;
        long amountUsdCents;
        long holdMs;
        String counterparty;
        byte direction;
        byte paymentCurrency;
        byte receivingCurrency;
        byte paymentFormat;
    }

    static final class AccountLog {
        final ArrayDeque<Entry> deque = new ArrayDeque<>();
        final HashMap<String, int[]> outCounterparties = new HashMap<>();
        final HashMap<String, int[]> inCounterparties = new HashMap<>();
    }

    private static long gcMillis() {
        long total = 0;
        for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
            total += Math.max(0, bean.getCollectionTime());
        }
        return total;
    }

    private static long usedAfterGc() {
        Runtime rt = Runtime.getRuntime();
        for (int i = 0; i < 4; i++) {
            System.gc();
        }
        return rt.totalMemory() - rt.freeMemory();
    }

    private static String account(long index) {
        return String.format("070:%09X", index);
    }

    private static void fill(
            HashMap<String, int[]> multiset, String[] pool, long seed, int elems, int distinct) {
        if (distinct <= 0) {
            return;
        }
        int base = elems / distinct;
        int rest = elems % distinct;
        for (int k = 0; k < distinct; k++) {
            String key = pool[(int) Math.floorMod(seed * 31 + k * 7919L, (long) pool.length)];
            multiset.put(key, new int[] {base + (k < rest ? 1 : 0)});
        }
    }

    public static void main(String[] args) throws Exception {
        Path shape = Path.of(args[0]);
        int accountsEver = Integer.parseInt(args[1]);
        boolean fresh = args[2].equals("fresh");
        if (!fresh && !args[2].equals("shared")) {
            throw new IllegalArgumentException("variant must be shared or fresh");
        }

        String[] pool = new String[accountsEver];
        for (int i = 0; i < accountsEver; i++) {
            pool[i] = account(i);
        }
        HashMap<String, AccountLog> logs = new HashMap<>();
        HashMap<String, long[]> meta = new HashMap<>(); // first_seen_ts, last_in_ts per account ever

        long baseline = usedAfterGc();
        long gcBefore = gcMillis();
        long legs = 0;
        long accounts = 0;
        boolean oom = false;
        try {
            for (int i = 0; i < accountsEver; i++) {
                meta.put(pool[i], new long[] {i, i});
            }
            try (BufferedReader in = Files.newBufferedReader(shape)) {
                String line;
                while ((line = in.readLine()) != null) {
                    String[] f = line.split(",");
                    int account = Integer.parseInt(f[0]);
                    int deque = Integer.parseInt(f[1]);
                    AccountLog log = new AccountLog();
                    fill(log.outCounterparties, pool, account, Integer.parseInt(f[2]), Integer.parseInt(f[3]));
                    fill(log.inCounterparties, pool, account + 17L, Integer.parseInt(f[4]), Integer.parseInt(f[5]));
                    for (int e = 0; e < deque; e++) {
                        Entry entry = new Entry();
                        entry.txId = legs;
                        entry.ts = legs;
                        entry.amountUsdCents = legs * 3;
                        entry.holdMs = legs;
                        String cp = pool[(int) Math.floorMod(account * 31L + e * 7919L, (long) pool.length)];
                        entry.counterparty = fresh ? new String(cp) : cp;
                        log.deque.addLast(entry);
                        legs++;
                    }
                    logs.put(pool[account % accountsEver], log);
                    accounts++;
                }
            }
        } catch (OutOfMemoryError error) {
            oom = true;
        }
        long gcMs = gcMillis() - gcBefore;
        long retained = oom ? -1 : usedAfterGc() - baseline;
        long maxHeap = Runtime.getRuntime().maxMemory();
        // keep the structures reachable until after the measurement
        if (logs.size() < 0 || meta.size() < 0) {
            System.out.println();
        }
        System.out.printf(
                "{\"oom\": %b, \"accounts_built\": %d, \"legs_built\": %d, \"accounts_ever\": %d, "
                        + "\"retained_bytes\": %d, \"retained_mb\": %.1f, \"bytes_per_leg\": %.1f, "
                        + "\"gc_ms_while_building\": %d, \"max_heap_mb\": %d}%n",
                oom, accounts, legs, accountsEver, retained, retained / 1048576.0,
                legs > 0 && !oom ? (double) retained / legs : -1.0, gcMs, maxHeap / 1048576);
    }
}
