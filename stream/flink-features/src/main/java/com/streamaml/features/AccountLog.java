package com.streamaml.features;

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

    public AccountLog() {}

    // TODO(human): the fields and the append / evict / read operations.
}
