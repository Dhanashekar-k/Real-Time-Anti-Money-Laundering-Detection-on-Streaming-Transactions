package com.streamaml.features;

import com.streamaml.avro.CanonicalTx;

/**
 * One side of a transaction as seen by one account (spec.yaml {@code legs}). A transaction yields an
 * OUT leg on the sender and an IN leg on the receiver. A plain POJO (public fields, no-arg
 * constructor) so Flink serialises it without Kryo.
 *
 * <p>The {@code tx_ref} part (bankId .. connectorTsMs) is what the join needs to build the vector;
 * it never influences a feature of the account. No label field exists here or anywhere upstream
 * (CLAUDE.md rule 2).
 */
public class Leg {

    // ---- the account's view of the leg
    public String accountKey;
    public int direction; // FeatureLayout.OUT = 0, FeatureLayout.IN = 1
    public long txId;
    public long eventTsMs;
    public String counterpartyKey;
    public long amountUsdCents; // OUT: amount_paid_usd_cents, IN: amount_received_usd_cents
    public String paymentCurrency;
    public String receivingCurrency;
    public String paymentFormat;

    // ---- tx_ref: what JoinHalvesFunction needs for the output record
    public String bankId;
    public String senderKey;
    public String receiverKey;
    public long amountPaidUsdCents;
    public Long replayEmitTsMs; // nullable
    public long connectorTsMs;

    /**
     * TRANSIT field, not part of the account's view: the transaction this leg came from, carried only so
     * that a late leg can be written to {@code tx.late} as the {@link CanonicalTx} the contract asks for
     * (D18). Lateness is decided in {@code AccountFeatureFunction.processElement} before buffering, so a
     * late leg never reaches the state. The retained {@code AccountLog} must NOT keep this field (nor
     * any CanonicalTx): only feature-relevant values, or the HI-Small state budget of D55 no longer holds.
     */
    public CanonicalTx tx;

    public Leg() {}

    @Override
    public String toString() {
        return "Leg{tx=" + txId + ", " + (direction == FeatureLayout.OUT ? "OUT" : "IN")
                + ", account=" + accountKey + ", ts=" + eventTsMs + "}";
    }
}
