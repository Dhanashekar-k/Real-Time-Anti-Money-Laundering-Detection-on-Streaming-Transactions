package com.streamaml.features;

/**
 * The features of ONE role (OUT or IN) of a transaction, produced by {@code AccountFeatureFunction}
 * and merged with the other role's partial by {@code JoinHalvesFunction}. See {@link FeatureLayout}
 * for what {@code values} holds. The transaction fields are copied from the leg so the join needs
 * nothing else.
 */
public class Partial {

    public long txId;
    public int role; // FeatureLayout.OUT or FeatureLayout.IN
    public long eventTsMs;
    public String bankId;
    public String senderKey;
    public String receiverKey;
    public long amountPaidUsdCents;
    public String paymentCurrency;
    public String receivingCurrency;
    public String paymentFormat;
    public Long replayEmitTsMs; // nullable
    public long connectorTsMs;

    /** {@link FeatureLayout#PARTIAL_SIZE} entries; null = missing (the model sees NaN). */
    public Double[] values;

    public Partial() {}

    /**
     * A partial for {@code leg} with every value null; the caller fills the ones it computes. The
     * leg's transit {@code tx} is deliberately not copied: a partial stays small.
     */
    public static Partial of(Leg leg) {
        Partial p = new Partial();
        p.txId = leg.txId;
        p.role = leg.direction;
        p.eventTsMs = leg.eventTsMs;
        p.bankId = leg.bankId;
        p.senderKey = leg.senderKey;
        p.receiverKey = leg.receiverKey;
        p.amountPaidUsdCents = leg.amountPaidUsdCents;
        p.paymentCurrency = leg.paymentCurrency;
        p.receivingCurrency = leg.receivingCurrency;
        p.paymentFormat = leg.paymentFormat;
        p.replayEmitTsMs = leg.replayEmitTsMs;
        p.connectorTsMs = leg.connectorTsMs;
        p.values = new Double[FeatureLayout.PARTIAL_SIZE];
        return p;
    }
}
