package com.streamaml.features;

import com.streamaml.avro.CanonicalTx;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

/**
 * Splits a transaction into its OUT leg (on the sender) and its IN leg (on the receiver), OUT first
 * (spec.yaml {@code dir_order}). A self-transfer yields two legs on the same account key.
 *
 * <p>Stateless and pure: it reads only CanonicalTx fields, none of which is a label.
 */
public class LegSplitter implements FlatMapFunction<CanonicalTx, Leg> {

    private static final long serialVersionUID = 1L;

    @Override
    public void flatMap(CanonicalTx tx, Collector<Leg> out) {
        out.collect(leg(tx, FeatureLayout.OUT));
        out.collect(leg(tx, FeatureLayout.IN));
    }

    static Leg leg(CanonicalTx tx, int direction) {
        boolean out = direction == FeatureLayout.OUT;
        Leg leg = new Leg();
        leg.accountKey = out ? tx.getSenderKey() : tx.getReceiverKey();
        leg.direction = direction;
        leg.txId = tx.getTxId();
        leg.eventTsMs = tx.getEventTsMs();
        leg.counterpartyKey = out ? tx.getReceiverKey() : tx.getSenderKey();
        leg.amountUsdCents = out ? tx.getAmountPaidUsdCents() : tx.getAmountReceivedUsdCents();
        leg.paymentCurrency = tx.getPaymentCurrency();
        leg.receivingCurrency = tx.getReceivingCurrency();
        leg.paymentFormat = tx.getPaymentFormat();
        leg.bankId = tx.getBankId();
        leg.senderKey = tx.getSenderKey();
        leg.receiverKey = tx.getReceiverKey();
        leg.amountPaidUsdCents = tx.getAmountPaidUsdCents();
        leg.replayEmitTsMs = tx.getReplayEmitTsMs();
        leg.connectorTsMs = tx.getConnectorTsMs();
        leg.tx = tx; // transit only, for tx.late (see Leg.tx)
        return leg;
    }
}
