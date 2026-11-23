package com.streamaml.features;

import com.streamaml.avro.CanonicalTx;

/** Builders for test transactions. */
final class TestData {

    private TestData() {}

    static CanonicalTx tx(long txId, long eventTsMs, String sender, String receiver, long paidCents, long receivedCents) {
        return CanonicalTx.newBuilder()
                .setTxId(txId)
                .setBankId("A")
                .setEventTsMs(eventTsMs)
                .setSenderBank(FeatureMath.bankOf(sender))
                .setSenderAccount(sender.substring(sender.indexOf(':') + 1))
                .setSenderKey(sender)
                .setReceiverBank(FeatureMath.bankOf(receiver))
                .setReceiverAccount(receiver.substring(receiver.indexOf(':') + 1))
                .setReceiverKey(receiver)
                .setPaymentCurrency("USD")
                .setAmountPaidMinor(paidCents)
                .setReceivingCurrency("USD")
                .setAmountReceivedMinor(receivedCents)
                .setAmountPaidUsdCents(paidCents)
                .setAmountReceivedUsdCents(receivedCents)
                .setPaymentFormat("ACH")
                .setFxVersion(1)
                .setMappingVersion("a-1")
                .setReplayEmitTsMs(null)
                .setConnectorTsMs(1_700_000_000_000L)
                .build();
    }

    static CanonicalTx tx(long txId, long eventTsMs, String sender, String receiver, long cents) {
        return tx(txId, eventTsMs, sender, receiver, cents, cents);
    }
}
