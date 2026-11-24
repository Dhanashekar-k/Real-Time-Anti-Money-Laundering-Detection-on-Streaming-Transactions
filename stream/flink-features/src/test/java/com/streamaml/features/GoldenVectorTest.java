package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamaml.avro.CanonicalTx;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The golden vectors on the Flink test harness, with the legs fed in SHUFFLED order (the shuffle is what
 * proves the ordering logic). Red until AccountFeatureFunction is written. Each scenario of
 * tests/golden/ runs with three seeds; the partials must equal the expected values exactly (no
 * tolerance, null = null) and be identical across seeds. A scenario with a "TODO(human)" expected value
 * is skipped, as in tests/golden/test_golden.py. Which features are compared is golden-scope.txt.
 */
@Tag("human")
class GoldenVectorTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long[] SEEDS = {11L, 22L, 33L};

    static Stream<String> scenarios() throws IOException {
        List<String> names = new ArrayList<>();
        try (Stream<Path> files = Files.list(Path.of("..", "..", "tests", "golden"))) {
            files.map(p -> p.getFileName().toString())
                    .filter(n -> n.matches("s\\d\\d_.*\\.json"))
                    .sorted()
                    .forEach(names::add);
        }
        assertTrue(names.size() >= 11, "expected the 11 golden scenarios, found " + names);
        return names.stream();
    }

    private static Set<String> scope() throws IOException {
        try (InputStream in = GoldenVectorTest.class.getResourceAsStream("/golden-scope.txt")) {
            assertNotNull(in, "golden-scope.txt missing");
            Set<String> names = new HashSet<>();
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                String s = line.strip();
                if (!s.isEmpty() && !s.startsWith("#")) {
                    names.add(s);
                }
            }
            return names;
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void scenarioReproducesTheGoldenVectorsWhateverTheArrivalOrder(String file) throws Exception {
        JsonNode doc = JSON.readTree(Path.of("..", "..", "tests", "golden", file).toFile());
        long todo = countTodo(doc.get("expected"));
        assumeTrue(todo == 0, file + ": " + todo + " expected value(s) are still TODO(human)");
        Set<String> scope = scope();
        boolean all = scope.contains("ALL");

        List<CanonicalTx> txs = new ArrayList<>();
        for (JsonNode t : doc.get("transactions")) {
            txs.add(tx(t));
        }

        Map<String, Double[]> firstRun = null;
        for (long seed : SEEDS) {
            Map<String, Double[]> partials = run(txs, seed);
            if (firstRun == null) {
                firstRun = partials;
                compareToExpected(doc.get("expected"), txs, partials, scope, all);
            } else {
                assertEquals(firstRun.keySet(), partials.keySet(), "seed " + seed + " produced other partials");
                for (String key : firstRun.keySet()) {
                    assertEquals(Arrays.asList(firstRun.get(key)), Arrays.asList(partials.get(key)), "seed " + seed + " " + key);
                }
            }
        }
    }

    /** Feed all legs, shuffled, to one harness keyed by account; return partials keyed "txId/role". */
    private static Map<String, Double[]> run(List<CanonicalTx> txs, long seed) throws Exception {
        List<Leg> legs = new ArrayList<>();
        for (CanonicalTx tx : txs) {
            legs.add(LegSplitter.leg(tx, FeatureLayout.OUT));
            legs.add(LegSplitter.leg(tx, FeatureLayout.IN));
        }
        Collections.shuffle(legs, new Random(seed));
        AccountFeatureFunction fn = new AccountFeatureFunction();
        try (KeyedOneInputStreamOperatorTestHarness<String, Leg, Partial> harness =
                ProcessFunctionTestHarnesses.forKeyedProcessFunction(fn, l -> l.accountKey, Types.STRING)) {
            harness.open();
            for (Leg leg : legs) {
                harness.processElement(leg, leg.eventTsMs);
            }
            harness.processWatermark(Long.MAX_VALUE);
            Map<String, Double[]> out = new TreeMap<>();
            for (Partial p : harness.extractOutputValues()) {
                assertTrue(out.put(p.txId + "/" + p.role, p.values) == null, "duplicate partial " + p.txId + "/" + p.role);
            }
            assertEquals(0, fn.lateLegs(), "no leg may be late when the watermark is advanced once at the end");
            return out;
        }
    }

    private static void compareToExpected(
            JsonNode expected, List<CanonicalTx> txs, Map<String, Double[]> partials, Set<String> scope, boolean all) {
        Map<Long, CanonicalTx> byId = new TreeMap<>();
        txs.forEach(t -> byId.put(t.getTxId(), t));
        for (Iterator<Map.Entry<String, JsonNode>> it = expected.fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> entry = it.next();
            long txId = Long.parseLong(entry.getKey());
            CanonicalTx tx = byId.get(txId);
            assertNotNull(tx, "expected values for unknown tx " + txId);
            double[] txFeatures = FeatureMath.txFeatures(
                    tx.getEventTsMs(), tx.getAmountPaidUsdCents(), tx.getPaymentCurrency(),
                    tx.getReceivingCurrency(), tx.getPaymentFormat(), tx.getSenderKey(), tx.getReceiverKey());
            for (Iterator<Map.Entry<String, JsonNode>> f = entry.getValue().fields(); f.hasNext(); ) {
                Map.Entry<String, JsonNode> feature = f.next();
                String name = feature.getKey();
                int vectorIndex = FeatureNames.indexOf(name);
                if (vectorIndex < FeatureLayout.TX_COUNT) {
                    assertValue(feature.getValue(), txFeatures[vectorIndex], "tx " + txId + " " + name);
                    continue;
                }
                if (!all && !scope.contains(name)) {
                    continue;
                }
                int role = name.startsWith("s_") ? FeatureLayout.OUT : FeatureLayout.IN;
                int slot = FeatureLayout.slotOf(role, name);
                assertTrue(slot >= 0, name + " is not in the partial of role " + role);
                Double[] values = partials.get(txId + "/" + role);
                assertNotNull(values, "no partial for tx " + txId + " role " + role);
                assertValue(feature.getValue(), values[slot], "tx " + txId + " " + name);
            }
        }
    }

    private static void assertValue(JsonNode expected, Double actual, String what) {
        if (expected.isNull()) {
            assertEquals(null, actual, what);
            return;
        }
        assertNotNull(actual, what + ": expected " + expected + " but the feature is null");
        assertEquals(
                Double.doubleToLongBits(expected.asDouble()), Double.doubleToLongBits(actual), what + ": expected " + expected + " got " + actual);
    }

    private static long countTodo(JsonNode node) {
        if (node.isTextual()) {
            return node.asText().equals("TODO(human)") ? 1 : 0;
        }
        long n = 0;
        for (JsonNode child : node) {
            n += countTodo(child);
        }
        return n;
    }

    private static CanonicalTx tx(JsonNode t) {
        CanonicalTx base = TestData.tx(
                t.get("tx_id").asLong(), t.get("event_ts_ms").asLong(), t.get("sender_key").asText(),
                t.get("receiver_key").asText(), t.get("amount_paid_usd_cents").asLong(),
                t.get("amount_received_usd_cents").asLong());
        return CanonicalTx.newBuilder(base)
                .setPaymentCurrency(t.get("payment_currency").asText())
                .setReceivingCurrency(t.get("receiving_currency").asText())
                .setPaymentFormat(t.get("payment_format").asText())
                .build();
    }
}
