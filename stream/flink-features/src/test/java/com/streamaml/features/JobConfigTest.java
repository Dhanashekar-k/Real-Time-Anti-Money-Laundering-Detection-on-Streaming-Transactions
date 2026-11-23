package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class JobConfigTest {

    private static final String[] MIN = {"--bootstrap", "redpanda:9092", "--registry", "http://redpanda:8081", "--run-id", "r1"};

    private static String[] with(String... extra) {
        String[] all = new String[MIN.length + extra.length];
        System.arraycopy(MIN, 0, all, 0, MIN.length);
        System.arraycopy(extra, 0, all, MIN.length, extra.length);
        return all;
    }

    @Test
    void defaultsAreTheDocumentedOnes() {
        JobConfig c = JobConfig.parse(MIN);
        assertEquals(120_000, c.oooMs); // the manual's starting OOO of 2 minutes (event time)
        assertEquals(0, c.idlenessMs); // off unless asked
        assertFalse(c.bounded);
        assertTrue(c.exactlyOnce());
        assertEquals(5000, c.checkpointMs);
        assertEquals(4, c.parallelism);
        assertEquals("tx.canonical", c.canonicalTopic());
    }

    @Test
    void aTopicPrefixPrefixesEveryTopic() {
        JobConfig c = JobConfig.parse(with("--topic-prefix", "it1."));
        assertEquals("it1.tx.canonical", c.canonicalTopic());
        assertEquals("it1.tx.features", c.featuresTopic());
        assertEquals("it1.tx.late", c.lateTopic());
    }

    @Test
    void outputsCanGoToTheirOwnPrefixWhileTheInputStaysShared() {
        // The restart test reads one filled input topic several times and needs a fresh output per run.
        JobConfig c = JobConfig.parse(with("--topic-prefix", "rs.", "--output-prefix", "rs.run3."));
        assertEquals("rs.tx.canonical", c.canonicalTopic());
        assertEquals("rs.run3.tx.features", c.featuresTopic());
        assertEquals("rs.run3.tx.late", c.lateTopic());
    }

    @Test
    void theOutputPrefixDefaultsToTheTopicPrefix() {
        JobConfig c = JobConfig.parse(with("--topic-prefix", "it1."));
        assertEquals(c.topicPrefix, c.outputPrefix);
    }

    @Test
    void correctnessRunSettings() {
        JobConfig c = JobConfig.parse(with("--bounded", "true", "--idleness-ms", "0", "--mode", "alo"));
        assertTrue(c.bounded);
        assertEquals(0, c.idlenessMs);
        assertFalse(c.exactlyOnce());
    }

    @Test
    void badInputIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> JobConfig.parse(new String[] {"--registry", "x", "--run-id", "r"}));
        assertThrows(IllegalArgumentException.class, () -> JobConfig.parse(with("--nonsense", "1")));
        assertThrows(IllegalArgumentException.class, () -> JobConfig.parse(with("--mode", "maybe")));
        assertThrows(IllegalArgumentException.class, () -> JobConfig.parse(with("--ooo-ms", "-1")));
        assertThrows(IllegalArgumentException.class, () -> JobConfig.parse(with("--checkpoint-ms", "0")));
        assertThrows(IllegalArgumentException.class, () -> JobConfig.parse(with("--bounded")));
    }
}
