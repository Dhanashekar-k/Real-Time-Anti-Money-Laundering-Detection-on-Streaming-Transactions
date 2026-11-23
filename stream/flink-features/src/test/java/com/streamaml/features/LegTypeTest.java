package com.streamaml.features;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.streamaml.avro.CanonicalTx;
import java.util.List;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.Test;

/**
 * Leg sits in keyed state (`pending`) and crosses the keyBy shuffle, so Flink must serialise it with
 * its POJO serializer, not fall back to Kryo (a generic type is slow and breaks state compatibility).
 * The originating CanonicalTx rides along as an Avro field.
 */
class LegTypeTest {

    private static Leg sample() {
        return LegSplitter.leg(TestData.tx(5, 1662033600000L, "070:S", "001:R", 1000, 900), FeatureLayout.IN);
    }

    @Test
    void legAndPartialAreFlinkPojosNotGenericTypes() {
        assertTrue(TypeInformation.of(Leg.class) instanceof PojoTypeInfo, "Leg would be serialised with Kryo");
        assertTrue(TypeInformation.of(Partial.class) instanceof PojoTypeInfo, "Partial would be serialised with Kryo");
        assertFalse(TypeInformation.of(Leg.class).createSerializer(new ExecutionConfig()).toString().contains("Kryo"));
    }

    @Test
    void aLegRoundTripsThroughItsSerializerWithItsTransaction() throws Exception {
        TypeSerializer<Leg> serializer = TypeInformation.of(Leg.class).createSerializer(new ExecutionConfig());
        Leg leg = sample();
        DataOutputSerializer out = new DataOutputSerializer(512);
        serializer.serialize(leg, out);
        Leg back = serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
        assertEquals(leg.txId, back.txId);
        assertEquals(leg.accountKey, back.accountKey);
        assertEquals(leg.direction, back.direction);
        assertEquals(leg.tx, back.tx);
    }

    @Test
    void copyIsDeepSoACheckpointCannotSeeALaterMutation() {
        TypeSerializer<Leg> serializer = TypeInformation.of(Leg.class).createSerializer(new ExecutionConfig());
        Leg leg = sample();
        Leg copy = serializer.copy(leg);
        assertNotSame(leg, copy);
        assertNotSame(leg.tx, copy.tx);
        assertEquals(leg.tx, copy.tx);
    }

    @Test
    void aListOfLegsRoundTripsLikeThePendingState() throws Exception {
        TypeSerializer<List<Leg>> serializer =
                org.apache.flink.api.common.typeinfo.Types.LIST(TypeInformation.of(Leg.class))
                        .createSerializer(new ExecutionConfig());
        DataOutputSerializer out = new DataOutputSerializer(1024);
        serializer.serialize(List.of(sample(), sample()), out);
        assertEquals(2, serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer())).size());
    }
}
