package com.dch.tutorial.beam.policy;

import org.apache.beam.sdk.io.kafka.KafkaRecord;
import org.apache.beam.sdk.io.kafka.KafkaTimestampType;
import org.apache.beam.sdk.values.KV;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.joda.time.Instant;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

class EventTimePolicyTest {

    private static final Instant START = new Instant(1_000L);

    private static KafkaRecord<String, String> record(String value) {
        return new KafkaRecord<>("topic", 0, 0L, 0L, KafkaTimestampType.CREATE_TIME, new RecordHeaders(),
                KV.of("key", value));
    }

    private Instant timestampOf(String value) {
        return EventTimePolicy.withEventTime(Optional.of(START)).getTimestampForRecord(null, record(value));
    }

    @Test
    void tombstoneWithoutValueKeepsWatermark() {
        assertEquals(START, timestampOf(null));
        assertEquals(START, timestampOf(""));
    }

    @Test
    void tombstoneWithNullPayloadKeepsWatermark() {
        assertEquals(START, timestampOf("{\"schema\":null,\"payload\":null}"));
    }

    @Test
    void deleteUsesBeforeImage() {
        assertEquals(new Instant(5_000L), timestampOf(
                "{\"schema\":{},\"payload\":{\"before\":{\"updated_at\":5000},\"after\":null,\"op\":\"d\",\"ts_ms\":9}}"));
    }
}
