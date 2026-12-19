package com.dch.tutorial.beam.transform;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TombStoneRecordFilterTest {

    private final TombStoneRecordFilter filter = TombStoneRecordFilter.filter();

    @Test
    public void shouldSkipMessageWithoutValue() {
        Assertions.assertFalse(filter.apply(null));
        Assertions.assertFalse(filter.apply(""));
    }

    @Test
    public void shouldSkipNullSchemaAndPayload() {
        Assertions.assertFalse(filter.apply("{\"schema\":null,\"payload\":null}"));
    }

    @Test
    public void shouldKeepDelete() {
        Assertions.assertTrue(filter.apply(
                "{\"schema\":{\"type\":\"struct\"},\"payload\":{\"before\":{\"id\":1},\"after\":null,\"op\":\"d\"}}"));
    }
}
