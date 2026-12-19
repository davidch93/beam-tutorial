package com.dch.tutorial.beam.transform;

import org.apache.beam.sdk.io.Compression;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatePartitionedFileNamingTest {

    private final DatePartitionedFileNaming naming = DatePartitionedFileNaming.withNaming();

    private String name(IntervalWindow window) {
        return naming.getFilename(window, PaneInfo.NO_FIRING, 1, 0, Compression.UNCOMPRESSED);
    }

    @Test
    void windowsShorterThanAnHourInTheSameHourGetDistinctNames() {
        Instant hour = Instant.parse("2026-12-19T10:00:00Z");
        Set<String> names = new HashSet<>();
        for (int i = 0; i < 4; i++) {
            Instant start = hour.plus(Duration.standardMinutes(5L * i));
            names.add(name(new IntervalWindow(start, Duration.standardMinutes(5))));
        }
        assertEquals(4, names.size());
    }

    @Test
    void keepsDateAndHourPartitionFolders() {
        String name = name(new IntervalWindow(Instant.parse("2026-12-19T10:05:00Z"), Duration.standardMinutes(5)));
        String folder = name.substring(0, name.lastIndexOf('/'));
        assertTrue(folder.matches("date_partition=\\d{4}-\\d{2}-\\d{2}/hour_partition=\\d{2}"), folder);
        assertTrue(name.endsWith(".parquet"));
    }
}
