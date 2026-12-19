package com.dch.tutorial.beam.policy;

import org.apache.beam.sdk.io.FileBasedSink;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.ResolveOptions;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatePartitionedFileNamingPolicyTest {

    private static final FileBasedSink.OutputFileHints HINTS = new FileBasedSink.OutputFileHints() {
        @Override
        public String getMimeType() {
            return "application/json";
        }

        @Override
        public String getSuggestedFilenameSuffix() {
            return "";
        }
    };

    private String path(String outputDirectory, IntervalWindow window) {
        ResourceId resource = FileSystems.matchNewResource(outputDirectory, outputDirectory.endsWith("/"));
        return DatePartitionedFileNamingPolicy.withNaming(resource)
                .windowedFilename(0, 1, window, PaneInfo.NO_FIRING, HINTS).toString();
    }

    private IntervalWindow window(String start) {
        return new IntervalWindow(Instant.parse(start), Duration.standardMinutes(5));
    }

    @Test
    void windowsShorterThanAnHourInTheSameHourGetDistinctPaths() {
        Set<String> paths = new HashSet<>();
        for (String start : new String[]{"2026-12-19T10:00:00Z", "2026-12-19T10:05:00Z",
                "2026-12-19T10:10:00Z", "2026-12-19T10:15:00Z"}) {
            paths.add(path("/tmp/out/", window(start)));
        }
        assertEquals(4, paths.size());
    }

    @Test
    void trailingSlashStaysInsideTheOutputDirectory() {
        String path = path("/tmp/out/", window("2026-12-19T10:00:00Z"));
        assertTrue(path.startsWith("/tmp/out/date_partition="), path);
        assertTrue(path.contains("/hour_partition="), path);
    }

    @Test
    void withoutTrailingSlashStaysInsideTheOutputDirectory() {
        String path = path("/tmp/out", window("2026-12-19T10:00:00Z"));
        assertTrue(path.startsWith("/tmp/out/date_partition="), path);
    }
}
