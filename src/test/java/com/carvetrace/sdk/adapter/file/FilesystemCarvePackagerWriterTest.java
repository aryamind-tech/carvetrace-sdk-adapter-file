/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.file;

import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.event.EventHash;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FilesystemCarvePackagerWriterTest {

    private CarveEvent dummyEvent(byte[] payload, byte[] sig) {
        return new CarveEvent(
                new EventHash(new byte[32]),
                EventHash.GENESIS,
                1L,
                new byte[32],
                new byte[32],
                payload,
                sig,
                List.of());
    }

    @Test
    void writes_events_to_log_file(@TempDir Path tmp) throws IOException {
        try (FilesystemCarvePackagerWriter sink = new FilesystemCarvePackagerWriter(tmp)) {
            sink.write(dummyEvent("hello".getBytes(), new byte[]{1, 2, 3}));
            sink.write(dummyEvent("world".getBytes(), new byte[]{4, 5}));
            sink.flush();
        }
        Path log = tmp.resolve("events.ctp");
        assertTrue(Files.exists(log));
        assertTrue(Files.size(log) > 0);
    }

    @Test
    void sink_id_format(@TempDir Path tmp) throws IOException {
        try (FilesystemCarvePackagerWriter sink = new FilesystemCarvePackagerWriter(tmp)) {
            assertTrue(sink.sinkId().startsWith("file://"));
        }
    }

    @Test
    void close_is_idempotent(@TempDir Path tmp) throws IOException {
        FilesystemCarvePackagerWriter sink = new FilesystemCarvePackagerWriter(tmp);
        sink.close();
        sink.close();  // must not throw
    }

    @Test
    void creates_data_dir_if_missing(@TempDir Path tmp) throws IOException {
        Path nested = tmp.resolve("deep/nested/dir");
        try (FilesystemCarvePackagerWriter sink = new FilesystemCarvePackagerWriter(nested)) {
            assertTrue(Files.isDirectory(nested));
        }
    }
}
