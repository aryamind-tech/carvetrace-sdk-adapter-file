/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.file;

import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.sdk.adapter.EventSink;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;

/**
 * Filesystem {@link EventSink} for CarveTrace : appends each event's bytes to a single
 * directory-scoped log file. REPACKAGING.FULL Step 12 reference impl. Apache 2.0.
 */
public final class FilesystemCarvePackagerWriter implements EventSink {

    private final Path dataDir;
    private final String sinkId;
    private OutputStream stream;

    public FilesystemCarvePackagerWriter(Path dataDir) throws IOException {
        this.dataDir = Objects.requireNonNull(dataDir, "dataDir");
        Files.createDirectories(dataDir);
        this.sinkId = "file://" + dataDir.toAbsolutePath();
        this.stream = Files.newOutputStream(
                dataDir.resolve("events.ctp"),
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    @Override public String sinkId() { return sinkId; }

    @Override public void write(CarveEvent event) {
        try {
            byte[] payload = event.payload();
            // 4-byte length prefix + payload, ECDSA sig follows in chain header (file-format v0)
            stream.write(intToBytes(payload.length));
            stream.write(payload);
            stream.write(event.producerSignature());
            stream.flush();
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    @Override public void flush() {
        try { stream.flush(); } catch (IOException e) { throw new java.io.UncheckedIOException(e); }
    }

    @Override public void close() {
        try { stream.close(); } catch (IOException ignored) { /* idempotent */ }
    }

    private static byte[] intToBytes(int v) {
        return new byte[] {
                (byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v
        };
    }
}
