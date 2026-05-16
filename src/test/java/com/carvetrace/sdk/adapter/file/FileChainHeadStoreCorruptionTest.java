/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.file;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileChainHeadStoreCorruptionTest {

    @Test
    void short_file_detected_as_corrupt(@TempDir Path tmp) throws IOException {
        FileChainHeadStore s = new FileChainHeadStore(tmp);
        Path corruptFile = tmp.resolve("payments.0.head");
        Files.write(corruptFile, new byte[10]);  // not 48 bytes
        assertThrows(IllegalStateException.class, () -> s.getHead("payments", 0));
    }

    @Test
    void empty_dir_yields_genesis(@TempDir Path tmp) throws IOException {
        FileChainHeadStore s = new FileChainHeadStore(tmp);
        assertEquals(java.util.Optional.empty(), s.getHead("never-written", 0));
    }

    @Test
    void cas_succeeds_after_initial_write_persistent(@TempDir Path tmp) throws IOException {
        byte[] h1 = new byte[32]; h1[0] = 1;
        ChainHead first = new ChainHead(new EventHash(h1), 0, 1L);
        FileChainHeadStore s1 = new FileChainHeadStore(tmp);
        assertTrue(s1.compareAndSwap("p", 0, ChainHead.GENESIS, first));
        // New instance reads persisted head
        FileChainHeadStore s2 = new FileChainHeadStore(tmp);
        assertEquals(java.util.Optional.of(first), s2.getHead("p", 0));
    }
}
