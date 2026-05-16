/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.file;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileChainHeadStoreTest {

    @Test
    void initial_state_empty(@TempDir Path tmp) throws IOException {
        FileChainHeadStore s = new FileChainHeadStore(tmp);
        assertEquals(Optional.empty(), s.getHead("p", 0));
    }

    @Test
    void first_cas_from_genesis(@TempDir Path tmp) throws IOException {
        FileChainHeadStore s = new FileChainHeadStore(tmp);
        byte[] h = new byte[32]; h[0] = 1;
        ChainHead next = new ChainHead(new EventHash(h), 0, 99L);
        assertTrue(s.compareAndSwap("p", 0, ChainHead.GENESIS, next));
        assertEquals(Optional.of(next), s.getHead("p", 0));
    }

    @Test
    void chain_extension(@TempDir Path tmp) throws IOException {
        FileChainHeadStore s = new FileChainHeadStore(tmp);
        byte[] h1 = new byte[32]; h1[0] = 1;
        byte[] h2 = new byte[32]; h2[0] = 2;
        ChainHead a = new ChainHead(new EventHash(h1), 0, 1L);
        ChainHead b = new ChainHead(new EventHash(h2), 1, 2L);
        assertTrue(s.compareAndSwap("p", 0, ChainHead.GENESIS, a));
        assertTrue(s.compareAndSwap("p", 0, a, b));
        assertEquals(Optional.of(b), s.getHead("p", 0));
    }

    @Test
    void stale_cas_fails(@TempDir Path tmp) throws IOException {
        FileChainHeadStore s = new FileChainHeadStore(tmp);
        byte[] h1 = new byte[32]; h1[0] = 1;
        byte[] h2 = new byte[32]; h2[0] = 2;
        ChainHead a = new ChainHead(new EventHash(h1), 0, 1L);
        ChainHead b = new ChainHead(new EventHash(h2), 1, 2L);
        s.compareAndSwap("p", 0, ChainHead.GENESIS, a);
        // Try same first-CAS again — should fail
        assertFalse(s.compareAndSwap("p", 0, ChainHead.GENESIS, b));
        assertEquals(Optional.of(a), s.getHead("p", 0));
    }

    @Test
    void persists_across_instances(@TempDir Path tmp) throws IOException {
        byte[] h = new byte[32]; h[0] = 5;
        ChainHead head = new ChainHead(new EventHash(h), 42, 1234L);
        {
            FileChainHeadStore s = new FileChainHeadStore(tmp);
            s.compareAndSwap("p", 0, ChainHead.GENESIS, head);
        }
        {
            FileChainHeadStore s = new FileChainHeadStore(tmp);
            assertEquals(Optional.of(head), s.getHead("p", 0));
        }
    }

    @Test
    void multiple_producers_isolated(@TempDir Path tmp) throws IOException {
        FileChainHeadStore s = new FileChainHeadStore(tmp);
        byte[] h1 = new byte[32]; h1[0] = 1;
        byte[] h2 = new byte[32]; h2[0] = 2;
        ChainHead a = new ChainHead(new EventHash(h1), 0, 100L);
        ChainHead b = new ChainHead(new EventHash(h2), 0, 200L);
        s.compareAndSwap("payments", 0, ChainHead.GENESIS, a);
        s.compareAndSwap("audits", 0, ChainHead.GENESIS, b);
        assertEquals(Optional.of(a), s.getHead("payments", 0));
        assertEquals(Optional.of(b), s.getHead("audits", 0));
    }
}
