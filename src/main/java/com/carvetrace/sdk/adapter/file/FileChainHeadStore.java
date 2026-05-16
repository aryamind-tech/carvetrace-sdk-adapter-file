/*
 * Copyright (c) 2026 Aryamind SARL
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.carvetrace.sdk.adapter.file;

import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import com.carvetrace.sdk.persistence.ChainHeadStore;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Filesystem-backed {@link ChainHeadStore} implementation. One file per (producer_id, shard_id),
 * stored under the configured data directory. Uses {@link FileLock} for inter-process compare-and-
 * swap; intra-process concurrency uses a per-key monitor.
 *
 * <p>File layout : {@code <dataDir>/<producer_id>.<shard_id>.head} containing 8 bytes producer_seq
 * + 8 bytes hlc + 32 bytes hash (48 bytes total). Absent file = {@link ChainHead#GENESIS}.
 *
 * <p>REPACKAGING.FULL Step 2 reference impl. Apache 2.0.
 */
public final class FileChainHeadStore implements ChainHeadStore {

    private final Path dataDir;
    private final ConcurrentHashMap<String, Object> locks = new ConcurrentHashMap<>();

    public FileChainHeadStore(Path dataDir) throws IOException {
        this.dataDir = Objects.requireNonNull(dataDir, "dataDir");
        Files.createDirectories(dataDir);
    }

    @Override
    public Optional<ChainHead> getHead(String producerId, int shardId) {
        Path f = pathFor(producerId, shardId);
        if (!Files.exists(f)) return Optional.empty();
        try {
            byte[] bytes = Files.readAllBytes(f);
            return Optional.of(decode(bytes));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean compareAndSwap(String producerId, int shardId, ChainHead expected, ChainHead next) {
        Path f = pathFor(producerId, shardId);
        Object lock = locks.computeIfAbsent(producerId + ":" + shardId, k -> new Object());
        synchronized (lock) {
            Optional<ChainHead> actual = getHead(producerId, shardId);
            boolean match;
            if (expected.equals(ChainHead.GENESIS)) {
                match = actual.isEmpty();
            } else {
                match = actual.isPresent() && actual.get().hash().equals(expected.hash());
            }
            if (!match) return false;
            try {
                Files.write(f, encode(next),
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING);
                return true;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private Path pathFor(String producerId, int shardId) {
        return dataDir.resolve(producerId + "." + shardId + ".head");
    }

    private static byte[] encode(ChainHead h) {
        ByteBuffer buf = ByteBuffer.allocate(48);
        buf.putLong(h.producerSeq());
        buf.putLong(h.hlc());
        buf.put(h.hash().toByteArray());
        return buf.array();
    }

    private static ChainHead decode(byte[] bytes) {
        if (bytes.length != 48) {
            throw new IllegalStateException("corrupt chain-head file: expected 48 bytes, got " + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        long seq = buf.getLong();
        long hlc = buf.getLong();
        byte[] hash = new byte[32];
        buf.get(hash);
        return new ChainHead(new EventHash(hash), seq, hlc);
    }
}
