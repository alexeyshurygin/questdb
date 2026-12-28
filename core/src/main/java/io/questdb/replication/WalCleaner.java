/*******************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/


package io.questdb.replication;

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.replication.codec.CheckpointHistory;
import io.questdb.replication.codec.IndexTable;
import io.questdb.replication.codec.NativeBuffer;
import io.questdb.replication.codec.TxnPart;
import io.questdb.replication.codec.TxnRecord;
import io.questdb.replication.store.ObjectStore;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/**
 * The primary's WAL cleaner: works out which objects no node can need any more and which index
 * changes must be committed before they go. A table's objects up to a cutoff go once every
 * instance that recorded at least {@code replication.primary.cleaner.backup.window.count} checkpoints
 * would, restored from any of its newest that many, resume past the cutoff. A dropped table's
 * objects go after {@code replication.primary.cleaner.dropped.table.cooloff}. Parts are deleted
 * whole; the table's first transaction in the index moves past them first, so a replica never reads
 * a part that is about to disappear. The last part before that first transaction stays until the next
 * time: a node whose log ends right there compares its last transaction with the record in it, see
 * {@link TableReplayer}.
 */
public class WalCleaner {
    private static final Log LOG = LogFactory.getLog(WalCleaner.class);
    private final ReplicationConfiguration config;
    private final ObjectStore store;

    public WalCleaner(@NotNull ReplicationConfiguration config, @NotNull ObjectStore store) {
        this.config = config;
        this.store = store;
    }

    /**
     * The last transaction of the table's history that none of the checkpoints needs from the store. A
     * checkpoint that does not hold this very history needs all of it, whatever other history the
     * directory had then: the cutoff is 0.
     */
    public static long getCutoff(@NotNull List<CheckpointHistory.Checkpoint> checkpoints, @NotNull IndexTable entry) {
        long cutoff = checkpoints.isEmpty() ? 0 : Long.MAX_VALUE;
        for (CheckpointHistory.Checkpoint c : checkpoints) {
            cutoff = Math.min(cutoff, Math.max(0, c.getSeqTxn(entry.getDirName(), entry.getCreateTimestamp())));
        }
        return cutoff;
    }

    /**
     * The checkpoints a node may still be restored from: the newest ones of every instance that recorded
     * at least as many as the backup window has. Empty when no instance did yet.
     */
    public @NotNull List<CheckpointHistory.Checkpoint> loadKeptCheckpoints(@NotNull ReplicationWorker worker) {
        final List<String> keys = new ArrayList<>();
        store.list(StoreKeys.CHECKPOINTS_PREFIX, null, (key, size) -> {
            keys.add(key);
            return true;
        });
        final int window = config.getCleanerBackupWindowCount();
        final List<CheckpointHistory.Checkpoint> kept = new ArrayList<>();
        final NativeBuffer buf = worker.getBuffer();
        for (String key : keys) {
            if (!worker.getIo().get(key, buf)) {
                continue;
            }
            final byte[] text = new byte[(int) buf.size()];
            Unsafe.copyMemory(null, buf.ptr(), text, Unsafe.BYTE_OFFSET, text.length);
            final CheckpointHistory history;
            try {
                history = CheckpointHistory.decode(text, 0, text.length);
            } catch (RuntimeException e) {
                LOG.error().$("ignoring an unreadable checkpoint history [key=").$(key).$(", error=").$safe(e.getMessage()).I$();
                continue;
            }
            final List<CheckpointHistory.Checkpoint> all = history.getCheckpoints();
            if (all.size() >= window) {
                kept.addAll(all.subList(all.size() - window, all.size()));
            }
        }
        return kept;
    }

    /**
     * Plans the deletion of a table's transactions up to the last part that ends at or before
     * {@code cutoff}: their WAL deltas, and every transaction log part but that last one.
     *
     * @return the keys to delete and the table's new first transaction, or null when nothing goes
     */
    public @Nullable TablePlan planTable(@NotNull IndexTable entry, long cutoff, @NotNull ReplicationWorker worker) {
        final int p = entry.getPartTxnCount();
        final long lastDeletable = Math.min(cutoff, entry.getLastTxn()) / p - 1;
        final long firstPart = IndexTable.partOf(entry.getFirstTxn(), p);
        if (lastDeletable < firstPart || entry.getLastTxn() < entry.getFirstTxn()) {
            return null;
        }
        final String tableKey = entry.getKey();
        final HashSet<String> deltas = new HashSet<>();
        for (long part = firstPart; part <= lastDeletable; part++) {
            collectDeltas(entry, part, worker, deltas);
        }
        // a delta can also serve the first transactions of the next part
        final long nextPart = lastDeletable + 1;
        if (nextPart * p + 1 <= entry.getLastTxn()) {
            final HashSet<String> kept = new HashSet<>();
            collectDeltas(entry, nextPart, worker, kept);
            deltas.removeAll(kept);
        }
        final TablePlan plan = new TablePlan((lastDeletable + 1) * p + 1);
        final String seqPrefix = StoreKeys.tablePrefix(tableKey) + "seq/";
        store.list(seqPrefix, null, (key, size) -> {
            final long part = parsePart(key.substring(seqPrefix.length()));
            if (part >= 0 && part < lastDeletable) {
                plan.keys.add(key);
            }
            return true;
        });
        plan.keys.addAll(deltas);
        return plan;
    }

    /**
     * Every object of a dropped table.
     */
    public List<String> planDroppedTable(@NotNull IndexTable entry) {
        final List<String> keys = new ArrayList<>();
        store.list(StoreKeys.tablePrefix(entry.getKey()), null, (key, size) -> {
            keys.add(key);
            return true;
        });
        return keys;
    }

    private static long parsePart(String name) {
        final int dot = name.indexOf('.');
        if (dot < 1) {
            return -1;
        }
        try {
            return Long.parseLong(name.substring(0, dot));
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private void collectDeltas(IndexTable entry, long part, ReplicationWorker worker, HashSet<String> out) {
        final long epoch = entry.getAuthoritativeEpoch(part);
        final String key = StoreKeys.seqPart(entry.getKey(), part, epoch);
        final NativeBuffer buf = worker.getPartBuffer();
        if (epoch < 0 || !worker.getIo().get(key, buf)) {
            return;
        }
        final TxnPart txnPart = TxnPart.decode(buf.ptr(), buf.size());
        for (int i = 0, n = txnPart.getRecords().size(); i < n; i++) {
            final TxnRecord r = txnPart.getRecords().getQuick(i);
            if (r.isData() && r.getDeltaEpoch() >= 0) {
                out.add(StoreKeys.segmentDelta(entry.getKey(), r.getWalId(), r.getSegmentId(), r.getDeltaFirstSegmentTxn(),
                        r.getDeltaLastSegmentTxn(), r.getDeltaEpoch()));
            }
        }
    }

    public static final class TablePlan {
        private final List<String> keys = new ArrayList<>();
        private final long newFirstTxn;

        TablePlan(long newFirstTxn) {
            this.newFirstTxn = newFirstTxn;
        }

        public List<String> getKeys() {
            return keys;
        }

        public long getNewFirstTxn() {
            return newFirstTxn;
        }
    }
}
