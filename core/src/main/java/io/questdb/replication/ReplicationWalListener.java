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

import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.WalListener;
import org.jetbrains.annotations.NotNull;

/**
 * Feeds WAL events to the primary's uploader. Every callback runs on the committing thread, some
 * under the table's sequencer lock, so each one only records the event and wakes the uploader.
 */
public class ReplicationWalListener implements WalListener {
    private final Sink sink;
    private final String systemTablePrefix;

    /**
     * @param systemTablePrefix the engine's {@code cairo.system.table.prefix}, which tells node-local
     *                          system tables from replicated ones
     */
    public ReplicationWalListener(@NotNull Sink sink, @NotNull CharSequence systemTablePrefix) {
        this.sink = sink;
        this.systemTablePrefix = systemTablePrefix.toString();
    }

    @Override
    public void dataTxnCommitted(TableToken tableToken, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
        if (isReplicated(tableToken)) {
            sink.onCommit(tableToken, txn, false);
        }
    }

    @Override
    public void nonDataTxnCommitted(TableToken tableToken, long txn, long timestamp) {
        if (isReplicated(tableToken)) {
            sink.onCommit(tableToken, txn, true);
        }
    }

    @Override
    public void segmentClosed(TableToken tableToken, long txn, int walId, int segmentId) {
        if (isReplicated(tableToken)) {
            sink.onSegmentClosed(tableToken, walId, segmentId, txn);
        }
    }

    @Override
    public void tableCreated(TableToken tableToken, long timestamp) {
        if (isReplicated(tableToken)) {
            sink.onTableCreated(tableToken);
        }
    }

    @Override
    public void tableDropped(TableToken tableToken, long txn, long timestamp) {
        if (isReplicated(tableToken)) {
            sink.onCommit(tableToken, txn, true);
        }
    }

    @Override
    public void tableRenamed(TableToken tableToken, long txn, long timestamp, TableToken oldTableToken) {
        if (isReplicated(tableToken)) {
            sink.onCommit(tableToken, txn, true);
        }
    }

    /**
     * Nothing to do here: a failed apply suspends the table on this node only, and the transactions it
     * could not apply are already in the sequencer. The commit callbacks reported the data transactions
     * among them. The sequencer reports no structural change or rename of a suspended table, so the
     * replication service looks for those itself, with every keepalive.
     */
    @Override
    public void tableSuspendedOnApplyFailure(TableToken tableToken, ErrorTag errorTag, CharSequence errorMessage) {
    }

    @Override
    public void walClosed(TableToken tableToken, long txn, int walId) {
        if (isReplicated(tableToken)) {
            sink.onWalClosed(tableToken, walId, txn);
        }
    }

    private boolean isReplicated(TableToken tableToken) {
        return ReplicationWalDirectoryPolicy.isReplicated(tableToken, systemTablePrefix);
    }

    /**
     * Receives the events; implementations must not block or call into the sequencer.
     */
    public interface Sink {
        /**
         * @param isNonData a structural change, rename or drop, uploaded without waiting for the
         *                  throttle window unless {@code replication.primary.throttle.non.data} is set
         */
        void onCommit(TableToken token, long txn, boolean isNonData);

        /**
         * @param lastTxn the writer's last sequenced transaction at the close; every transaction of
         *                the segment is at or below it
         */
        void onSegmentClosed(TableToken token, int walId, int segmentId, long lastTxn);

        void onTableCreated(TableToken token);

        void onWalClosed(TableToken token, int walId, long lastTxn);
    }
}
