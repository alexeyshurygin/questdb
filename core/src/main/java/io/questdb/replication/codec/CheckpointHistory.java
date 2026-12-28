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


package io.questdb.replication.codec;

import org.jetbrains.annotations.NotNull;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The checkpoint history of one instance: for each checkpoint it took, when, and the sequencer
 * transaction every replicated table had then. A node restored from such a checkpoint needs from the
 * object store only the transactions after those, which is what lets the WAL cleaner delete older
 * ones. A table directory can hold one history after another, each numbered from 1, so a record also
 * names the history by the create timestamp of its sequencer. Serialized as UTF-8 text:
 * <pre>
 * qdb-checkpoint-history 2
 * checkpoint &lt;timestamp micros&gt; &lt;table count&gt;
 * t &lt;table dir name, percent-encoded&gt; &lt;seq txn&gt; &lt;create timestamp&gt;
 * ...
 * end
 * </pre>
 * Version 1 has no create timestamp. Its records decode with timestamp 0, as does a record whose
 * sequencer log could not be read: it says nothing about any history, see {@link Checkpoint#getSeqTxn}.
 */
public final class CheckpointHistory {
    public static final int FORMAT_VERSION = 2;
    private static final String HEADER = "qdb-checkpoint-history";
    private final List<Checkpoint> checkpoints = new ArrayList<>();

    public static @NotNull CheckpointHistory decode(byte @NotNull [] data, int offset, int length) {
        final CheckpointHistory h = new CheckpointHistory();
        final String[] lines = new String(data, offset, length, StandardCharsets.UTF_8).split("\n", -1);
        final boolean isVersion1 = (HEADER + " 1").equals(lines[0]);
        if (lines.length < 2 || !isVersion1 && !(HEADER + ' ' + FORMAT_VERSION).equals(lines[0])) {
            throw new ReplicationIndex.IndexFormatException("not a checkpoint history");
        }
        Checkpoint current = null;
        int expected = 0;
        boolean isEnd = false;
        for (int i = 1; i < lines.length; i++) {
            final String line = lines[i];
            if (line.isEmpty()) {
                continue;
            }
            if (isEnd) {
                throw corrupt(i + 1, "content after end");
            }
            final String[] f = line.split(" ", -1);
            switch (f[0]) {
                case "checkpoint" -> {
                    if (current != null && expected != 0) {
                        throw corrupt(i + 1, "checkpoint lacks tables");
                    }
                    if (f.length != 3) {
                        throw corrupt(i + 1, "expected 3 fields");
                    }
                    current = new Checkpoint(parseLong(f[1], i + 1));
                    expected = (int) parseLong(f[2], i + 1);
                    if (expected < 0) {
                        throw corrupt(i + 1, "negative table count");
                    }
                    h.checkpoints.add(current);
                }
                case "t" -> {
                    if (current == null || expected == 0 || f.length != (isVersion1 ? 3 : 4)) {
                        throw corrupt(i + 1, "unexpected table record");
                    }
                    current.addTable(ReplicationIndex.unescape(f[1], i + 1), isVersion1 ? 0 : parseLong(f[3], i + 1), parseLong(f[2], i + 1));
                    expected--;
                }
                case "end" -> {
                    if (expected != 0) {
                        throw corrupt(i + 1, "checkpoint lacks tables");
                    }
                    isEnd = true;
                }
                default -> throw corrupt(i + 1, "unknown record");
            }
        }
        if (!isEnd) {
            throw new ReplicationIndex.IndexFormatException("checkpoint history is incomplete");
        }
        return h;
    }

    public void add(@NotNull Checkpoint checkpoint) {
        checkpoints.add(checkpoint);
    }

    public byte @NotNull [] encode() {
        final StringBuilder b = new StringBuilder(64 + checkpoints.size() * 64);
        b.append(HEADER).append(' ').append(FORMAT_VERSION).append('\n');
        for (Checkpoint c : checkpoints) {
            b.append("checkpoint ").append(c.timestamp).append(' ').append(c.tables.size()).append('\n');
            for (Map.Entry<String, TableState> e : c.tables.entrySet()) {
                b.append("t ").append(ReplicationIndex.escape(e.getKey())).append(' ').append(e.getValue().seqTxn)
                        .append(' ').append(e.getValue().createTimestamp).append('\n');
            }
        }
        b.append("end\n");
        return b.toString().getBytes(StandardCharsets.UTF_8);
    }

    public @NotNull List<Checkpoint> getCheckpoints() {
        return checkpoints;
    }

    /**
     * Keeps the newest {@code count} checkpoints.
     */
    public void keepLatest(int count) {
        while (checkpoints.size() > count) {
            checkpoints.remove(0);
        }
    }

    private static ReplicationIndex.IndexFormatException corrupt(int lineNo, String what) {
        return new ReplicationIndex.IndexFormatException("corrupt checkpoint history [line=" + lineNo + ", error=" + what + ']');
    }

    private static long parseLong(String s, int lineNo) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw corrupt(lineNo, "invalid number");
        }
    }

    public static final class Checkpoint {
        private final LinkedHashMap<String, TableState> tables = new LinkedHashMap<>();
        private final long timestamp;

        public Checkpoint(long timestamp) {
            this.timestamp = timestamp;
        }

        /**
         * @param createTimestamp when the table's sequencer was created, 0 when that is not known
         */
        public void addTable(@NotNull String tableDir, long createTimestamp, long seqTxn) {
            tables.put(tableDir, new TableState(createTimestamp, seqTxn));
        }

        /**
         * The sequencer transaction that the table history had at the checkpoint, -1 when the checkpoint
         * does not hold it: the table was not part of it, had another history then, or the record does
         * not name the history.
         */
        public long getSeqTxn(@NotNull String tableDir, long createTimestamp) {
            final TableState state = tables.get(tableDir);
            return state == null || createTimestamp == 0 || state.createTimestamp != createTimestamp ? -1 : state.seqTxn;
        }

        public int getTableCount() {
            return tables.size();
        }

        public long getTimestamp() {
            return timestamp;
        }
    }

    private record TableState(long createTimestamp, long seqTxn) {
    }
}
