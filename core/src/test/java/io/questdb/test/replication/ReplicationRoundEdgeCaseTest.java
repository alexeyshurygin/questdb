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


package io.questdb.test.replication;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.griffin.SqlException;
import io.questdb.replication.IndexClient;
import io.questdb.replication.ReplicatedCairoEngine;
import io.questdb.replication.ReplicatedCairoEngine.EngineRole;
import io.questdb.replication.ReplicationConfigurationImpl;
import io.questdb.replication.ReplicationRole;
import io.questdb.replication.ReplicationService;
import io.questdb.replication.StoreKeys;
import io.questdb.replication.TxnLogReader;
import io.questdb.replication.codec.CheckpointHistory;
import io.questdb.replication.codec.IndexTable;
import io.questdb.replication.codec.NativeBuffer;
import io.questdb.replication.codec.ObjectEnvelope;
import io.questdb.replication.codec.ReplicationIndex;
import io.questdb.replication.store.ByteSink;
import io.questdb.replication.store.ObjectStore;
import io.questdb.replication.store.ObjectStoreException;
import io.questdb.std.CharSequenceLongHashMap;
import io.questdb.std.FilesFacade;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * The rounds of the replication coordinator at their edges: a stop that arrives at each step of a
 * takeover, a lease that lapses and comes back, a shutdown drain that is deposed, refused, cut short
 * or outrun by a new table, a primary that is behind its own store, a replica round that fails in an
 * unforeseen way, and the WAL cleaner when its commit fails, a stop cuts it short or a rate paces it.
 * <p>
 * Each node is an engine and its replication service on a directory of its own, wired as ServerMain
 * wires them, and the nodes of a test share an in-memory object store. The store's fault hook stands
 * in for its failures; it tells the coordinator from the lease keeper by the names of their threads.
 */
public class ReplicationRoundEdgeCaseTest extends AbstractTest {
    private static final String COORDINATOR_THREAD = "qdb-replication";
    private static final long DATA_ID_HI = 0x5eed;
    private static final long DATA_ID_LO = 0xd1ce;
    private static final String FOREIGN_OWNER = "another-primary";
    private static final String LEASE_KEEPER_THREAD = "qdb-replication-lease";
    private static final String SEQUENCER_LOG = '/' + WalUtils.SEQ_DIR + '/' + WalUtils.TXNLOG_FILE_NAME;
    // the names of node-local tables start with it; null for the default
    private static String systemTablePrefix;

    @Test
    public void testCheckpointHistoryLeavesOutTablesWithoutATransaction() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            try (Node node = newNode("r", replicaConfig(), store)) {
                node.service.start();
                node.engine.execute("CREATE TABLE 'sys.a' (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String dir = node.engine.verifyTableName("sys.a").getDirName();
                final long createTimestamp;
                try (TxnLogReader reader = new TxnLogReader(TestFilesFacadeImpl.INSTANCE)) {
                    createTimestamp = reader.of(node.engine.getConfiguration().getDbRoot(), dir).getCreateTimestamp();
                }
                Assert.assertTrue(createTimestamp > 0);
                final CharSequenceLongHashMap tables = new CharSequenceLongHashMap();
                tables.put(dir, 5);
                // a table that is gone by now: the checkpoint cannot name the history it holds of it
                tables.put("gone~9", 7);
                // tables the checkpoint holds no transaction of
                tables.put("b~2", Numbers.LONG_NULL);
                tables.put("c~3", -1);
                node.service.onCheckpointReleased(1_000_000L, tables);
                final String key = StoreKeys.checkpointHistory(node.service.getInstanceId());
                TestUtils.assertEventually(() -> Assert.assertTrue(store.contains(key)), 30);
                final byte[] text = readObject(store, key);
                final CheckpointHistory history = CheckpointHistory.decode(text, 0, text.length);
                Assert.assertEquals(1, history.getCheckpoints().size());
                final CheckpointHistory.Checkpoint checkpoint = history.getCheckpoints().get(0);
                Assert.assertEquals(1_000_000L, checkpoint.getTimestamp());
                Assert.assertEquals(2, checkpoint.getTableCount());
                Assert.assertEquals(5, checkpoint.getSeqTxn(dir, createTimestamp));
                Assert.assertEquals(-1, checkpoint.getSeqTxn(dir, createTimestamp + 1));
                Assert.assertEquals(-1, checkpoint.getSeqTxn("gone~9", 0));
                TestUtils.assertContains(new String(text, StandardCharsets.UTF_8), "\nt gone~9 7 0\n");
            }
        });
    }

    @Test
    public void testCleanerCommitsItsPlanBeforeItDeletesAnything() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            // the dropped table the test watches, as "t/<key>/", and its name
            final AtomicReference<String> watchedPrefix = new AtomicReference<>();
            final AtomicReference<String> watchedTable = new AtomicReference<>();
            // the coordinator's index writes to refuse once the cleaner has planned the table's removal
            final AtomicInteger refusalsToMake = new AtomicInteger();
            final AtomicBoolean isRefusalFatal = new AtomicBoolean();
            final AtomicInteger retryableRefusals = new AtomicInteger();
            final AtomicInteger fatalRefusals = new AtomicInteger();
            final List<String> deletedWhileNamed = Collections.synchronizedList(new ArrayList<>());
            store.setFaultHook((op, key) -> {
                final String prefix = watchedPrefix.get();
                if (prefix == null) {
                    return;
                }
                final boolean isCoordinator = COORDINATOR_THREAD.equals(Thread.currentThread().getName());
                if (op.equals("list") && key.equals(prefix) && isCoordinator) {
                    // the cleaner lists a dropped table's objects right before it commits an index without it
                    refusalsToMake.set(isRefusalFatal.get() ? 1 : 2);
                } else if (op.equals("put") && key.equals(IndexClient.INDEX_KEY) && isCoordinator && refusalsToMake.getAndDecrement() > 0) {
                    if (isRefusalFatal.get()) {
                        fatalRefusals.incrementAndGet();
                        throw ObjectStoreException.fatal("injected index write refusal");
                    }
                    retryableRefusals.incrementAndGet();
                    throw ObjectStoreException.retryable("injected index write timeout", null);
                } else if (op.equals("delete") && key.startsWith(prefix) && entry(readIndex(store), watchedTable.get()) != null) {
                    deletedWhileNamed.add(key);
                }
            });
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerCheckpointSource(false)
                    .setCleanerDroppedTableCooloff(0);
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE keep (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int i = 1; i <= 4; i++) {
                    node.engine.execute("INSERT INTO keep VALUES ('2024-01-0" + i + "', " + i + ')');
                }
                awaitUploaded(node, store, "keep", 4);
                final String keepSeq = StoreKeys.tablePrefix(entry(readIndex(store), "keep").getKey()) + "seq/";
                Assert.assertEquals(2, countKeys(store, keepSeq));
                // a backup holds every transaction of the table; with checkpoints as the cleaner's source,
                // the cleaner would free all of its history
                putCheckpointHistory(store, checkpoint(entry(readIndex(store), "keep"), 4));

                // g0: the commit that removes the table from the index fails, and so does its retry in the
                // next run; g1: the commit fails with an error the cleaner does not expect
                final List<String> prefixes = new ArrayList<>();
                for (int round = 0; round < 2; round++) {
                    final String table = "g" + round;
                    node.engine.execute("CREATE TABLE " + table + " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    node.engine.execute("INSERT INTO " + table + " VALUES ('2024-01-01', 1)");
                    awaitUploaded(node, store, table, 1);
                    final String prefix = StoreKeys.tablePrefix(entry(readIndex(store), table).getKey());
                    prefixes.add(prefix);
                    Assert.assertTrue(countKeys(store, prefix) >= 3);
                    isRefusalFatal.set(round == 1);
                    watchedTable.set(table);
                    watchedPrefix.set(prefix);
                    node.engine.execute("DROP TABLE " + table);
                    TestUtils.assertEventually(() -> Assert.assertEquals(0, countKeys(store, prefix)), 30);
                    Assert.assertNull(entry(readIndex(store), table));
                    watchedPrefix.set(null);
                    // the pooled writers close their segments only now, after the cleaner forgot g0: the next
                    // upload round meets a closed segment of a table it no longer tracks
                    node.engine.releaseAllWalWriters();
                }
                // the cleaner retried the refused commits before any object went, and no object went while
                // an index in the store still named its table
                Assert.assertEquals(2, retryableRefusals.get());
                Assert.assertEquals(1, fatalRefusals.get());
                Assert.assertEquals("[]", deletedWhileNamed.toString());
                // the late segment closes brought neither table back
                node.engine.execute("INSERT INTO keep VALUES ('2024-01-05', 5)");
                awaitUploaded(node, store, "keep", 5);
                for (int i = 0, n = prefixes.size(); i < n; i++) {
                    Assert.assertEquals(0, countKeys(store, prefixes.get(i)));
                    Assert.assertNull(entry(readIndex(store), "g" + i));
                }
                // with checkpoints off as its source, the cleaner frees no history of a live table
                Assert.assertEquals(3, countKeys(store, keepSeq));
                Assert.assertEquals(1, entry(readIndex(store), "keep").getFirstTxn());
                Assert.assertEquals(EngineRole.PRIMARY, node.engine.getRole());
            }
        });
    }

    @Test
    public void testCleanerDeletesNothingUntilItsDeleteListIsStored() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> watchedPrefix = new AtomicReference<>();
            final AtomicInteger listWrites = new AtomicInteger();
            final AtomicBoolean isListStored = new AtomicBoolean();
            final List<String> deletedWithoutList = Collections.synchronizedList(new ArrayList<>());
            store.setFaultHook((op, key) -> {
                final String prefix = watchedPrefix.get();
                if (prefix == null) {
                    return;
                }
                if (op.equals("put") && key.startsWith(StoreKeys.DELETES_PREFIX)) {
                    // the store refuses the first delete list
                    if (listWrites.getAndIncrement() == 0) {
                        throw ObjectStoreException.fatal("injected delete list refusal");
                    }
                    isListStored.set(true);
                } else if (op.equals("delete") && key.startsWith(prefix) && !isListStored.get()) {
                    deletedWithoutList.add(key);
                }
            });
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerDroppedTableCooloff(0);
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE gone (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO gone VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "gone", 1);
                final String prefix = StoreKeys.tablePrefix(entry(readIndex(store), "gone").getKey());
                Assert.assertTrue(countKeys(store, prefix) >= 3);
                watchedPrefix.set(prefix);
                node.engine.execute("DROP TABLE gone");
                // the run whose list was refused deleted nothing; the next run stored the list, deleted the
                // objects and then the list
                TestUtils.assertEventually(() -> {
                    Assert.assertEquals(0, countKeys(store, prefix));
                    Assert.assertEquals(0, countKeys(store, StoreKeys.DELETES_PREFIX));
                }, 30);
                Assert.assertEquals(2, listWrites.get());
                Assert.assertEquals("[]", deletedWithoutList.toString());
                Assert.assertNull(entry(readIndex(store), "gone"));
                Assert.assertEquals(EngineRole.PRIMARY, node.engine.getRole());
            }
        });
    }

    @Test
    public void testCleanerFreesOnlyTheHistoryAKeptCheckpointCovers() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerBackupWindowCount(1);
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                final String[] tables = {"covered", "empty", "uncovered"};
                for (String table : tables) {
                    node.engine.execute("CREATE TABLE " + table + " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    for (int i = 1; i <= 5; i++) {
                        node.engine.execute("INSERT INTO " + table + " VALUES ('2024-01-0" + i + "', " + i + ')');
                    }
                    awaitUploaded(node, store, table, 5);
                }
                // transactions 1..5 of each table sit in three parts of two
                final ReplicationIndex uploaded = readIndex(store);
                for (String table : tables) {
                    Assert.assertEquals(3, countKeys(store, seqPrefix(uploaded, table)));
                }
                // a dropped table cools off for an hour, the default, before its objects go
                node.engine.execute("CREATE TABLE gone (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO gone VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "gone", 1);
                final String gonePrefix = StoreKeys.tablePrefix(entry(readIndex(store), "gone").getKey());
                node.engine.execute("DROP TABLE gone");
                TestUtils.assertEventually(() -> Assert.assertTrue(entry(readIndex(store), "gone").isDropped()), 30);
                final int goneObjects = countKeys(store, gonePrefix);
                // The only backup holds "covered" at transaction 5. When the backup ran, "empty" had no
                // transaction yet and "uncovered" did not exist.
                final CheckpointHistory.Checkpoint backup = checkpoint(entry(uploaded, "covered"), 5);
                backup.addTable(entry(uploaded, "empty").getDirName(), entry(uploaded, "empty").getCreateTimestamp(), 0);
                putCheckpointHistory(store, backup);

                // The backup holds transactions 1..4 of "covered". Its first part goes, and the second one stays
                // for the record of transaction 4.
                TestUtils.assertEventually(() -> Assert.assertEquals(2, countKeys(store, seqPrefix(uploaded, "covered"))), 30);
                final ReplicationIndex cleaned = readIndex(store);
                Assert.assertEquals(5, entry(cleaned, "covered").getFirstTxn());
                // a table the backup lacks, or holds with no transaction, keeps all of its history
                Assert.assertEquals(3, countKeys(store, seqPrefix(uploaded, "empty")));
                Assert.assertEquals(3, countKeys(store, seqPrefix(uploaded, "uncovered")));
                Assert.assertEquals(1, entry(cleaned, "empty").getFirstTxn());
                Assert.assertEquals(1, entry(cleaned, "uncovered").getFirstTxn());
                // the same runs left the dropped table alone: it is still cooling off
                Assert.assertTrue(entry(cleaned, "gone").isDropped());
                Assert.assertEquals(goneObjects, countKeys(store, gonePrefix));
            }
        });
    }

    @Test
    public void testCleanerKeepsAHistoryThatNoKeptCheckpointHolds() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicInteger cleanerRuns = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                if (op.equals("list") && key.equals(StoreKeys.CHECKPOINTS_PREFIX)) {
                    cleanerRuns.incrementAndGet();
                }
            });
            final java.util.function.Supplier<ReplicationConfigurationImpl> config = () -> primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerBackupWindowCount(1);
            final String dir;
            try (Node node = newNode("p", config.get(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                dir = createUploaded(node, store, "t");
                recordCheckpoint(node, store, dir, 500);
            }
            convertTable("p", "t", "BYPASS WAL");
            convertTable("p", "t", "WAL");
            try (Node node = newNode("p", config.get(), store)) {
                confirmEndOfHistory(node, dir);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                for (int i = 1; i <= 5; i++) {
                    node.engine.execute("INSERT INTO t VALUES ('2024-02-0" + i + "', " + i + ')');
                }
                TestUtils.assertEventually(() -> Assert.assertEquals(5, liveEntry(readIndex(store), "t").getLastTxn()), 30);
                final IndexTable restarted = liveEntry(readIndex(store), "t");
                final String seq = StoreKeys.tablePrefix(restarted.getKey()) + "seq/";
                // The kept checkpoint names the same directory at transaction 500, of the history that ended. A
                // node restored from it needs every transaction of the new one.
                final int runs = cleanerRuns.get();
                TestUtils.assertEventually(() -> Assert.assertTrue(cleanerRuns.get() >= runs + 3), 30);
                Assert.assertEquals(3, countKeys(store, seq));
                Assert.assertEquals(1, liveEntry(readIndex(store), "t").getFirstTxn());
                // a checkpoint of the new history covers it
                recordCheckpoint(node, store, dir, 5);
                TestUtils.assertEventually(() -> {
                    Assert.assertEquals(5, liveEntry(readIndex(store), "t").getFirstTxn());
                    // the parts of transaction 5 and of transaction 4, the last one before it
                    Assert.assertEquals(2, countKeys(store, seq));
                }, 30);
            }
        });
    }

    @Test
    public void testCleanerLeavesATableWithAnUncommittedBatchAlone() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicBoolean isCommitRefused = new AtomicBoolean();
            final AtomicInteger cutoffReads = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                if (op.equals("put") && key.equals(IndexClient.INDEX_KEY) && COORDINATOR_THREAD.equals(Thread.currentThread().getName())
                        && isCommitRefused.compareAndSet(true, false)) {
                    throw ObjectStoreException.retryable("injected index write timeout", null);
                }
                if (op.equals("list") && key.equals(StoreKeys.CHECKPOINTS_PREFIX)) {
                    // the cleaner reads the checkpoint histories once a run
                    cutoffReads.incrementAndGet();
                }
            });
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerBackupWindowCount(1);
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int i = 1; i <= 4; i++) {
                    node.engine.execute("INSERT INTO t VALUES ('2024-01-0" + i + "', " + i + ')');
                }
                awaitUploaded(node, store, "t", 4);
                final String seq = seqPrefix(readIndex(store), "t");
                // transaction 5 goes up, and the index commit that would name it times out
                isCommitRefused.set(true);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-05', 5)");
                TestUtils.assertEventually(() -> Assert.assertFalse(isCommitRefused.get()), 30);
                TestUtils.assertEventually(() -> Assert.assertEquals(3, countKeys(store, seq)), 30);
                Assert.assertEquals(4, entry(readIndex(store), "t").getLastTxn());
                // A backup holds transactions 1..4, which would free parts 0 and 1. The cleaner leaves the table
                // alone while it has a batch that no index names.
                putCheckpointHistory(store, checkpoint(entry(readIndex(store), "t"), 4));
                final int readsAtBackup = cutoffReads.get();
                TestUtils.assertEventually(() -> Assert.assertTrue(cutoffReads.get() >= readsAtBackup + 2), 30);
                Assert.assertEquals(3, countKeys(store, seq));
                Assert.assertEquals(1, entry(readIndex(store), "t").getFirstTxn());
                // the next upload commits the batch too, and then the cleaner frees transactions 1..4: the part
                // that ends there stays for the record of transaction 4
                node.engine.execute("INSERT INTO t VALUES ('2024-01-06', 6)");
                awaitUploaded(node, store, "t", 6);
                TestUtils.assertEventually(() -> Assert.assertEquals(2, countKeys(store, seq)), 30);
                Assert.assertEquals(5, entry(readIndex(store), "t").getFirstTxn());
            }
        });
    }

    @Test
    public void testCleanerPacesItsDeletes() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> watchedPrefix = new AtomicReference<>();
            // the node's clock, which paces the cleaner, runs this far ahead of System.nanoTime()
            final AtomicLong clockOffset = new AtomicLong();
            final AtomicLong listedNanos = new AtomicLong();
            final List<Long> deleteNanos = Collections.synchronizedList(new ArrayList<>());
            final AtomicBoolean isFirstDelete = new AtomicBoolean(true);
            store.setFaultHook((op, key) -> {
                final String prefix = watchedPrefix.get();
                if (prefix == null) {
                    return;
                }
                if (op.equals("list") && key.equals(prefix)) {
                    // the cleaner lists a dropped table's objects before it deletes the first of them
                    listedNanos.set(System.nanoTime() + clockOffset.get());
                } else if (op.equals("delete") && key.startsWith(prefix)) {
                    if (isFirstDelete.compareAndSet(true, false)) {
                        // the first batch takes 500 ms, longer than the 400 ms its four requests are due
                        clockOffset.addAndGet(TimeUnit.MILLISECONDS.toNanos(500));
                    }
                    deleteNanos.add(System.nanoTime() + clockOffset.get());
                }
            });
            // ten delete requests a second, four at a time
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerDroppedTableCooloff(0)
                    .setCleanerDeleteConcurrency(4)
                    .setCleanerMaxRequestsPerSecond(10);
            try (Node node = newNode("p", config, store)) {
                node.engine.setNanoClockForTesting(() -> System.nanoTime() + clockOffset.get());
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE gone (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int i = 1; i <= 6; i++) {
                    node.engine.execute("INSERT INTO gone VALUES ('2024-01-0" + i + "', " + i + ')');
                    awaitUploaded(node, store, "gone", i);
                }
                final String prefix = StoreKeys.tablePrefix(entry(readIndex(store), "gone").getKey());
                Assert.assertTrue(countKeys(store, prefix) > 8);
                watchedPrefix.set(prefix);
                node.engine.execute("DROP TABLE gone");
                // a batch slower than its share of the rate leaves nothing to wait for, and the run goes on
                TestUtils.assertEventually(() -> Assert.assertEquals(0, countKeys(store, prefix)), 30);
                // batch k of four starts no earlier than 4k requests at ten a second allow, counted from
                // before the first batch on the node's clock
                synchronized (deleteNanos) {
                    // the create manifest, the log parts with the drop and the deltas: three batches
                    Assert.assertTrue(deleteNanos.size() > 8);
                    for (int i = 4, n = deleteNanos.size(); i < n; i += 4) {
                        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(deleteNanos.get(i) - listedNanos.get());
                        Assert.assertTrue("delete " + i + " after " + elapsedMillis + " ms", elapsedMillis >= i * 100L);
                    }
                }
            }
        });
    }

    @Test
    public void testCleanerSkipsDeleteListsItCannotReadAndObjectsOutsideTables() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String own = "own-instance";
            final String vanishing = StoreKeys.deleteList("vanishing");
            store.setFaultHook((op, key) -> {
                if (op.equals("get") && key.equals(vanishing)) {
                    // the list goes between the listing and its read
                    store.delete(key);
                }
            });
            // what the cleaners of earlier runs left: objects to delete, and the lists that name them
            store.putRaw("t/1_1/seq/0", new byte[]{1});
            store.putRaw("t/2_2/seq/0", new byte[]{2});
            store.putRaw("x/object", new byte[]{3});
            store.putRaw(StoreKeys.deleteList("other"), envelope("t/1_1/seq/0\nx/object".getBytes(StandardCharsets.UTF_8)));
            store.putRaw(StoreKeys.deleteList(own), envelope("t/2_2/seq/0".getBytes(StandardCharsets.UTF_8)));
            store.putRaw(vanishing, envelope("t/1_1/seq/0".getBytes(StandardCharsets.UTF_8)));
            store.putRaw(StoreKeys.deleteList("corrupt"), new byte[]{1, 2, 3});
            // the node whose cleaner left its own list comes back
            final java.nio.file.Path instanceFile = Paths.get(nodeDir("p"), ".replication", "instance");
            Files.createDirectories(instanceFile.getParent());
            Files.writeString(instanceFile, own);
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerCheckpointSource(false);
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                Assert.assertEquals(own, node.service.getInstanceId());
                // the cleaner deletes the table objects the lists name, then the lists, its own included
                TestUtils.assertEventually(() -> {
                    Assert.assertFalse(store.contains("t/1_1/seq/0"));
                    Assert.assertFalse(store.contains("t/2_2/seq/0"));
                    Assert.assertFalse(store.contains(StoreKeys.deleteList("other")));
                    Assert.assertFalse(store.contains(StoreKeys.deleteList(own)));
                }, 30);
                // it deletes nothing outside the tables, whatever a list says, and leaves an unreadable list alone
                Assert.assertTrue(store.contains("x/object"));
                Assert.assertTrue(store.contains(StoreKeys.deleteList("corrupt")));
                Assert.assertFalse(store.contains(vanishing));
                Assert.assertEquals(EngineRole.PRIMARY, node.engine.getRole());
            }
        });
    }

    @Test
    public void testConversionConfirmedByANodeBehindOnAnotherTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String endedDir;
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                createUploaded(node, store, "t1");
                endedDir = createUploaded(node, store, "t2");
            }
            // the node as it was before the store got another transaction of t1
            copyTree(nodeDir("p"), nodeDir("p-then"));
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("INSERT INTO t1 VALUES ('2024-01-02', 2)");
                awaitUploaded(node, store, "t1", 2);
            }
            copyTree(nodeDir("p-then"), nodeDir("p"));
            convertTable("p", "t2", "BYPASS WAL");
            final ReplicationIndex before = readIndex(store);

            // the confirmation allows no takeover by a node that is behind
            try (Node node = newNode("p", primaryConfig(), store)) {
                confirmEndOfHistory(node, endedDir);
                assertFenced(node, "this node is behind the object store [table=t1]; to make this node the primary, create an empty _migrate_primary file");
                Assert.assertTrue(Files.exists(node.confirmation()));
                Files.delete(node.confirmation());
            }
            // and the permission to take over ends no history
            try (Node node = newNode("p", primaryConfig(), store)) {
                allowPromotion(node);
                assertFenced(node, " and restart it: [table=t2, dirName=" + endedDir + ", isWal=false, storeLastTxn=1]");
                Assert.assertTrue(Files.exists(node.marker()));
            }
            assertSameIndex(before, readIndex(store));

            // with both, the node brings t1 up to the store first and ends the history of t2 only
            try (Node node = newNode("p", primaryConfig(), store)) {
                confirmEndOfHistory(node, endedDir);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                Assert.assertFalse(Files.exists(node.marker()));
                Assert.assertFalse(Files.exists(node.confirmation()));
                Assert.assertEquals(2, node.engine.getTableSequencerAPI().lastTxn(node.engine.verifyTableName("t1")));
                Assert.assertFalse(entry(readIndex(store), "t1").isDropped());
                Assert.assertTrue(entry(readIndex(store), "t2").isDropped());
                Assert.assertFalse(node.engine.verifyTableName("t2").isWal());
                node.engine.execute("INSERT INTO t1 VALUES ('2024-01-03', 3)");
                awaitUploaded(node, store, "t1", 3);
            }
        });
    }

    @Test
    public void testConversionConfirmationIsUsedUpByTheIndexCommit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String dir = createConvertedTable(store, "p", "BYPASS WAL");
            final AtomicInteger commits = new AtomicInteger();
            final AtomicInteger commitsWithTheFile = new AtomicInteger();
            final AtomicReference<java.nio.file.Path> file = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                if (op.equals("put") && key.equals(IndexClient.INDEX_KEY)) {
                    if (Files.exists(file.get())) {
                        commitsWithTheFile.incrementAndGet();
                    }
                    // the store refuses the first two takeover commits
                    if (commits.incrementAndGet() < 3) {
                        throw ObjectStoreException.retryable("injected index write failure", null);
                    }
                }
            });
            try (Node node = newNode("p", primaryConfig(), store)) {
                file.set(node.confirmation());
                confirmEndOfHistory(node, dir);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                Assert.assertEquals(3, commits.get());
                Assert.assertEquals("the file goes only after the commit", 3, commitsWithTheFile.get());
                Assert.assertFalse(Files.exists(node.confirmation()));
                Assert.assertTrue(entry(readIndex(store), "t").isDropped());
            }
        });
    }

    @Test
    public void testConversionConfirmationThatCannotBeRemovedFencesTheNode() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String dir = createConvertedTable(store, "p", "BYPASS WAL");
            final AtomicReference<java.nio.file.Path> file = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                final java.nio.file.Path path = file.get();
                if (path != null && op.equals("put") && key.equals(IndexClient.INDEX_KEY)) {
                    file.set(null);
                    try {
                        // a directory that holds a file cannot be deleted
                        Files.delete(path);
                        Files.createDirectory(path);
                        Files.createFile(path.resolve("x"));
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            try (Node node = newNode("p", primaryConfig(), store)) {
                file.set(node.confirmation());
                confirmEndOfHistory(node, dir);
                assertFenced(node, "could not remove " + node.confirmation() + ", which ends table histories once; remove it and restart this node");
            }
        });
    }

    @Test
    public void testConversionConfirmationThatCannotBeReadFencesTheNode() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            createConvertedTable(store, "p", "BYPASS WAL");
            final ReplicationIndex before = readIndex(store);
            try (Node node = newNode("p", primaryConfig(), store)) {
                Files.createDirectory(node.confirmation());
                assertFenced(node, "could not read " + node.confirmation() + ", which names the tables whose history is to end");
                Files.delete(node.confirmation());
            }
            // a name in another encoding is no name to act on
            try (Node node = newNode("p", primaryConfig(), store)) {
                Files.write(node.confirmation(), new byte[]{'t', (byte) 0xff, '\n'});
                assertFenced(node, "could not read " + node.confirmation() + ", which names the tables whose history is to end");
            }
            assertSameIndex(before, readIndex(store));
        });
    }

    @Test
    public void testConversionConfirmationWithdrawnDuringTheTakeover() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String dir = createConvertedTable(store, "p", "BYPASS WAL");
            final ReplicationIndex before = readIndex(store);
            try (Node node = newNode("p", primaryConfig(), store)) {
                confirmEndOfHistory(node, dir);
                node.service.setTakeoverHookForTesting(() -> {
                    try {
                        Files.delete(node.confirmation());
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                });
                assertFenced(node, " and restart it: [table=t, ");
            }
            assertSameIndex(before, readIndex(store));
        });
    }

    @Test
    public void testConvertedTableEndsItsStoredHistoryOnlyWhenConfirmed() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String tDir;
            final String uDir;
            final String keptDir;
            final String keptKey;
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                tDir = createUploaded(node, store, "t");
                uDir = createUploaded(node, store, "u");
                keptDir = createUploaded(node, store, "kept");
                keptKey = entry(readIndex(store), "kept").getKey();
            }
            // both conversions there are: to a non-WAL table, and on to a WAL table with a history of its own
            convertTable("p", "t", "BYPASS WAL");
            convertTable("p", "u", "BYPASS WAL");
            convertTable("p", "u", "WAL");
            final ReplicationIndex before = readIndex(store);

            // the store's own primary, which lacks nothing, ends no history unasked; it names every table and both ways out
            try (Node node = newNode("p", primaryConfig(), store)) {
                assertFenced(node, "this node's copy of a table is not the one the object store holds; bootstrap this node from a checkpoint copy, or, if"
                        + " this node's copy is to replace the store's, write the dirName of each such table on a line of its own to a file "
                        + ReplicationService.END_TABLE_HISTORY_FILE + " in " + node.dir + " and restart it: [table=t, dirName=" + tDir
                        + ", isWal=false, storeLastTxn=1], [table=u, dirName=" + uDir + ", isWal=true, storeLastTxn=1]");
            }
            assertSameIndex(before, readIndex(store));
            // a table that the file leaves out still stops it, and a name that is no such table changes nothing
            try (Node node = newNode("p", primaryConfig(), store)) {
                confirmEndOfHistory(node, tDir, keptDir, "no-such-table~9");
                assertFenced(node, " and restart it: [table=u, dirName=" + uDir + ", isWal=true, storeLastTxn=1]");
                Assert.assertFalse(node.engine.getFenceReason(), node.engine.getFenceReason().contains(tDir));
                Assert.assertTrue(Files.exists(node.confirmation()));
            }
            assertSameIndex(before, readIndex(store));

            try (Node node = newNode("p", primaryConfig(), store)) {
                confirmEndOfHistory(node, "  " + tDir + "  ", "", keptDir, uDir);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                final ReplicationIndex index = readIndex(store);
                Assert.assertTrue(entry(index, "t").isDropped());
                Assert.assertNull(liveEntry(index, "t"));
                // the converted table replicates on, under a key of its own
                Assert.assertNotNull(liveEntry(index, "u"));
                Assert.assertNotEquals(entry(before, "u").getKey(), liveEntry(index, "u").getKey());
                Assert.assertEquals(keptKey, liveEntry(index, "kept").getKey());
                Assert.assertEquals(4, index.getTables().size());
                Assert.assertFalse(Files.exists(node.confirmation()));
                node.engine.execute("INSERT INTO kept VALUES ('2024-01-02', 2)");
                awaitUploaded(node, store, "kept", 2);
            }
            // the restart after it needs no file
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
            }
        });
    }

    @Test
    public void testConvertedTablesAreAllLoggedWithBothWaysOut() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // more tables than one log record holds: it is cut at 4 KiB
            final int tableCount = 60;
            final MemoryObjectStore store = new MemoryObjectStore();
            final List<String> tables = new ArrayList<>();
            final List<String> dirNames = new ArrayList<>();
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                for (int i = 0; i < tableCount; i++) {
                    tables.add("converted_table_" + i);
                    dirNames.add(createUploaded(node, store, tables.get(i)));
                }
            }
            convertTables("p", tables, "BYPASS WAL");
            final LogCapture capture = new LogCapture();
            capture.start();
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.FENCED);
                capture.drain();
                for (int i = 0; i < tableCount; i++) {
                    capture.assertLogged("[table=" + tables.get(i) + ", dirName=" + dirNames.get(i) + ", isWal=false, storeLastTxn=1]");
                }
                capture.assertLogged("bootstrap this node from a checkpoint copy, or, if this node's copy is to replace the store's, write the dirName of"
                        + " each such table on a line of its own to a file " + ReplicationService.END_TABLE_HISTORY_FILE + " in " + node.dir + " and restart it");
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testConvertedTableThatWasDroppedEndsItsStoredHistoryOnlyWhenConfirmed() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String dir;
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                dir = createUploaded(node, store, "t");
                createUploaded(node, store, "plain");
            }
            convertTable("p", "t", "BYPASS WAL");
            convertTable("p", "t", "WAL");
            // both tables are dropped with replication off, and the purge job has not removed them yet
            final String root = nodeDir("p");
            try (CairoEngine engine = new CairoEngine(new DefaultTestCairoConfiguration(root + File.separator + "db", root))) {
                engine.load();
                engine.execute("DROP TABLE t");
                engine.execute("DROP TABLE plain");
            }
            final ReplicationIndex before = readIndex(store);
            // the ordinary drop is none of the operator's business
            try (Node node = newNode("p", primaryConfig(), store)) {
                assertFenced(node, " and restart it: [table=t, dirName=" + dir + ", isWal=true, storeLastTxn=1]");
            }
            assertSameIndex(before, readIndex(store));
            try (Node node = newNode("p", primaryConfig(), store)) {
                confirmEndOfHistory(node, dir);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                // the ordinary drop goes up as a transaction; the other table's history ends as it is
                TestUtils.assertEventually(() -> Assert.assertTrue(entry(readIndex(store), "plain").isDropped()), 30);
                Assert.assertEquals(2, entry(readIndex(store), "plain").getLastTxn());
                Assert.assertTrue(entry(readIndex(store), "t").isDropped());
                Assert.assertEquals(1, entry(readIndex(store), "t").getLastTxn());
                Assert.assertNull(node.engine.getTableTokenIfExists("t"));
                Assert.assertNull(node.engine.getTableTokenIfExists("plain"));
            }
        });
    }

    @Test
    public void testDroppedTableOfAnEarlierTermStaysWhileItCoolsOff() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicInteger cleanerRuns = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                // each cleaner run begins with a listing of the checkpoint histories
                if (op.equals("list") && key.startsWith(StoreKeys.CHECKPOINTS_PREFIX)) {
                    cleanerRuns.incrementAndGet();
                }
            });
            final String prefix;
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE gone (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO gone VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "gone", 1);
                prefix = StoreKeys.tablePrefix(entry(readIndex(store), "gone").getKey());
                node.engine.execute("DROP TABLE gone");
                TestUtils.assertEventually(() -> Assert.assertTrue(entry(readIndex(store), "gone").isDropped()), 30);
            }
            final int objects = countKeys(store, prefix);
            Assert.assertTrue(objects > 0);

            // the next term inherits the dropped table from the index; for an hour its cleaner keeps it
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20);
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                final int runs = cleanerRuns.get();
                TestUtils.assertEventually(() -> Assert.assertTrue(cleanerRuns.get() >= runs + 2), 30);
                Assert.assertTrue(entry(readIndex(store), "gone").isDropped());
                Assert.assertEquals(objects, countKeys(store, prefix));
            }
        });
    }

    @Test
    public void testEveryEndedHistoryOfADirectoryStaysListedUntilItIsCleaned() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final List<String> keys = new ArrayList<>();
            final String dir = createConvertedTable(store, "p", "BYPASS WAL");
            keys.add(entry(readIndex(store), "t").getKey());
            // the table starts its history over twice
            for (int i = 0; i < 2; i++) {
                if (i > 0) {
                    convertTable("p", "t", "BYPASS WAL");
                }
                convertTable("p", "t", "WAL");
                try (Node node = newNode("p", primaryConfig(), store)) {
                    confirmEndOfHistory(node, dir);
                    node.service.start();
                    awaitRole(node, EngineRole.PRIMARY);
                    node.engine.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                    TestUtils.assertEventually(() -> {
                        Assert.assertNotNull(liveEntry(readIndex(store), "t"));
                        Assert.assertEquals(1, liveEntry(readIndex(store), "t").getLastTxn());
                    }, 30);
                    keys.add(liveEntry(readIndex(store), "t").getKey());
                }
            }
            Assert.assertEquals(3, new java.util.HashSet<>(keys).size());
            assertListedKeys(store, keys);
            // the newest one ends too, by an ordinary drop, and every restart carries all of them on
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("DROP TABLE t");
                TestUtils.assertEventually(() -> Assert.assertNull(liveEntry(readIndex(store), "t")), 30);
            }
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                assertListedKeys(store, keys);
            }
            for (String key : keys) {
                Assert.assertTrue(key, countKeys(store, StoreKeys.tablePrefix(key)) > 0);
            }
            // so the cleaner finds each of them
            try (Node node = newNode("p", primaryConfig().setCleanerEnabled(true).setCleanerInterval(10).setCleanerDroppedTableCooloff(0), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                TestUtils.assertEventually(() -> {
                    Assert.assertEquals(0, readIndex(store).getTables().size());
                    Assert.assertEquals(List.of(), store.keys(k -> k.startsWith(StoreKeys.TABLES_PREFIX)));
                }, 30);
            }
        });
    }

    @Test
    public void testFailedSetupOfANewTableIsRetried() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final SequencerLogFacade ff = new SequencerLogFacade();
            try (Node node = newNode("p", primaryConfig(), store, ff, false)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                // the round that picks the new table up cannot open its sequencer log, once
                ff.failNextOpen("/late~");
                node.engine.execute("CREATE TABLE late (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO late VALUES ('2024-01-01', 1)");
                // a later round sets the table up and uploads it
                awaitUploaded(node, store, "late", 1);
                Assert.assertEquals(1, ff.openFailures.get());
                Assert.assertEquals(EngineRole.PRIMARY, node.engine.getRole());
            }
            final ReplicationIndex index = readIndex(store);
            Assert.assertTrue(index.isReleased());
            Assert.assertEquals(1, entry(index, "late").getLastTxn());
        });
    }

    @Test
    public void testFailedSetupOfANewTableKeepsTheLeaseAtTheStop() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final SequencerLogFacade ff = new SequencerLogFacade();
            try (Node node = newNode("p", primaryConfig(), store, ff, false)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                // the new table's sequencer log cannot be opened, round after round
                ff.failOpens("/late~");
                node.engine.execute("CREATE TABLE late (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO late VALUES ('2024-01-01', 1)");
                TestUtils.assertEventually(() -> Assert.assertTrue(ff.openFailures.get() > 0), 30);
                node.service.close();
                // the stop could not set the table up either: it leaves the lease to expire
                final ReplicationIndex index = readIndex(store);
                Assert.assertFalse(index.isReleased());
                Assert.assertEquals(node.service.getInstanceId(), index.getOwnerInstanceId());
                Assert.assertNull(entry(index, "late"));
                Assert.assertEquals(0, entry(index, "t").getLastTxn());
            }
            // the next start uploads the table
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                awaitUploaded(node, store, "late", 1);
            }
        });
    }

    @Test
    public void testFailedSetupsOfTwoNewTablesAreRetried() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final SequencerLogFacade ff = new SequencerLogFacade();
            try (Node node = newNode("p", primaryConfig(), store, ff, false)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                // round after round, neither new table's sequencer log can be opened
                ff.failOpens("/late");
                node.engine.execute("CREATE TABLE late1 (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("CREATE TABLE late2 (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO late1 VALUES ('2024-01-01', 1)");
                node.engine.execute("INSERT INTO late2 VALUES ('2024-01-01', 2)");
                // a round in progress fails at most both tables; four failures more mean a later round failed both
                final int failures = ff.openFailures.get();
                TestUtils.assertEventually(() -> Assert.assertTrue(ff.openFailures.get() >= failures + 4), 30);
                ff.stopFailing();
                // a later round sets both tables up and uploads them
                awaitUploaded(node, store, "late1", 1);
                awaitUploaded(node, store, "late2", 1);
                Assert.assertEquals(EngineRole.PRIMARY, node.engine.getRole());
            }
            Assert.assertTrue(readIndex(store).isReleased());
        });
    }

    @Test
    public void testForcedReplicaRoundBeforeTheStoreHasAnIndexAppliesNothing() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            try (Node replica = newNode("r", replicaConfig(), store)) {
                // the service does not run: the test drives its rounds
                Assert.assertEquals(0, replica.service.syncReplicaOnce());
                Assert.assertEquals(0, store.size());
                Assert.assertFalse(replica.engine.getDataID().isInitialized());
                try (Node primary = newNode("p", primaryConfig(), store)) {
                    primary.service.start();
                    awaitRole(primary, EngineRole.PRIMARY);
                    primary.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    primary.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                    primary.engine.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                    awaitUploaded(primary, store, "t", 2);
                }
                // with an index in the store, the same round applies everything it names, once
                Assert.assertEquals(2, replica.service.syncReplicaOnce());
                Assert.assertEquals(2, replica.engine.getTableSequencerAPI().lastTxn(replica.engine.verifyTableName("t")));
                Assert.assertEquals(0, replica.service.syncReplicaOnce());
                Assert.assertTrue(replica.engine.getDataID().isInitialized());
            }
        });
    }

    @Test
    public void testInterruptedStopDuringTheCleanersDeletesKeepsTheRestListed() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> watchedPrefix = new AtomicReference<>();
            final AtomicReference<Thread> coordinator = new AtomicReference<>();
            final AtomicReference<Thread> heldDelete = new AtomicReference<>();
            final CountDownLatch held = new CountDownLatch(1);
            final CountDownLatch resume = new CountDownLatch(1);
            store.setFaultHook((op, key) -> {
                final String prefix = watchedPrefix.get();
                if (prefix == null) {
                    return;
                }
                if (op.equals("put") && key.startsWith(StoreKeys.DELETES_PREFIX) && COORDINATOR_THREAD.equals(Thread.currentThread().getName())) {
                    coordinator.set(Thread.currentThread());
                } else if (op.equals("delete") && key.startsWith(prefix) && heldDelete.compareAndSet(null, Thread.currentThread())) {
                    // the cleaner's first delete outlasts the stop, interrupts included
                    held.countDown();
                    holdRequestThroughInterrupts(resume);
                }
            });
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerDroppedTableCooloff(0)
                    .setCleanerDeleteConcurrency(4);
            final String prefix;
            final String list;
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE gone (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int i = 1; i <= 6; i++) {
                    node.engine.execute("INSERT INTO gone VALUES ('2024-01-0" + i + "', " + i + ')');
                    awaitUploaded(node, store, "gone", i);
                }
                prefix = StoreKeys.tablePrefix(entry(readIndex(store), "gone").getKey());
                // the create manifest, three log parts and six deltas: more than one batch of four deletes
                Assert.assertTrue(countKeys(store, prefix) > 8);
                list = StoreKeys.deleteList(node.service.getInstanceId());
                watchedPrefix.set(prefix);
                node.engine.execute("DROP TABLE gone");
                try {
                    Assert.assertTrue(held.await(30, TimeUnit.SECONDS));
                    // a stop asked for on an interrupted thread interrupts the coordinator, which stops waiting for
                    // the delete, and the stop keeps its interrupt
                    Assert.assertTrue(runInterrupted(node.service::close));
                } finally {
                    resume.countDown();
                }
                heldDelete.get().join(60_000);
                Assert.assertFalse(heldDelete.get().isAlive());
                coordinator.get().join(60_000);
                Assert.assertFalse(coordinator.get().isAlive());
            }
            // the cleaner stopped after that batch: its delete list still names the objects it had not deleted
            Assert.assertTrue(countKeys(store, prefix) > 0);
            Assert.assertTrue(store.contains(list));
            Assert.assertNull(entry(readIndex(store), "gone"));
        });
    }

    @Test
    public void testLapsedLeaseIsRenewedAfterStoreErrorsAndUnexpectedFailures() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            // 0: the store takes every index write; 1: it refuses them all; 2: the coordinator's next index
            // write fails in a way nobody foresaw; 3: the next one takes longer than the lease lasts, and
            // lands; 4: the next one lands at once, and so do all later ones. The lease keeper's writes are
            // refused from 1 on, so the coordinator renews the lapsed lease itself.
            final AtomicInteger phase = new AtomicInteger();
            // how far the node's clock runs ahead of System.nanoTime()
            final AtomicLong clockOffset = new AtomicLong();
            final AtomicInteger coordinatorRefusals = new AtomicInteger();
            final AtomicInteger unexpectedFailures = new AtomicInteger();
            final AtomicReference<ReplicatedCairoEngine> engine = new AtomicReference<>();
            final AtomicReference<EngineRole> roleAfterSlowRenewal = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                if (!op.equals("put") || !key.equals(IndexClient.INDEX_KEY) || phase.get() == 0) {
                    return;
                }
                final String thread = Thread.currentThread().getName();
                if (LEASE_KEEPER_THREAD.equals(thread)) {
                    throw ObjectStoreException.fatal("injected refusal of the lease keeper");
                }
                if (!COORDINATOR_THREAD.equals(thread)) {
                    return;
                }
                switch (phase.get()) {
                    case 1 -> {
                        // a refusal and a timeout, by turns
                        if (coordinatorRefusals.incrementAndGet() % 2 == 0) {
                            throw ObjectStoreException.fatal("injected store outage");
                        }
                        throw ObjectStoreException.retryable("injected store timeout", null);
                    }
                    case 2 -> {
                        phase.set(3);
                        unexpectedFailures.incrementAndGet();
                        throw new IllegalStateException("injected unexpected failure");
                    }
                    case 3 -> {
                        // the lease counts from when the node sent the write, and lasts 2.5 s: the node's
                        // clock moves 3 s on while the write is in flight
                        phase.set(4);
                        clockOffset.addAndGet(TimeUnit.SECONDS.toNanos(3));
                    }
                    case 4 -> {
                        phase.set(5);
                        roleAfterSlowRenewal.set(engine.get().getRole());
                    }
                    default -> {
                    }
                }
            });
            // the lease lasts two and a half keepalive intervals: 2.5 s
            try (Node node = newNode("p", primaryConfig().setKeepaliveInterval(1_000), store)) {
                engine.set(node.engine);
                node.engine.setNanoClockForTesting(() -> System.nanoTime() + clockOffset.get());
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                final long sequenceBefore = readIndex(store).getSequence();

                phase.set(1);
                // nothing renews the lease: it lapses, and the node refuses writes while it keeps trying
                TestUtils.assertEventually(() -> Assert.assertEquals(
                        "primary, lease lapsed: read-only until the object store accepts a renewal", node.service.getStatus()), 30);
                // renewals of the lapsed lease meet a refusal and a timeout, and are retried
                final int refusalsAtLapse = coordinatorRefusals.get();
                TestUtils.assertEventually(() -> Assert.assertTrue(coordinatorRefusals.get() >= refusalsAtLapse + 2), 30);
                Assert.assertEquals(EngineRole.PRIMARY_CATCHUP, node.engine.getRole());
                Assert.assertTrue(node.engine.isLeaseLapsed());
                Assert.assertNull(node.engine.getFenceReason());
                assertWriteRefused(node.engine, "INSERT INTO t VALUES ('2024-01-01', 1)");

                // An unforeseen failure of a renewal does not end the coordinator either. The renewal after
                // it lands too late to count: the node stays read-only until the next one lands.
                phase.set(2);
                awaitRole(node, EngineRole.PRIMARY);
                Assert.assertEquals(5, phase.get());
                Assert.assertEquals(1, unexpectedFailures.get());
                Assert.assertEquals(EngineRole.PRIMARY_CATCHUP, roleAfterSlowRenewal.get());
                TestUtils.assertEventually(() -> Assert.assertEquals("primary, epoch 1", node.service.getStatus()), 30);
                Assert.assertNull(node.engine.getFenceReason());
                final ReplicationIndex renewed = readIndex(store);
                Assert.assertEquals(node.service.getInstanceId(), renewed.getOwnerInstanceId());
                Assert.assertEquals(1, renewed.getEpoch());
                Assert.assertTrue(renewed.getSequence() > sequenceBefore);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "t", 1);
            }
        });
    }

    @Test
    public void testLeaseWaitAfterACatchUpOfAStructureChangeKeepsItsPace() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            // node a uploads a table and a change of its structure, and dies holding the lease
            try (Node a = newNode("a", primaryConfig(), store)) {
                a.service.start();
                awaitRole(a, EngineRole.PRIMARY);
                a.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                a.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                a.engine.execute("ALTER TABLE t ADD COLUMN s VARCHAR");
                awaitUploaded(a, store, "t", 2);
                a.service.crashForTesting();
            }
            final AtomicReference<ReplicationService> service = new AtomicReference<>();
            final AtomicInteger readsWhileWaiting = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                final ReplicationService s = service.get();
                if (s != null && op.equals("get") && key.equals(IndexClient.INDEX_KEY)
                        && COORDINATOR_THREAD.equals(Thread.currentThread().getName())
                        && s.getStatus().startsWith("waiting for lease")) {
                    readsWhileWaiting.incrementAndGet();
                }
            });
            // node b replays the change as it catches up, then waits for the lease of node a: three
            // keepalive intervals of 1 s
            try (Node b = newNode("b", primaryConfig().setKeepaliveInterval(1_000), store)) {
                allowPromotion(b);
                service.set(b.service);
                b.service.start();
                awaitRole(b, EngineRole.PRIMARY);
                Assert.assertEquals(2, b.engine.getTableSequencerAPI().lastTxn(b.engine.verifyTableName("t")));
                // it read the index once a keepalive interval while it waited, and once more as it took
                // the lease: about four reads, not one after another for three seconds
                final int reads = readsWhileWaiting.get();
                Assert.assertTrue("index reads while waiting for the lease: " + reads, reads <= 10);
            }
        });
    }

    @Test
    public void testMarkerWithdrawnDuringATakeoverThatNeedsNoMarker() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicInteger takeovers = new AtomicInteger();
            // An operator allows a promotion the node does not need, and takes the permission back once the
            // node decided to take the store over. The store is empty: the node creates it.
            try (Node node = newNode("p", primaryConfig(), store)) {
                allowPromotion(node);
                node.service.setTakeoverHookForTesting(() -> {
                    takeovers.incrementAndGet();
                    withdrawPromotion(node);
                });
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                Assert.assertEquals(1, takeovers.get());
                Assert.assertFalse(Files.exists(node.marker()));
                Assert.assertEquals(node.service.getInstanceId(), readIndex(store).getOwnerInstanceId());
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "t", 1);
                Assert.assertEquals(1, node.service.getEpoch());
            }
            takeovers.set(0);
            // the same again on the node's next start: the store is its own now
            try (Node node = newNode("p", primaryConfig(), store)) {
                allowPromotion(node);
                node.service.setTakeoverHookForTesting(() -> {
                    takeovers.incrementAndGet();
                    withdrawPromotion(node);
                });
                node.service.start();
                // it is the store's own primary and holds all the store holds: it needs no permission
                awaitRole(node, EngineRole.PRIMARY);
                Assert.assertEquals(1, takeovers.get());
                Assert.assertNull(node.engine.getFenceReason());
                Assert.assertEquals(2, node.service.getEpoch());
                Assert.assertFalse(Files.exists(node.marker()));
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(node.service.getInstanceId(), index.getOwnerInstanceId());
                Assert.assertEquals(2, index.getEpoch());
                Assert.assertFalse(index.isReleased());
                node.engine.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                awaitUploaded(node, store, "t", 2);
            }
        });
    }

    @Test
    public void testNextPrimaryDeletesWhatAStoppedCleanerLeft() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> watchedPrefix = new AtomicReference<>();
            final AtomicReference<ReplicationService> service = new AtomicReference<>();
            final AtomicReference<Thread> closer = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                final String prefix = watchedPrefix.get();
                if (op.equals("delete") && prefix != null && key.startsWith(prefix)) {
                    synchronized (closer) {
                        if (closer.get() == null) {
                            // the node is told to stop while the cleaner's first deletes are in flight
                            closer.set(closeInBackground(service.get()));
                        }
                    }
                }
            });
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerDroppedTableCooloff(0)
                    .setCleanerDeleteConcurrency(4);
            final String prefix;
            final String listOfA;
            try (Node a = newNode("a", config, store)) {
                service.set(a.service);
                a.service.start();
                awaitRole(a, EngineRole.PRIMARY);
                a.engine.execute("CREATE TABLE gone (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int i = 1; i <= 6; i++) {
                    a.engine.execute("INSERT INTO gone VALUES ('2024-01-0" + i + "', " + i + ')');
                    awaitUploaded(a, store, "gone", i);
                }
                prefix = StoreKeys.tablePrefix(entry(readIndex(store), "gone").getKey());
                Assert.assertTrue(countKeys(store, prefix) > 8);
                listOfA = StoreKeys.deleteList(a.service.getInstanceId());
                watchedPrefix.set(prefix);
                a.engine.execute("DROP TABLE gone");
                TestUtils.assertEventually(() -> Assert.assertNotNull(closer.get()), 30);
                closer.get().join(60_000);
                Assert.assertFalse(closer.get().isAlive());
            }
            // the stop cut the cleaner short: no index names the objects it had not deleted yet, the list of
            // node a does
            watchedPrefix.set(null);
            Assert.assertTrue(countKeys(store, prefix) > 0);
            Assert.assertNull(entry(readIndex(store), "gone"));
            Assert.assertTrue(store.contains(listOfA));
            Assert.assertEquals(1, countKeys(store, StoreKeys.DELETES_PREFIX));

            // the next primary, another node, deletes them, then the list of node a, then its own list
            try (Node b = newNode("b", config, store)) {
                allowPromotion(b);
                b.service.start();
                awaitRole(b, EngineRole.PRIMARY);
                TestUtils.assertEventually(() -> {
                    Assert.assertEquals(0, countKeys(store, prefix));
                    Assert.assertEquals(0, countKeys(store, StoreKeys.DELETES_PREFIX));
                }, 30);
                Assert.assertEquals(EngineRole.PRIMARY, b.engine.getRole());
            }
        });
    }

    @Test
    public void testNodeThatDivergedRightBeforeTheRetainedHistoryIsRefused() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final java.util.function.Supplier<ReplicationConfigurationImpl> config = () -> primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerBackupWindowCount(1);
            final String dir;
            try (Node node = newNode("p", config.get(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                dir = createUploaded(node, store, "t");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-03', 3)");
                awaitUploaded(node, store, "t", 3);
            }
            // the same disk goes on twice from transaction 3: here with replication off, there as the primary
            copyTree(nodeDir("p"), nodeDir("p-fork"));
            final DefaultTestCairoConfiguration fork = new DefaultTestCairoConfiguration(nodeDir("p-fork") + File.separator + "db", nodeDir("p-fork"));
            try (CairoEngine engine = new CairoEngine(fork)) {
                engine.load();
                engine.execute("INSERT INTO t VALUES ('2025-01-04', 40)");
                engine.execute("INSERT INTO t VALUES ('2025-01-05', 50)");
            }
            try (Node node = newNode("p", config.get(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-04', 4)");
                awaitUploaded(node, store, "t", 4);
                recordCheckpoint(node, store, dir, 4);
                TestUtils.assertEventually(() -> Assert.assertEquals(5, entry(readIndex(store), "t").getFirstTxn()), 30);
            }
            copyTree(nodeDir("p"), nodeDir("p-now"));
            final ReplicationIndex cleaned = readIndex(store);
            Assert.assertEquals(4, entry(cleaned, "t").getLastTxn());

            // The store retains nothing before transaction 5, and the fork ends there with another transaction 4. To
            // go on from it would put transaction 5 of one history after transaction 4 of the other.
            copyTree(nodeDir("p-fork"), nodeDir("p"));
            try (Node node = newNode("p", config.get(), store)) {
                assertFenced(node, "tables could not catch up with the object store; see the log");
            }
            assertSameIndex(cleaned, readIndex(store));
            // the node whose history it is goes on from the same point
            copyTree(nodeDir("p-now"), nodeDir("p"));
            try (Node node = newNode("p", config.get(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-05', 5)");
                awaitUploaded(node, store, "t", 5);
            }
        });
    }

    @Test
    public void testNodeThatLostATableIsBehindItsOwnStore() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
            }
            // the node as it was: the same instance, without the table it creates next
            copyTree(nodeDir("p"), nodeDir("p-then"));
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE u (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "u", 0);
            }
            final long sequence = readIndex(store).getSequence();
            // Its disk is rolled back. It owns the store, but the store names a table the node neither has
            // nor dropped: it does not take the store over unasked.
            copyTree(nodeDir("p-then"), nodeDir("p"));
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.FENCED);
                final String reason = node.engine.getFenceReason();
                TestUtils.assertContains(reason, "this node is behind the object store [table=u]");
                TestUtils.assertContains(reason, "create an empty " + ReplicationService.MIGRATE_PRIMARY_FILE + " file in");
                Assert.assertNull(node.engine.getTableTokenIfExists("u"));
                Assert.assertEquals(sequence, readIndex(store).getSequence());
            }
        });
    }

    @Test
    public void testNodeRolledBackPastAConversionEndsNoHistory() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String oldKey;
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "t", 1);
                oldKey = entry(readIndex(store), "t").getKey();
            }
            // the node as it was: the same instance, with the table as it is before its conversions
            copyTree(nodeDir("p"), nodeDir("p-then"));
            // with replication off the table becomes a non-WAL table and a WAL table again, with a new history
            convertTable("p", "t", "BYPASS WAL");
            convertTable("p", "t", "WAL");
            try (Node node = newNode("p", primaryConfig(), store)) {
                confirmEndOfHistory(node, node.engine.verifyTableName("t").getDirName());
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                TestUtils.assertEventually(() -> {
                    final IndexTable live = liveEntry(readIndex(store), "t");
                    Assert.assertNotNull(live);
                    Assert.assertNotEquals(oldKey, live.getKey());
                    Assert.assertEquals(1, live.getLastTxn());
                }, 30);
            }
            // the cleaner removed the history that ended, a cooloff after it did
            final ReplicationIndex cleaned = readIndex(store);
            for (int i = cleaned.getTables().size() - 1; i > -1; i--) {
                if (cleaned.getTables().getQuick(i).isDropped()) {
                    Assert.assertEquals(oldKey, cleaned.getTables().getQuick(i).getKey());
                    cleaned.removeTable(i);
                }
            }
            Assert.assertEquals(1, cleaned.getTables().size());
            putIndex(store, cleaned);

            // Its disk is rolled back. Whatever its copy looks like then, older than the store's table or
            // converted since and so newer by its create timestamp, and whether or not the operator lets the
            // node take the store over, it does not end the table's history.
            for (String[] conversions : new String[][]{{}, {"BYPASS WAL"}, {"BYPASS WAL", "WAL"}}) {
                copyTree(nodeDir("p-then"), nodeDir("p"));
                for (String type : conversions) {
                    convertTable("p", "t", type);
                }
                for (boolean isPromotionAllowed : new boolean[]{false, true}) {
                    try (Node node = newNode("p", primaryConfig(), store)) {
                        if (isPromotionAllowed) {
                            allowPromotion(node);
                        }
                        final TableToken token = node.engine.verifyTableName("t");
                        assertFenced(node, " and restart it: [table=t, dirName="
                                + token.getDirName() + ", isWal=" + token.isWal() + ", storeLastTxn=1]");
                        Assert.assertEquals(isPromotionAllowed, Files.exists(node.marker()));
                    }
                    assertSameIndex(cleaned, readIndex(store));
                }
            }
            Assert.assertFalse(entry(readIndex(store), "t").isDropped());
        });
    }

    @Test
    public void testNodeThatStillHoldsATableTheStoreDroppedIsBehindIt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "t", 1);
            }
            // the node as it was: the same instance, with the table it drops next
            copyTree(nodeDir("p"), nodeDir("p-then"));
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("DROP TABLE t");
                TestUtils.assertEventually(() -> Assert.assertTrue(entry(readIndex(store), "t").isDropped()), 30);
            }
            final long sequence = readIndex(store).getSequence();
            // its disk is rolled back: it still holds a table whose drop is in the store
            copyTree(nodeDir("p-then"), nodeDir("p"));
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.FENCED);
                TestUtils.assertContains(node.engine.getFenceReason(), "this node is behind the object store [table=t]");
                Assert.assertNotNull(node.engine.getTableTokenIfExists("t"));
                Assert.assertEquals(sequence, readIndex(store).getSequence());
            }
            // the cleaner was off on every start: nothing listed the store, and the dropped table's objects stay
            Assert.assertEquals(0, store.getListCount());
            Assert.assertTrue(entry(readIndex(store), "t").isDropped());
        });
    }

    @Test
    public void testPrimaryDeposedDuringItsShutdownDrainUploadsNothingMore() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> deposingPrefix = new AtomicReference<>();
            final AtomicLong foreignSequence = new AtomicLong();
            final AtomicBoolean isDeposed = new AtomicBoolean();
            final AtomicBoolean isCommitTried = new AtomicBoolean();
            final List<String> putsAfterCommit = Collections.synchronizedList(new ArrayList<>());
            store.setFaultHook((op, key) -> {
                if (!op.equals("put")) {
                    return;
                }
                if (isCommitTried.get()) {
                    putsAfterCommit.add(key);
                } else if (isDeposed.get()) {
                    // the first index write after the takeover is the coordinator's commit of the drain round
                    isCommitTried.set(key.equals(IndexClient.INDEX_KEY));
                } else {
                    final String prefix = deposingPrefix.get();
                    if (prefix != null && key.startsWith(prefix)) {
                        // another node takes the store over while this one drains, and this upload fails
                        final ReplicationIndex current = readIndex(store);
                        current.setOwner(FOREIGN_OWNER, current.getEpoch() + 1, current.getRenewedAt(), current.getSequence() + 1, false);
                        putIndex(store, current);
                        foreignSequence.set(current.getSequence());
                        isDeposed.set(true);
                        throw ObjectStoreException.fatal("injected upload failure");
                    }
                }
            });
            // rows wait for a ten-minute window, so the stop drains them
            try (Node node = newNode("p", primaryConfig().setThrottleWindowDuration(600_000), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE a (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("CREATE TABLE b (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "a", 0);
                awaitUploaded(node, store, "b", 0);
                node.engine.execute("INSERT INTO a VALUES ('2024-01-01', 1)");
                node.engine.execute("INSERT INTO b VALUES ('2024-01-01', 1)");
                deposingPrefix.set(StoreKeys.tablePrefix(entry(readIndex(store), "b").getKey()) + "wal/");
                node.service.close();
                // The drain round uploaded a, and its commit found the other node's index: the node fenced
                // itself and drained no further. It neither uploaded b again nor touched the index.
                Assert.assertEquals(EngineRole.FENCED, node.engine.getRole());
                Assert.assertEquals("another primary replaced the replication index: this node lost its lease", node.engine.getFenceReason());
                Assert.assertTrue(isCommitTried.get());
                Assert.assertEquals("[]", putsAfterCommit.toString());
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(FOREIGN_OWNER, index.getOwnerInstanceId());
                Assert.assertEquals(foreignSequence.get(), index.getSequence());
                Assert.assertFalse(index.isReleased());
                Assert.assertEquals(0, entry(index, "a").getLastTxn());
            }
        });
    }

    @Test
    public void testPrimaryWithoutADatabaseIdIsRefused() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            putIndex(store, foreignIndex(3, true));
            // A read-only instance mints no database id. The server refuses that setting together with a
            // replication role; an engine that other code builds meets this check before any takeover.
            try (Node node = newNode("b", primaryConfig(), store, TestFilesFacadeImpl.INSTANCE, true)) {
                allowPromotion(node);
                node.service.start();
                awaitRole(node, EngineRole.FENCED);
                Assert.assertEquals("this primary has no database id", node.engine.getFenceReason());
                Assert.assertFalse(node.engine.getDataID().isInitialized());
                Assert.assertEquals(0, store.getPutCount());
                Assert.assertTrue(Files.exists(node.marker()));
                Assert.assertEquals(3, readIndex(store).getSequence());
            }
        });
    }

    @Test
    public void testPromotedNodeThatCatchesUpADropUploadsNothingOfTheTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> watchedPrefix = new AtomicReference<>();
            final AtomicInteger watchedPuts = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                final String prefix = watchedPrefix.get();
                if (op.equals("put") && prefix != null && key.startsWith(prefix)) {
                    watchedPuts.incrementAndGet();
                }
            });
            try (Node a = newNode("a", primaryConfig(), store)) {
                a.service.start();
                awaitRole(a, EngineRole.PRIMARY);
                a.engine.execute("CREATE TABLE x (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                a.engine.execute("INSERT INTO x VALUES ('2024-01-01', 1)");
                awaitUploaded(a, store, "x", 1);
                // a replica follows the table, and stops before the primary drops it
                try (Node b = newNode("b", replicaConfig(), store)) {
                    Assert.assertEquals(1, b.service.syncReplicaOnce());
                }
                a.engine.execute("DROP TABLE x");
                TestUtils.assertEventually(() -> Assert.assertTrue(entry(readIndex(store), "x").isDropped()), 30);
            }
            final String prefix = StoreKeys.tablePrefix(entry(readIndex(store), "x").getKey());
            final int objects = countKeys(store, prefix);
            watchedPrefix.set(prefix);
            // the replica is promoted: it catches the drop up, which marks the table it drops as changed
            try (Node b = newNode("b", primaryConfig(), store)) {
                allowPromotion(b);
                b.service.start();
                awaitRole(b, EngineRole.PRIMARY);
                Assert.assertNull(b.engine.getTableTokenIfExists("x"));
                // a later round has passed the changed table by: the new table is in the store
                b.engine.execute("CREATE TABLE y (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(b, store, "y", 0);
                Assert.assertEquals(0, watchedPuts.get());
                Assert.assertTrue(entry(readIndex(store), "x").isDropped());
            }
            // nor did the stop upload anything of it
            Assert.assertEquals(0, watchedPuts.get());
            Assert.assertEquals(objects, countKeys(store, prefix));
            Assert.assertTrue(readIndex(store).isReleased());
            Assert.assertTrue(entry(readIndex(store), "x").isDropped());
        });
    }

    @Test
    public void testPromotionFencesWithoutATableTheStoreCannotDeliver() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            // The store's index names a live table from its first transaction on, and the store holds none of
            // the table's objects: no create manifest, no transaction log.
            final ReplicationIndex idx = foreignIndex(3, true);
            final IndexTable lost = new IndexTable().of(999, 1_700_000_000_000_000L, "lost~999", "lost", IndexTable.KIND_TABLE, 1_000);
            lost.setFirstTxn(1);
            lost.setLastTxn(2);
            idx.addTable(lost);
            putIndex(store, idx);
            final AtomicInteger manifestRequests = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                if (op.equals("get") && key.equals(StoreKeys.create(lost.getKey()))) {
                    manifestRequests.incrementAndGet();
                }
            });
            try (Node node = newNode("b", primaryConfig(), store)) {
                allowPromotion(node);
                node.service.start();
                // a writable primary without the table would leave the replicas with a table nobody continues
                awaitRole(node, EngineRole.FENCED);
                Assert.assertEquals("tables could not catch up with the object store; see the log", node.engine.getFenceReason());
                // it asked again before it gave up
                Assert.assertEquals(5, manifestRequests.get());
                Assert.assertNull(node.engine.getTableTokenIfExists("lost"));
                Assert.assertEquals(0, store.getPutCount());
                Assert.assertTrue(Files.exists(node.marker()));
                assertSameIndex(idx, readIndex(store));
            }
        });
    }

    @Test
    public void testPromotionWaitsForAnObjectThatIsMissingAtFirst() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            try (Node a = newNode("a", primaryConfig(), store)) {
                a.service.start();
                awaitRole(a, EngineRole.PRIMARY);
                a.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                a.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                a.engine.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                awaitUploaded(a, store, "t", 2);
            }
            // the store shows the index and not yet the table's create manifest, which appears after two misses
            final String createKey = StoreKeys.create(entry(readIndex(store), "t").getKey());
            final byte[] manifest = store.getBytes(createKey);
            Assert.assertNotNull(manifest);
            store.delete(createKey);
            final AtomicInteger requests = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                if (op.equals("get") && key.equals(createKey) && requests.incrementAndGet() == 3) {
                    store.putRaw(createKey, manifest);
                }
            });
            try (Node b = newNode("b", primaryConfig(), store)) {
                allowPromotion(b);
                b.service.start();
                awaitRole(b, EngineRole.PRIMARY);
                Assert.assertTrue(String.valueOf(requests.get()), requests.get() >= 3);
                // writable, with everything the store holds
                Assert.assertEquals(2, b.engine.getTableSequencerAPI().lastTxn(b.engine.verifyTableName("t")));
                b.engine.execute("INSERT INTO t VALUES ('2024-01-03', 3)");
                awaitUploaded(b, store, "t", 3);
                Assert.assertFalse(entry(readIndex(store), "t").isDropped());
            }
        });
    }

    @Test
    public void testRestartWaitsForAMissingPartOfATransactionLogItHolds() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            try (Node node = newNode("p", primaryConfig().setSequencerPartTxnCount(2), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                createUploaded(node, store, "t");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                awaitUploaded(node, store, "t", 2);
            }
            // The node holds as many transactions as the store. Whether they are the same ones, the store cannot
            // say: it lost the part of the transaction log that holds them.
            copyTree(nodeDir("p"), nodeDir("p-then"));
            final ReplicationIndex before = readIndex(store);
            final String partKey = StoreKeys.seqPart(entry(before, "t").getKey(), 0, before.getEpoch());
            final byte[] part = store.getBytes(partKey);
            Assert.assertNotNull(part);
            store.delete(partKey);
            final AtomicInteger requests = new AtomicInteger();
            final AtomicBoolean isPartComing = new AtomicBoolean();
            store.setFaultHook((op, key) -> {
                if (op.equals("get") && key.equals(partKey) && requests.incrementAndGet() == 3 && isPartComing.get()) {
                    store.putRaw(partKey, part);
                }
            });
            try (Node node = newNode("p", primaryConfig(), store)) {
                assertFenced(node, "tables could not catch up with the object store; see the log");
                Assert.assertEquals(5, requests.get());
            }
            assertSameIndex(before, readIndex(store));
            // the same with a local transaction the store does not have yet; this time the part turns up
            for (boolean isAhead : new boolean[]{false, true}) {
                copyTree(nodeDir("p-then"), nodeDir("p"));
                putIndex(store, before);
                store.delete(partKey);
                requests.set(0);
                isPartComing.set(true);
                if (isAhead) {
                    final DefaultTestCairoConfiguration alone = new DefaultTestCairoConfiguration(nodeDir("p") + File.separator + "db", nodeDir("p"));
                    try (CairoEngine engine = new CairoEngine(alone)) {
                        engine.load();
                        engine.execute("INSERT INTO t VALUES ('2024-01-03', 3)");
                    }
                }
                try (Node node = newNode("p", primaryConfig(), store)) {
                    node.service.start();
                    awaitRole(node, EngineRole.PRIMARY);
                    Assert.assertTrue(String.valueOf(requests.get()), requests.get() >= 3);
                    awaitUploaded(node, store, "t", isAhead ? 3 : 2);
                }
            }
        });
    }

    @Test
    public void testRestartWaitsUntilTheTailRepairIsDecided() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String dir;
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                dir = createUploaded(node, store, "t");
            }
            final ReplicationIndex before = readIndex(store);
            // The coordinator cannot see the table's _txn file, which tells what the table applied. Until it can,
            // it does not know which WAL data to write again from the store.
            final AtomicBoolean isTxnHidden = new AtomicBoolean(true);
            final CountDownLatch looks = new CountDownLatch(3);
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public boolean exists(LPSZ path) {
                    if (isTxnHidden.get() && COORDINATOR_THREAD.equals(Thread.currentThread().getName())
                            && Utf8s.containsAscii(path, '/' + dir + '/') && Utf8s.endsWithAscii(path, "/_txn")) {
                        looks.countDown();
                        return false;
                    }
                    return super.exists(path);
                }
            };
            try (Node node = newNode("p", primaryConfig(), store, ff, false)) {
                node.service.start();
                Assert.assertTrue("the node did not look again", looks.await(30, TimeUnit.SECONDS));
                Assert.assertEquals(EngineRole.PRIMARY_CATCHUP, node.engine.getRole());
                assertSameIndex(before, readIndex(store));
                isTxnHidden.set(false);
                awaitRole(node, EngineRole.PRIMARY);
            }
        });
    }

    @Test
    public void testReleaseRefusedByTheStoreLeavesTheLeaseHeld() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicBoolean isRefusing = new AtomicBoolean();
            final AtomicInteger refusals = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                if (isRefusing.get() && op.equals("put") && key.equals(IndexClient.INDEX_KEY)) {
                    refusals.incrementAndGet();
                    throw ObjectStoreException.retryable("injected index write timeout", null);
                }
            });
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "t", 1);
                final ReplicationIndex before = readIndex(store);
                isRefusing.set(true);
                node.service.close();
                // the node uploaded everything, but the one write that would release the lease did not land:
                // the lease stays held until it expires, as after a crash
                Assert.assertEquals(1, refusals.get());
                final ReplicationIndex after = readIndex(store);
                Assert.assertFalse(after.isReleased());
                Assert.assertEquals(before.getSequence(), after.getSequence());
                Assert.assertEquals(node.service.getInstanceId(), after.getOwnerInstanceId());
                Assert.assertEquals(1, entry(after, "t").getLastTxn());
            }
        });
    }

    @Test
    public void testReplicaRetriesAfterAnUnexpectedFailure() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicInteger failures = new AtomicInteger(3);
            final FaultyObjectStore replicaStore = new FaultyObjectStore(store, new FaultyObjectStore.Hook() {
                @Override
                public void before(String op, String key) {
                    // not a store error: a failure nobody foresaw, in the replica's poll of the index
                    if (op.equals("get") && key.equals(IndexClient.INDEX_KEY) && failures.getAndDecrement() > 0) {
                        throw new IllegalStateException("injected unexpected failure");
                    }
                }
            });
            try (Node primary = newNode("p", primaryConfig(), store)) {
                primary.service.start();
                awaitRole(primary, EngineRole.PRIMARY);
                primary.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                primary.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1), ('2024-01-02', 2)");
                awaitUploaded(primary, store, "t", 1);
                try (Node replica = newNode("r", replicaConfig(), replicaStore)) {
                    replica.service.start();
                    // the failed polls did not stop it: it replays the table and keeps following
                    awaitReplayed(replica, "t", 1);
                    Assert.assertTrue(failures.get() < 0);
                    Assert.assertEquals("replica", replica.service.getStatus());
                    primary.engine.execute("INSERT INTO t VALUES ('2024-01-03', 3)");
                    awaitUploaded(primary, store, "t", 2);
                    awaitReplayed(replica, "t", 2);
                    Assert.assertEquals(EngineRole.REPLICA, replica.engine.getRole());
                }
            }
        });
    }

    @Test
    public void testStopDrainsWhenTheNodesClockJumpsAhead() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            // the node's clock, which the lease reads, runs this far ahead of System.nanoTime()
            final AtomicLong clockOffset = new AtomicLong();
            final AtomicBoolean isArmed = new AtomicBoolean();
            final CountDownLatch uploading = new CountDownLatch(1);
            final CountDownLatch stopping = new CountDownLatch(1);
            store.setFaultHook((op, key) -> {
                // the upload of the row waits until the stop has begun
                if (op.equals("put") && key.contains("/wal/") && isArmed.compareAndSet(true, false)) {
                    uploading.countDown();
                    try {
                        Assert.assertTrue(stopping.await(60, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError("interrupted before the stop began");
                    }
                }
            });
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.engine.setNanoClockForTesting(() -> System.nanoTime() + clockOffset.get());
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                isArmed.set(true);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                Assert.assertTrue(uploading.await(60, TimeUnit.SECONDS));
                // as the stop begins, the node's clock jumps an hour ahead: the lease lapses, but the time
                // the stop gives the drain is measured on the system clock
                node.service.setCloseHookForTesting(() -> {
                    clockOffset.addAndGet(TimeUnit.HOURS.toNanos(1));
                    stopping.countDown();
                });
                node.service.close();
                // the stop renewed the lease, drained and released it
                final ReplicationIndex index = readIndex(store);
                Assert.assertTrue(index.isReleased());
                Assert.assertEquals(1, entry(index, "t").getLastTxn());
            }
        });
    }

    @Test
    public void testStopDuringTheCatchUpOfATakeoverLeavesTheStoreAlone() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final ReplicationIndex first;
            try (Node a = newNode("a", primaryConfig(), store)) {
                a.service.start();
                awaitRole(a, EngineRole.PRIMARY);
                a.engine.execute("CREATE TABLE x (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(a, store, "x", 0);
            }
            first = readIndex(store);
            Assert.assertTrue(first.isReleased());
            try (Node a = newNode("a", primaryConfig(), store)) {
                a.service.start();
                awaitRole(a, EngineRole.PRIMARY);
                a.engine.execute("CREATE TABLE y (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                a.engine.execute("INSERT INTO y VALUES ('2024-01-01', 1)");
                a.engine.execute("CREATE TABLE z (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                a.engine.execute("INSERT INTO z VALUES ('2024-01-01', 1)");
                awaitUploaded(a, store, "y", 1);
                awaitUploaded(a, store, "z", 1);
            }
            final ReplicationIndex second = readIndex(store);
            Assert.assertTrue(second.isReleased());
            Assert.assertEquals(3, second.getTables().size());

            // The node decides to take the store over when the index names one table. Before it reads the index
            // its takeover is based on, that index names two more.
            putIndex(store, first);
            final AtomicBoolean isTakingOver = new AtomicBoolean();
            final CountDownLatch replaying = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            store.setFaultHook((op, key) -> {
                if (op.equals("get") && key.endsWith("/create") && COORDINATOR_THREAD.equals(Thread.currentThread().getName())
                        && isTakingOver.compareAndSet(true, false)) {
                    replaying.countDown();
                    holdRequestThroughInterrupts(release);
                }
            });
            try (Node b = newNode("b", primaryConfig(), store)) {
                allowPromotion(b);
                b.service.setTakeoverHookForTesting(() -> {
                    putIndex(store, second);
                    isTakingOver.set(true);
                });
                b.service.start();
                final Thread closer;
                try {
                    // the node is stopped while it replays the first of the two
                    Assert.assertTrue(replaying.await(30, TimeUnit.SECONDS));
                    closer = closeInBackground(b.service);
                } finally {
                    release.countDown();
                }
                closer.join(TimeUnit.SECONDS.toMillis(30));
                Assert.assertFalse(closer.isAlive());
                final boolean hasY = b.engine.getTableTokenIfExists("y") != null;
                final boolean hasZ = b.engine.getTableTokenIfExists("z") != null;
                Assert.assertTrue("y: " + hasY + ", z: " + hasZ, hasY ^ hasZ);
                // it lacks a table of the store, so it leaves the store to its owner and keeps the marker
                Assert.assertEquals(EngineRole.PRIMARY_CATCHUP, b.engine.getRole());
                Assert.assertTrue(Files.exists(b.marker()));
            }
            assertSameIndex(second, readIndex(store));
        });
    }

    @Test
    public void testStopDuringTheCleanersDeletesEndsThemAfterTheBatchInFlight() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> watchedPrefix = new AtomicReference<>();
            final AtomicReference<ReplicationService> service = new AtomicReference<>();
            final AtomicReference<Thread> closer = new AtomicReference<>();
            final AtomicInteger deletes = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                final String prefix = watchedPrefix.get();
                if (op.equals("delete") && prefix != null && key.startsWith(prefix)) {
                    deletes.incrementAndGet();
                    synchronized (closer) {
                        if (closer.get() == null) {
                            // the node is told to stop while the cleaner's first deletes are in flight
                            closer.set(closeInBackground(service.get()));
                        }
                    }
                }
            });
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setSequencerPartTxnCount(2)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20)
                    .setCleanerDroppedTableCooloff(0)
                    .setCleanerDeleteConcurrency(4);
            try (Node node = newNode("p", config, store)) {
                service.set(node.service);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE gone (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int i = 1; i <= 6; i++) {
                    node.engine.execute("INSERT INTO gone VALUES ('2024-01-0" + i + "', " + i + ')');
                    awaitUploaded(node, store, "gone", i);
                }
                final String prefix = StoreKeys.tablePrefix(entry(readIndex(store), "gone").getKey());
                // the create manifest, three log parts and six deltas: more than one batch of four deletes
                Assert.assertTrue(countKeys(store, prefix) > 8);
                watchedPrefix.set(prefix);
                node.engine.execute("DROP TABLE gone");
                TestUtils.assertEventually(() -> Assert.assertNotNull(closer.get()), 30);
                closer.get().join(60_000);
                Assert.assertFalse(closer.get().isAlive());
                // the batch in flight completed, and no batch started after the stop
                Assert.assertEquals(4, deletes.get());
                // the cleaner had taken the table out of the index before it deleted anything; the stop
                // then released the lease
                final ReplicationIndex index = readIndex(store);
                Assert.assertNull(entry(index, "gone"));
                Assert.assertTrue(index.isReleased());
            }
        });
    }

    @Test
    public void testStopRenewsALapsedLeaseAndDrains() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicBoolean isStoreDown = new AtomicBoolean();
            final AtomicReference<ReplicationService> service = new AtomicReference<>();
            final AtomicReference<Thread> closer = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                if (!isStoreDown.get() && closer.get() == null) {
                    return;
                }
                final boolean isIndexWrite = op.equals("put") && key.equals(IndexClient.INDEX_KEY);
                final String thread = Thread.currentThread().getName();
                if (isIndexWrite && LEASE_KEEPER_THREAD.equals(thread)) {
                    // from the outage on, the lease keeper renews nothing: the stop renews the lease itself
                    throw ObjectStoreException.fatal("injected refusal of the lease keeper");
                }
                if (!isStoreDown.get()) {
                    return;
                }
                if (isIndexWrite && COORDINATOR_THREAD.equals(thread) && service.get().getStatus().startsWith("primary, lease lapsed")) {
                    // the node is told to stop while it tries to renew its lapsed lease; the store answers
                    // again from the next request on
                    closer.set(closeInBackground(service.get()));
                    isStoreDown.set(false);
                }
                throw ObjectStoreException.fatal("injected store outage");
            });
            // rows wait for a ten-minute window; the lease lasts 2.5 s
            try (Node node = newNode("p", primaryConfig().setKeepaliveInterval(1_000).setThrottleWindowDuration(600_000), store)) {
                service.set(node.service);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                isStoreDown.set(true);
                TestUtils.assertEventually(() -> Assert.assertNotNull(closer.get()), 30);
                closer.get().join(60_000);
                Assert.assertFalse(closer.get().isAlive());
                // the stop renewed the lease, uploaded the row and released the lease
                final ReplicationIndex index = readIndex(store);
                Assert.assertTrue(index.isReleased());
                Assert.assertEquals(node.service.getInstanceId(), index.getOwnerInstanceId());
                Assert.assertEquals(1, entry(index, "t").getLastTxn());
            }
        });
    }

    @Test
    public void testStopRightAfterTheOwnerWroteAgainEndsTheTakeover() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            putIndex(store, foreignIndex(7, false));
            final AtomicInteger takeovers = new AtomicInteger();
            final AtomicLong getsAtTakeover = new AtomicLong();
            final AtomicReference<Thread> closer = new AtomicReference<>();
            // the owner looks gone after three keepalive intervals of 100 ms
            try (Node node = newNode("b", primaryConfig().setKeepaliveInterval(100), store)) {
                allowPromotion(node);
                node.service.setTakeoverHookForTesting(() -> {
                    takeovers.incrementAndGet();
                    // Before the node reads the index its takeover is based on, the owner turns out to be
                    // alive and renews its lease, and the node is told to stop.
                    putIndex(store, foreignIndex(8, false));
                    closer.set(closeInBackground(node.service));
                    getsAtTakeover.set(store.getGetCount());
                });
                node.service.start();
                TestUtils.assertEventually(() -> Assert.assertNotNull(closer.get()), 30);
                closer.get().join(60_000);
                Assert.assertFalse(closer.get().isAlive());
                // it read the owner's new index once and stopped instead of waiting for the lease again
                Assert.assertEquals(1, takeovers.get());
                Assert.assertEquals(1, store.getGetCount() - getsAtTakeover.get());
                Assert.assertEquals("waiting for lease, owner=" + FOREIGN_OWNER, node.service.getStatus());
                Assert.assertEquals(0, store.getPutCount());
                Assert.assertEquals(EngineRole.PRIMARY_CATCHUP, node.engine.getRole());
                Assert.assertTrue(Files.exists(node.marker()));
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(FOREIGN_OWNER, index.getOwnerInstanceId());
                Assert.assertEquals(8, index.getSequence());
            }
        });
    }

    @Test
    public void testStopThatGivesUpOnADrainUploadKeepsTheLease() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> stuckPrefix = new AtomicReference<>();
            final AtomicReference<Thread> coordinator = new AtomicReference<>();
            final AtomicReference<String> uploadThread = new AtomicReference<>();
            final CountDownLatch never = new CountDownLatch(1);
            store.setFaultHook((op, key) -> {
                if (COORDINATOR_THREAD.equals(Thread.currentThread().getName())) {
                    coordinator.set(Thread.currentThread());
                }
                final String prefix = stuckPrefix.get();
                if (op.equals("put") && prefix != null && key.startsWith(prefix) && stuckPrefix.compareAndSet(prefix, null)) {
                    uploadThread.set(Thread.currentThread().getName());
                    try {
                        // a request that does not return by itself
                        if (!never.await(60, TimeUnit.SECONDS)) {
                            throw new AssertionError("the stop did not interrupt the upload");
                        }
                    } catch (InterruptedException e) {
                        // The stop gave up and shut the pool down. The upload fails only once the
                        // coordinator is gone, which decides on the lease while it still runs.
                        try {
                            coordinator.get().join(60_000);
                        } catch (InterruptedException ignore) {
                            Thread.currentThread().interrupt();
                        }
                        throw ObjectStoreException.retryable("injected request interrupted", e);
                    }
                }
            });
            // rows wait for a ten-minute window, so the stop drains them; it waits 5 s for the coordinator
            try (Node node = newNode("p", primaryConfig().setThrottleWindowDuration(600_000), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                stuckPrefix.set(StoreKeys.tablePrefix(entry(readIndex(store), "t").getKey()) + "wal/");
                node.service.close();
                // the row never reached the store: the stop left the lease to expire
                final ReplicationIndex index = readIndex(store);
                Assert.assertFalse(index.isReleased());
                Assert.assertEquals(node.service.getInstanceId(), index.getOwnerInstanceId());
                Assert.assertEquals(0, entry(index, "t").getLastTxn());
                // the drain round uploaded on a pool thread, and the coordinator, which waited for it, is gone
                Assert.assertEquals("qdb-replication-worker", uploadThread.get());
                Assert.assertFalse(coordinator.get().isAlive());
            }
            // the node kept the row for its next start, which uploads it
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                awaitUploaded(node, store, "t", 1);
            }
        });
    }

    @Test
    public void testStopThatGivesUpOnAStuckUploadKeepsTheLease() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> stuckPrefix = new AtomicReference<>();
            final CountDownLatch stuck = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            store.setFaultHook((op, key) -> {
                final String prefix = stuckPrefix.get();
                if (op.equals("put") && prefix != null && key.startsWith(prefix)) {
                    stuck.countDown();
                    try {
                        // a request that does not return; the interrupt of the stop ends it
                        if (!release.await(60, TimeUnit.SECONDS)) {
                            throw ObjectStoreException.retryable("injected request that never returned", null);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw ObjectStoreException.retryable("injected request interrupted", e);
                    }
                }
            });
            // no keepalive is due during the test, and the stop waits 5 s for the coordinator
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                stuckPrefix.set(StoreKeys.tablePrefix(entry(readIndex(store), "t").getKey()) + "wal/");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                Assert.assertTrue(stuck.await(30, TimeUnit.SECONDS));
                // the coordinator waits for the upload; the stop gives up on it and interrupts it
                node.service.close();
                Assert.assertEquals(0, node.service.getUploadedTxn(node.engine.verifyTableName("t")));
                final ReplicationIndex index = readIndex(store);
                Assert.assertFalse(index.isReleased());
                Assert.assertEquals(node.service.getInstanceId(), index.getOwnerInstanceId());
                Assert.assertEquals(0, entry(index, "t").getLastTxn());
            } finally {
                release.countDown();
            }
            // the node kept the transaction for its next start, which uploads it
            stuckPrefix.set(null);
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                awaitUploaded(node, store, "t", 1);
                Assert.assertEquals(1, entry(readIndex(store), "t").getLastTxn());
            }
        });
    }

    @Test
    public void testStopWhileTheTakeoverCommitFailsEndsTheTakeover() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<ReplicationService> service = new AtomicReference<>();
            final AtomicReference<Thread> closer = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                if (op.equals("put") && key.equals(IndexClient.INDEX_KEY) && closer.get() == null) {
                    // the node is told to stop while its takeover commit is in flight, and the store refuses it
                    closer.set(closeInBackground(service.get()));
                    throw ObjectStoreException.fatal("injected refusal");
                }
            });
            try (Node node = newNode("p", primaryConfig(), store)) {
                service.set(node.service);
                node.service.start();
                TestUtils.assertEventually(() -> Assert.assertNotNull(closer.get()), 30);
                closer.get().join(60_000);
                Assert.assertFalse(closer.get().isAlive());
                // one attempt, and no other after the stop
                Assert.assertEquals(1, store.getPutCount());
                Assert.assertFalse(store.contains(IndexClient.INDEX_KEY));
                Assert.assertEquals(EngineRole.PRIMARY_CATCHUP, node.engine.getRole());
                Assert.assertNull(node.engine.getFenceReason());
                TestUtils.assertContains(node.service.getStatus(), "primary catching up, object store error: ");
                TestUtils.assertContains(node.service.getStatus(), "injected refusal");
            }
        });
    }

    @Test
    public void testStopWhileWaitingForTheLeaseLeavesTheStoreAlone() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            // another primary holds the lease and renewed it a moment ago: the node waits three keepalive
            // intervals, three minutes here, before it takes the store over
            putIndex(store, foreignIndex(7, false));
            final AtomicInteger takeovers = new AtomicInteger();
            try (Node node = newNode("b", primaryConfig(), store)) {
                allowPromotion(node);
                node.service.setTakeoverHookForTesting(takeovers::incrementAndGet);
                node.service.start();
                TestUtils.assertEventually(() -> Assert.assertEquals("waiting for lease, owner=" + FOREIGN_OWNER, node.service.getStatus()), 30);
                node.service.close();
                // it stopped waiting and went no further: no takeover, nothing written, the marker kept
                Assert.assertEquals(0, takeovers.get());
                Assert.assertEquals(0, store.getPutCount());
                Assert.assertEquals(EngineRole.PRIMARY_CATCHUP, node.engine.getRole());
                Assert.assertNull(node.engine.getFenceReason());
                Assert.assertTrue(Files.exists(node.marker()));
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(FOREIGN_OWNER, index.getOwnerInstanceId());
                Assert.assertEquals(7, index.getSequence());
                Assert.assertFalse(index.isReleased());
            }
        });
    }

    @Test
    public void testStopWithALapsedLeaseUploadsNothing() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicBoolean isStoreDown = new AtomicBoolean();
            final AtomicBoolean isRecording = new AtomicBoolean();
            final List<String> requests = Collections.synchronizedList(new ArrayList<>());
            store.setFaultHook((op, key) -> {
                if (isRecording.get()) {
                    requests.add(op + ' ' + key);
                }
                if (isStoreDown.get()) {
                    throw ObjectStoreException.fatal("injected store outage");
                }
            });
            // rows wait for a ten-minute window; the lease lasts 2.5 s
            try (Node node = newNode("p", primaryConfig().setKeepaliveInterval(1_000).setThrottleWindowDuration(600_000), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                isStoreDown.set(true);
                TestUtils.assertEventually(() -> Assert.assertEquals(EngineRole.PRIMARY_CATCHUP, node.engine.getRole()), 30);
                final ReplicationIndex atLapse = readIndex(store);
                isRecording.set(true);
                node.service.close();
                // the stop tried to renew the lease and, refused, uploaded nothing and released nothing
                synchronized (requests) {
                    Assert.assertFalse(requests.isEmpty());
                    for (String request : requests) {
                        Assert.assertEquals("put " + IndexClient.INDEX_KEY, request);
                    }
                }
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(atLapse.getSequence(), index.getSequence());
                Assert.assertFalse(index.isReleased());
                Assert.assertEquals(0, entry(index, "t").getLastTxn());
            }
            // the node kept the row for its next start, which uploads it
            isRecording.set(false);
            isStoreDown.set(false);
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                awaitUploaded(node, store, "t", 1);
            }
        });
    }

    @Test
    public void testStructuralChangeDuringHousekeepingIsUploadedAtOnce() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<Runnable> onHistoryWrite = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                if (op.equals("put") && key.startsWith(StoreKeys.CHECKPOINTS_PREFIX) && COORDINATOR_THREAD.equals(Thread.currentThread().getName())) {
                    final Runnable action = onHistoryWrite.getAndSet(null);
                    if (action != null) {
                        action.run();
                    }
                }
            });
            // between its checks for uploads, the coordinator waits a quarter of the throttle window: 150 s here
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setKeepaliveInterval(600_000)
                    .setThrottleWindowDuration(600_000);
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                // data waits for the throttle window
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                // A structural change commits while the coordinator records a checkpoint, after it checked for
                // uploads and before it waits: the wake-up the change sends finds nobody waiting. The coordinator
                // does not wait, and uploads what the change asks for, with the data before it.
                final TableToken token = node.engine.verifyTableName("t");
                onHistoryWrite.set(() -> node.service.onCommit(token, 2, true));
                node.service.onCheckpointReleased(1_000_000L, new CharSequenceLongHashMap());
                awaitUploaded(node, store, "t", 1);
                Assert.assertNull(onHistoryWrite.get());
            }
        });
    }

    @Test
    public void testTableCreatedOnTwoNodesIsNotTakenForTheStoresTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final String dirName;
            // structure changes wait for the window too, and the window is ten minutes: the table stays local
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setKeepaliveInterval(1_000)
                    .setThrottleWindowDuration(600_000)
                    .setThrottleNonData(true);
            try (Node a = newNode("a", config, store)) {
                a.service.start();
                awaitRole(a, EngineRole.PRIMARY);
                a.engine.execute("CREATE TABLE trades (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                a.engine.execute("INSERT INTO trades VALUES ('2024-01-01', 1)");
                dirName = a.engine.verifyTableName("trades").getDirName();
                a.service.crashForTesting();
            }
            Assert.assertEquals(0, readIndex(store).getTables().size());
            // The next primary creates a table of the same name. It has not seen the other one, so its table
            // gets the same id and the same directory name, and as many transactions.
            try (Node b = newNode("b", primaryConfig().setKeepaliveInterval(1_000), store)) {
                allowPromotion(b);
                b.service.start();
                awaitRole(b, EngineRole.PRIMARY);
                b.engine.execute("CREATE TABLE trades (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                b.engine.execute("INSERT INTO trades VALUES ('2024-01-01', 2)");
                awaitUploaded(b, store, "trades", 1);
                Assert.assertEquals(dirName, b.engine.verifyTableName("trades").getDirName());
            }
            final ReplicationIndex released = readIndex(store);
            Assert.assertTrue(released.isReleased());
            // The first node is asked to take the store back. Its table is not the store's, and to go on with
            // it would end the history of the one the replicas hold.
            try (Node a = newNode("a", primaryConfig(), store)) {
                allowPromotion(a);
                a.service.start();
                awaitRole(a, EngineRole.FENCED);
                TestUtils.assertContains(a.engine.getFenceReason(), " and restart it: [table=trades, dirName="
                        + dirName + ", isWal=true, storeLastTxn=1]");
                Assert.assertTrue(Files.exists(a.marker()));
                assertWriteRefused(a.engine, "INSERT INTO trades VALUES ('2024-01-02', 3)");
            }
            assertSameIndex(released, readIndex(store));
            Assert.assertFalse(entry(readIndex(store), "trades").isDropped());
        });
    }

    @Test
    public void testTableCreatedWhileTheNodeDrainsKeepsTheLeaseHeld() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicReference<String> drainPrefix = new AtomicReference<>();
            final AtomicReference<ReplicatedCairoEngine> engine = new AtomicReference<>();
            final AtomicReference<Throwable> createFailure = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                final String prefix = drainPrefix.get();
                if (op.equals("put") && prefix != null && key.startsWith(prefix) && drainPrefix.compareAndSet(prefix, null)) {
                    // a client creates a table while the stop uploads the last rows
                    final Thread client = new Thread(() -> {
                        try {
                            engine.get().execute("CREATE TABLE late (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                        } catch (Throwable th) {
                            createFailure.set(th);
                        } finally {
                            io.questdb.std.str.Path.clearThreadLocals();
                        }
                    }, "test-client");
                    client.start();
                    try {
                        client.join();
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            // rows wait for a ten-minute window, so the stop drains them
            try (Node node = newNode("p", primaryConfig().setThrottleWindowDuration(600_000), store)) {
                engine.set(node.engine);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                drainPrefix.set(StoreKeys.tablePrefix(entry(readIndex(store), "t").getKey()) + "wal/");
                node.service.close();
                Assert.assertNull(createFailure.get());
                Assert.assertNotNull(node.engine.getTableTokenIfExists("late"));
                // the stop uploaded the row, but not the table created meanwhile: it does not release the lease
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(1, entry(index, "t").getLastTxn());
                Assert.assertNull(entry(index, "late"));
                Assert.assertFalse(index.isReleased());
                Assert.assertEquals(node.service.getInstanceId(), index.getOwnerInstanceId());
            }
            // the next start uploads the table
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                awaitUploaded(node, store, "late", 0);
            }
        });
    }

    @Test
    public void testTableExcludedFromReplicationLaterKeepsItsStoredHistory() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                createUploaded(node, store, "t");
            }
            final String key = entry(readIndex(store), "t").getKey();
            // the setting now makes a system table of it, which stays local to its node
            systemTablePrefix = "t";
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                createUploaded(node, store, "other");
                Assert.assertEquals(key, liveEntry(readIndex(store), "t").getKey());
                Assert.assertEquals(1, liveEntry(readIndex(store), "t").getLastTxn());
            } finally {
                systemTablePrefix = null;
            }
            // and it goes on where it stopped when the setting is back
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                awaitUploaded(node, store, "t", 2);
                Assert.assertEquals(key, liveEntry(readIndex(store), "t").getKey());
            }
        });
    }

    @Test
    public void testTableGoneBeforeItsSetupLeavesNoCloseBehind() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                // the WAL listener reports the close of a segment of a new table and then the table, which is
                // dropped and purged before a round sets its upload up
                final TableToken gone = new TableToken("gone", "gone~999", null, 999, true, false, false);
                node.service.onSegmentClosed(gone, 0, 0, 1);
                Assert.assertEquals(1, node.service.getEarlyCloseTableCount());
                node.service.onTableCreated(gone);
                // the round that uploads a row of a later table began after the table was reported, so it
                // looked at it and found it gone
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                awaitUploaded(node, store, "t", 0);
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "t", 1);
                Assert.assertNull(entry(readIndex(store), "gone"));
                // and forgot the close it kept for the table's uploader
                Assert.assertEquals(0, node.service.getEarlyCloseTableCount());
            }
        });
    }

    @Test
    public void testTakeoverFencesWhenTheStoreChangedToATableItCannotCatchUpWith() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            // the store's previous primary stopped and released its lease
            putIndex(store, foreignIndex(3, true));
            final AtomicInteger takeovers = new AtomicInteger();
            try (Node node = newNode("b", primaryConfig(), store)) {
                allowPromotion(node);
                node.service.setTakeoverHookForTesting(() -> {
                    if (takeovers.incrementAndGet() == 1) {
                        // Before the node reads the index its takeover is based on, the previous primary comes
                        // back, commits a table that it had before an operator enabled replication, and stops
                        // again. The store holds that table from transaction 5: no node can build it from the store.
                        final ReplicationIndex idx = foreignIndex(4, true);
                        final IndexTable legacy = new IndexTable().of(999, 1_700_000_000_000_000L, "legacy~999", "legacy", IndexTable.KIND_TABLE, 1_000);
                        legacy.setFirstTxn(5);
                        legacy.setLastTxn(7);
                        idx.addTable(legacy);
                        putIndex(store, idx);
                    }
                });
                node.service.start();
                awaitRole(node, EngineRole.FENCED);
                Assert.assertEquals("tables could not catch up with the object store; see the log", node.engine.getFenceReason());
                Assert.assertEquals(1, takeovers.get());
                // it wrote nothing, kept its marker for a later attempt, and created no table
                Assert.assertEquals(0, store.getPutCount());
                Assert.assertTrue(Files.exists(node.marker()));
                Assert.assertNull(node.engine.getTableTokenIfExists("legacy"));
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(FOREIGN_OWNER, index.getOwnerInstanceId());
                Assert.assertEquals(4, index.getSequence());
                Assert.assertTrue(index.isReleased());
                assertWriteRefused(node.engine, "CREATE TABLE x (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
        });
    }

    @Test
    public void testUnreadableCreateTimestampBecomesZero() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final SequencerLogFacade ff = new SequencerLogFacade();
            try (Node node = newNode("p", primaryConfig(), store, ff, false)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                // the header of the new table's sequencer log reads as no timestamp
                ff.makeNextUnreadable("/late~");
                node.engine.execute("CREATE TABLE late (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO late VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "late", 1);
                Assert.assertEquals(1, ff.unreadableReads.get());
                // the store keys the table by create timestamp 0
                final IndexTable late = entry(readIndex(store), "late");
                Assert.assertEquals(0, late.getCreateTimestamp());
                final TableToken token = node.engine.verifyTableName("late");
                Assert.assertEquals(IndexTable.key(token.getTableId(), 0), late.getKey());
                Assert.assertTrue(store.contains(StoreKeys.create(late.getKey())));
            }
            // The next start reads the header. An entry that names no create timestamp says nothing about another
            // history: the table goes on with the entry it has.
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("INSERT INTO late VALUES ('2024-01-02', 2)");
                awaitUploaded(node, store, "late", 2);
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(1, index.getTables().size());
                Assert.assertFalse(index.getTables().getQuick(0).isDropped());
                Assert.assertEquals(0, index.getTables().getQuick(0).getCreateTimestamp());
            }
        });
    }

    @Test
    public void testUnreadableSequencerLogDuringTheTakeoverFencesTheNode() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicBoolean isCounting = new AtomicBoolean();
            final AtomicInteger cleanerRuns = new AtomicInteger();
            store.setFaultHook((op, key) -> {
                if (isCounting.get() && op.equals("list") && key.equals(StoreKeys.CHECKPOINTS_PREFIX)) {
                    cleanerRuns.incrementAndGet();
                }
            });
            // Structure changes wait for the window too, and the window is ten minutes: a new table stays
            // local, pass after pass of the coordinator. Each pass ends with a run of the cleaner, which
            // reads the checkpoint histories.
            final ReplicationConfigurationImpl config = primaryConfig()
                    .setKeepaliveInterval(1_000)
                    .setThrottleWindowDuration(600_000)
                    .setThrottleNonData(true)
                    .setCleanerEnabled(true)
                    .setCleanerInterval(20);
            try (Node node = newNode("p", config, store)) {
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE late (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                isCounting.set(true);
                // the second run ends a pass that began after the table existed
                TestUtils.assertEventually(() -> Assert.assertTrue(cleanerRuns.get() >= 2), 30);
                Assert.assertNull(entry(readIndex(store), "late"));
                Assert.assertEquals(-1, node.service.getUploadedTxn(node.engine.verifyTableName("late")));
                node.service.crashForTesting();
            }
            final ReplicationIndex atCrash = readIndex(store);
            Assert.assertEquals(0, atCrash.getTables().size());
            // the restarted node registers the table the store lacks, and cannot open its sequencer log
            final SequencerLogFacade ff = new SequencerLogFacade();
            ff.failNextOpen("/late~");
            try (Node node = newNode("p", primaryConfig(), store, ff, false)) {
                node.service.start();
                awaitRole(node, EngineRole.FENCED);
                final String reason = node.engine.getFenceReason();
                TestUtils.assertContains(reason, "replication coordinator failed: ");
                TestUtils.assertContains(reason, "could not open sequencer log [path=");
                TestUtils.assertContains(reason, "/late~");
                Assert.assertEquals(1, ff.openFailures.get());
                // it never took the store over
                final ReplicationIndex index = readIndex(store);
                Assert.assertEquals(atCrash.getSequence(), index.getSequence());
                Assert.assertEquals(0, index.getTables().size());
            }
        });
    }

    @Test
    public void testUploadRoundWithNothingNewSendsADueKeepalive() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final MemoryObjectStore store = new MemoryObjectStore();
            final AtomicLong clockOffset = new AtomicLong();
            final AtomicReference<Runnable> onHistoryWrite = new AtomicReference<>();
            store.setFaultHook((op, key) -> {
                if (op.equals("put") && key.startsWith(StoreKeys.CHECKPOINTS_PREFIX) && COORDINATOR_THREAD.equals(Thread.currentThread().getName())) {
                    final Runnable action = onHistoryWrite.getAndSet(null);
                    if (action != null) {
                        action.run();
                    }
                }
            });
            try (Node node = newNode("p", primaryConfig(), store)) {
                node.engine.setNanoClockForTesting(() -> System.nanoTime() + clockOffset.get());
                // the lease keeper renews nothing: only the coordinator writes the index
                node.service.setStallLimitForTesting(0);
                node.service.start();
                awaitRole(node, EngineRole.PRIMARY);
                node.engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                node.engine.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                awaitUploaded(node, store, "t", 1);
                final long sequence = readIndex(store).getSequence();
                final TableToken token = node.engine.verifyTableName("t");
                // While the coordinator records a checkpoint, the keepalive interval passes, and a change of the
                // table is reported that brings nothing new to upload. The upload round that follows uploads
                // nothing, and commits the index all the same: the keepalive is due.
                onHistoryWrite.set(() -> {
                    clockOffset.set(TimeUnit.SECONDS.toNanos(61));
                    node.service.onCommit(token, 1, true);
                });
                node.service.onCheckpointReleased(1_000_000L, new CharSequenceLongHashMap());
                TestUtils.assertEventually(() -> Assert.assertEquals(sequence + 1, readIndex(store).getSequence()), 30);
                Assert.assertNull(onHistoryWrite.get());
                Assert.assertEquals(1, entry(readIndex(store), "t").getLastTxn());
                Assert.assertEquals(EngineRole.PRIMARY, node.engine.getRole());
            }
        });
    }

    // lets the node take over a store it does not own or is behind, on its next start
    private static void allowPromotion(Node node) throws IOException {
        Files.createFile(node.marker());
    }

    // starts the node and waits until it fences itself with a reason that holds the given text
    private static void assertFenced(Node node, String reason) throws Exception {
        node.service.start();
        awaitRole(node, EngineRole.FENCED);
        TestUtils.assertContains(node.engine.getFenceReason(), reason);
    }

    // the index names the tables with these keys and no others
    private static void assertListedKeys(MemoryObjectStore store, List<String> keys) {
        final List<String> listed = new ArrayList<>();
        final ReplicationIndex index = readIndex(store);
        for (int i = 0, n = index.getTables().size(); i < n; i++) {
            listed.add(index.getTables().getQuick(i).getKey());
        }
        final List<String> expected = new ArrayList<>(keys);
        Collections.sort(expected);
        Collections.sort(listed);
        Assert.assertEquals(expected, listed);
    }

    // nobody replaced the index
    private static void assertSameIndex(ReplicationIndex expected, ReplicationIndex actual) {
        Assert.assertEquals(new String(expected.encode(), StandardCharsets.UTF_8), new String(actual.encode(), StandardCharsets.UTF_8));
    }

    private static void assertWriteRefused(ReplicatedCairoEngine engine, String sql) throws Exception {
        try {
            engine.execute(sql);
            Assert.fail("expected a read-only refusal: " + sql);
        } catch (CairoException | SqlException e) {
            TestUtils.assertContains(((FlyweightMessageContainer) e).getFlyweightMessage(), CairoException.READ_ONLY_ACCESS_MESSAGE);
        }
    }

    private static void awaitReplayed(Node replica, String table, long txn) throws Exception {
        TestUtils.assertEventually(() -> {
            final TableToken token = replica.engine.getTableTokenIfExists(table);
            Assert.assertNotNull(token);
            Assert.assertEquals(txn, replica.engine.getTableSequencerAPI().lastTxn(token));
        }, 30);
    }

    private static void awaitRole(Node node, EngineRole role) throws Exception {
        TestUtils.assertEventually(() -> Assert.assertEquals(role, node.engine.getRole()), 30);
    }

    // Waits until the index in the store names the table's transactions up to txn. The uploader of a new
    // table reports transaction 0 before the store holds the table, so the index is what counts.
    private static void awaitUploaded(Node node, MemoryObjectStore store, String table, long txn) throws Exception {
        TestUtils.assertEventually(() -> {
            final IndexTable entry = entry(readIndex(store), table);
            Assert.assertNotNull(entry);
            Assert.assertEquals(txn, entry.getLastTxn());
            Assert.assertEquals(txn, node.service.getUploadedTxn(node.engine.verifyTableName(table)));
        }, 30);
    }

    private static CheckpointHistory.Checkpoint checkpoint(IndexTable t, long seqTxn) {
        final CheckpointHistory.Checkpoint c = new CheckpointHistory.Checkpoint(seqTxn * 1_000_000L);
        c.addTable(t.getDirName(), t.getCreateTimestamp(), seqTxn);
        return c;
    }

    // how many checkpoints the history under the key holds; 0 when there is none
    private static int checkpointCount(MemoryObjectStore store, String key) {
        final byte[] text = readObject(store, key);
        return text == null ? 0 : CheckpointHistory.decode(text, 0, text.length).getCheckpoints().size();
    }

    // runs close() on a thread of its own and returns once close() has told the coordinator to stop
    private static Thread closeInBackground(ReplicationService service) {
        final CountDownLatch stopping = new CountDownLatch(1);
        service.setCloseHookForTesting(stopping::countDown);
        final Thread closer = new Thread(() -> {
            try {
                service.close();
            } finally {
                io.questdb.std.str.Path.clearThreadLocals();
            }
        }, "test-closer");
        closer.start();
        try {
            if (!stopping.await(30, TimeUnit.SECONDS)) {
                throw new AssertionError("close() did not begin");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for close() to begin", e);
        }
        return closer;
    }

    // lets the node end the stored histories of the tables with these directory names
    private static void confirmEndOfHistory(Node node, String... dirNames) throws IOException {
        Files.writeString(node.confirmation(), String.join("\n", dirNames));
    }

    private static void convertTable(String node, String table, String type) throws Exception {
        convertTables(node, List.of(table), type);
    }

    // changes the type of tables of a stopped node while replication is off: the next load of the database,
    // which this runs too, converts them
    private static void convertTables(String node, List<String> tables, String type) throws Exception {
        final String dir = nodeDir(node);
        final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(dir + File.separator + "db", dir);
        try (CairoEngine engine = new CairoEngine(configuration)) {
            engine.load();
            for (String table : tables) {
                engine.execute("ALTER TABLE " + table + " SET TYPE " + type);
            }
        }
        try (CairoEngine engine = new CairoEngine(configuration)) {
            engine.load();
            for (String table : tables) {
                Assert.assertEquals(type.equals("WAL"), engine.verifyTableName(table).isWal());
            }
        }
    }

    private static void copyTree(String from, String to) throws IOException {
        TestUtils.removeTestPath(to);
        final java.nio.file.Path src = Paths.get(from);
        final java.nio.file.Path dst = Paths.get(to);
        try (Stream<java.nio.file.Path> files = Files.walk(src)) {
            for (java.nio.file.Path f : (Iterable<java.nio.file.Path>) files::iterator) {
                final java.nio.file.Path target = dst.resolve(src.relativize(f).toString());
                if (Files.isDirectory(f)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(f, target, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    // a table "t" the store holds one transaction of, converted on its stopped primary since; returns its directory name
    private static String createConvertedTable(MemoryObjectStore store, String nodeName, String type) throws Exception {
        final String dir;
        try (Node node = newNode(nodeName, primaryConfig(), store)) {
            node.service.start();
            awaitRole(node, EngineRole.PRIMARY);
            dir = createUploaded(node, store, "t");
        }
        convertTable(nodeName, "t", type);
        return dir;
    }

    // creates a table with one row, waits until the store holds both and returns its directory name
    private static String createUploaded(Node node, MemoryObjectStore store, String table) throws Exception {
        node.engine.execute("CREATE TABLE " + table + " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        node.engine.execute("INSERT INTO " + table + " VALUES ('2024-01-01', 1)");
        awaitUploaded(node, store, table, 1);
        return node.engine.verifyTableName(table).getDirName();
    }

    private static int countKeys(MemoryObjectStore store, String prefix) {
        return store.keys(k -> k.startsWith(prefix)).size();
    }

    // the entry of the oldest table of that name, or null, also when there is no index
    private static IndexTable entry(ReplicationIndex index, String tableName) {
        if (index == null) {
            return null;
        }
        for (int i = 0, n = index.getTables().size(); i < n; i++) {
            final IndexTable t = index.getTables().getQuick(i);
            if (t.getTableName().equals(tableName)) {
                return t;
            }
        }
        return null;
    }

    // the store's object for the bytes, as the replication services write them
    private static byte[] envelope(byte[] text) {
        try (NativeBuffer raw = new NativeBuffer(); ObjectEnvelope envelope = new ObjectEnvelope()) {
            raw.putBytes(text, 0, text.length);
            final ByteSink sink = new ByteSink();
            envelope.encode(raw.ptr(), raw.size(), 1, false, sink);
            return sink.toByteArray();
        }
    }

    // an index that another node wrote: its lease, and the database the store belongs to
    private static ReplicationIndex foreignIndex(long sequence, boolean isReleased) {
        final ReplicationIndex idx = new ReplicationIndex();
        idx.setDataId(DATA_ID_HI, DATA_ID_LO);
        idx.setOwner(FOREIGN_OWNER, 3, 1_700_000_000_000_000L, sequence, isReleased);
        return idx;
    }

    // holds a store request until the latch opens, through any interrupt, which the thread keeps
    private static void holdRequestThroughInterrupts(CountDownLatch latch) {
        boolean isInterrupted = false;
        try {
            while (true) {
                try {
                    if (!latch.await(60, TimeUnit.SECONDS)) {
                        throw new AssertionError("the test did not release the request");
                    }
                    return;
                } catch (InterruptedException e) {
                    isInterrupted = true;
                }
            }
        } finally {
            if (isInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // the entry of the table of that name that is not dropped, or null
    private static IndexTable liveEntry(ReplicationIndex index, String tableName) {
        for (int i = 0, n = index.getTables().size(); i < n; i++) {
            final IndexTable t = index.getTables().getQuick(i);
            if (t.getTableName().equals(tableName) && !t.isDropped()) {
                return t;
            }
        }
        return null;
    }

    private static Node newNode(String name, ReplicationConfigurationImpl config, ObjectStore store) {
        return newNode(name, config, store, TestFilesFacadeImpl.INSTANCE, false);
    }

    // an engine and its replication service, wired as ServerMain wires them; the caller starts the service
    private static Node newNode(String name, ReplicationConfigurationImpl config, ObjectStore store, FilesFacade ff, boolean isReadOnly) {
        final String dir = nodeDir(name);
        TestUtils.createTestPath(dir + File.separator + "db");
        final DefaultTestCairoConfiguration configuration = new DefaultTestCairoConfiguration(dir + File.separator + "db", dir) {
            @Override
            public int getCommitMode() {
                return CommitMode.NOSYNC;
            }

            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }

            @Override
            public CharSequence getSystemTableNamePrefix() {
                return systemTablePrefix != null ? systemTablePrefix : super.getSystemTableNamePrefix();
            }

            @Override
            public boolean isReadOnlyInstance() {
                return isReadOnly;
            }
        };
        final ReplicatedCairoEngine engine = new ReplicatedCairoEngine(configuration, new QdbrWalLocker(), failure -> {
        }, config);
        ReplicationService service = null;
        try {
            service = new ReplicationService(engine, store);
            // before completeInit(): no sequencer may open without the replication WAL policy
            service.installHooks();
            engine.completeInit();
            engine.load();
            engine.buildViewGraphs();
            return new Node(dir, engine, service);
        } catch (Throwable th) {
            Misc.free(service);
            engine.close();
            throw th;
        }
    }

    private static String nodeDir(String name) {
        return root + File.separator + name;
    }

    // a primary that writes the index only when it has something to commit: within a test, no keepalive
    // is due and the lease keeper renews nothing, unless the test shortens the interval; the stop waits
    // 5 s for its coordinator
    private static ReplicationConfigurationImpl primaryConfig() {
        return new ReplicationConfigurationImpl()
                .setRole(ReplicationRole.PRIMARY)
                .setKeepaliveInterval(60_000)
                .setThrottleWindowDuration(10)
                .setRetryInterval(10)
                .setRequestBaseTimeout(100)
                .setCleanerEnabled(false);
    }

    // the checkpoint history of a backup instance, which keeps the given checkpoints
    private static void putCheckpointHistory(MemoryObjectStore store, CheckpointHistory.Checkpoint... checkpoints) {
        final CheckpointHistory history = new CheckpointHistory();
        for (CheckpointHistory.Checkpoint c : checkpoints) {
            history.add(c);
        }
        store.putRaw(StoreKeys.checkpointHistory("backup"), envelope(history.encode()));
    }

    // replaces the index as another writer would, past the store's fault hook and conditions
    private static void putIndex(MemoryObjectStore store, ReplicationIndex idx) {
        store.putRaw(IndexClient.INDEX_KEY, envelope(idx.encode()));
    }

    // the index the store holds, read past its fault hook
    private static ReplicationIndex readIndex(MemoryObjectStore store) {
        final byte[] text = readObject(store, IndexClient.INDEX_KEY);
        return text != null ? ReplicationIndex.decode(text, 0, text.length) : null;
    }

    // the node releases a checkpoint that holds the table at the transaction; returns once the store has the record
    private static void recordCheckpoint(Node node, MemoryObjectStore store, String dirName, long seqTxn) throws Exception {
        final String key = StoreKeys.checkpointHistory(node.service.getInstanceId());
        final int count = checkpointCount(store, key);
        final CharSequenceLongHashMap tables = new CharSequenceLongHashMap();
        tables.put(dirName, seqTxn);
        node.service.onCheckpointReleased(1_000_000L * seqTxn, tables);
        TestUtils.assertEventually(() -> Assert.assertEquals(count + 1, checkpointCount(store, key)), 30);
    }

    // the content of an object the replication services wrote, read past the store's fault hook; null when absent
    private static byte[] readObject(MemoryObjectStore store, String key) {
        final byte[] stored = store.getBytes(key);
        if (stored == null) {
            return null;
        }
        try (NativeBuffer raw = new NativeBuffer(); ObjectEnvelope envelope = new ObjectEnvelope()) {
            envelope.decode(stored, stored.length, raw);
            final byte[] text = new byte[(int) raw.size()];
            Unsafe.copyMemory(null, raw.ptr(), text, Unsafe.BYTE_OFFSET, text.length);
            return text;
        }
    }

    private static ReplicationConfigurationImpl replicaConfig() {
        return new ReplicationConfigurationImpl()
                .setRole(ReplicationRole.REPLICA)
                .setReplicaPollInterval(10)
                .setRetryInterval(10)
                .setRequestBaseTimeout(100);
    }

    // runs the action on a thread whose interrupt is set; true when the interrupt is still set afterwards
    private static boolean runInterrupted(Runnable action) throws InterruptedException {
        final AtomicBoolean isStillInterrupted = new AtomicBoolean();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread thread = new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                action.run();
            } catch (Throwable th) {
                failure.set(th);
            } finally {
                isStillInterrupted.set(Thread.interrupted());
                io.questdb.std.str.Path.clearThreadLocals();
            }
        }, "test-interrupted-caller");
        thread.start();
        thread.join(60_000);
        Assert.assertFalse(thread.isAlive());
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
        return isStillInterrupted.get();
    }

    // the transaction log parts of a table in the store
    private static String seqPrefix(ReplicationIndex index, String tableName) {
        return StoreKeys.tablePrefix(entry(index, tableName).getKey()) + "seq/";
    }

    // the operator deletes the marker, and takes back the promotion it allowed
    private static void withdrawPromotion(Node node) {
        try {
            Files.delete(node.marker());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static final class Node implements QuietCloseable {
        private final String dir;
        private final ReplicatedCairoEngine engine;
        private final ReplicationService service;

        private Node(String dir, ReplicatedCairoEngine engine, ReplicationService service) {
            this.dir = dir;
            this.engine = engine;
            this.service = service;
        }

        @Override
        public void close() {
            // ServerMain frees the service first: the engine outlives it
            Misc.free(service);
            Misc.free(engine);
        }

        // the file that names the tables whose stored history is to end
        private java.nio.file.Path confirmation() {
            return Paths.get(dir, ReplicationService.END_TABLE_HISTORY_FILE);
        }

        // the file that allows one promotion
        private java.nio.file.Path marker() {
            return Paths.get(dir, ReplicationService.MIGRATE_PRIMARY_FILE);
        }
    }

    // fails, or makes unreadable, the next sequencer log that the replication coordinator opens for
    // reading in a table directory whose name holds the given text; or fails every such open
    private static final class SequencerLogFacade extends TestFilesFacadeImpl {
        private final AtomicInteger openFailures = new AtomicInteger();
        private final AtomicInteger unreadableReads = new AtomicInteger();
        private volatile boolean isOpenFailing;
        private volatile boolean isOpenFailingAlways;
        private volatile String tableDirPart;
        private volatile long unreadableFd = -1;

        @Override
        public boolean close(long fd) {
            if (fd == unreadableFd) {
                unreadableFd = -1;
            }
            return super.close(fd);
        }

        @Override
        public long openRO(LPSZ name) {
            final String part = tableDirPart;
            if (part == null || !COORDINATOR_THREAD.equals(Thread.currentThread().getName())
                    || !Utf8s.containsAscii(name, part) || !Utf8s.endsWithAscii(name, SEQUENCER_LOG)) {
                return super.openRO(name);
            }
            if (!isOpenFailingAlways) {
                tableDirPart = null;
            }
            if (isOpenFailing) {
                openFailures.incrementAndGet();
                return -1;
            }
            final long fd = super.openRO(name);
            unreadableFd = fd;
            return fd;
        }

        @Override
        public long readNonNegativeLong(long fd, long offset) {
            if (fd == unreadableFd) {
                unreadableReads.incrementAndGet();
                return -1;
            }
            return super.readNonNegativeLong(fd, offset);
        }

        private void failNextOpen(String tableDirPart) {
            isOpenFailing = true;
            isOpenFailingAlways = false;
            this.tableDirPart = tableDirPart;
        }

        private void failOpens(String tableDirPart) {
            isOpenFailing = true;
            isOpenFailingAlways = true;
            this.tableDirPart = tableDirPart;
        }

        private void makeNextUnreadable(String tableDirPart) {
            isOpenFailing = false;
            isOpenFailingAlways = false;
            this.tableDirPart = tableDirPart;
        }

        private void stopFailing() {
            tableDirPart = null;
        }
    }
}
