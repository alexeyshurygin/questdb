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

import io.questdb.PropertyKey;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.replication.ReplicatedCairoEngine.EngineRole;
import io.questdb.std.str.StringSink;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * A replica holds its tables under the table ids of the primary, and their WAL segments under the WAL
 * ids of the primary's writers, none of which its own id generators handed out. When it becomes the
 * primary, the ids it hands out must be above all of them: a table id used twice names two tables in
 * the object store, and a WAL id used twice makes a writer append to a WAL directory that another
 * node wrote.
 * <p>
 * The replica raises both generators with {@code IDGenerator.ensureAtLeast()} as it applies what the
 * primary shipped. A promotion is a restart, so the raised floor has to be in the id file, under
 * every commit mode: {@code nosync} has an id generator of its own, without a cached batch.
 */
public class ReplicationIdReuseTest extends AbstractReplicationTest {
    private static final long DAY_MICROS = 86_400_000_000L;
    // 2024-01-01T00:00:00Z
    private static final long START_MICROS = 1_704_067_200_000_000L;

    @Test
    public void testPromotedReplicaNeverReusesIdsAsync() throws Exception {
        run("async");
    }

    @Test
    public void testPromotedReplicaNeverReusesIdsNoSync() throws Exception {
        run("nosync");
    }

    @Test
    public void testPromotedReplicaNeverReusesIdsSync() throws Exception {
        run("sync");
    }

    private static long scalar(TestServerMain server, String sql) {
        final StringSink sink = new StringSink();
        try {
            TestUtils.printSql(server.getEngine(), server.getSqlExecutionContext(), sql, sink);
        } catch (Exception e) {
            throw new AssertionError(sql, e);
        }
        final String[] lines = sink.toString().split("\n");
        Assert.assertEquals(sql, 2, lines.length);
        return Long.parseLong(lines[1]);
    }

    /**
     * Commits one row through each of three WAL writers that are open at the same time, so that the
     * node takes three WAL ids for the table, and returns the last sequencer transaction.
     */
    private static long writeThroughThreeWals(TestServerMain server, int day) {
        final TableToken token = server.getEngine().verifyTableName("t");
        try (WalWriter w1 = server.getEngine().getWalWriter(token);
             WalWriter w2 = server.getEngine().getWalWriter(token);
             WalWriter w3 = server.getEngine().getWalWriter(token)) {
            int n = 0;
            for (WalWriter w : new WalWriter[]{w1, w2, w3}) {
                final TableWriter.Row row = w.newRow(START_MICROS + (day + n) * DAY_MICROS);
                row.putLong(1, day + n);
                row.append();
                w.commit();
                n++;
            }
        }
        return server.getEngine().getTableSequencerAPI().lastTxn(token);
    }

    private void run(String commitMode) throws Exception {
        final String commit = PropertyKey.CAIRO_COMMIT_MODE.getPropertyPath() + '=' + commitMode;
        TestUtils.assertMemoryLeak(() -> {
            final String a = nodeRoot("a");
            final String b = nodeRoot("b");
            writeConfiguration(a, "primary", commit);
            writeConfiguration(b, "replica", commit);
            long maxTableId;
            long maxWalId;
            long lastTxn;
            try (TestServerMain nodeA = start(a); TestServerMain nodeB = start(b)) {
                awaitRole(nodeA, EngineRole.PRIMARY);
                awaitRole(nodeB, EngineRole.REPLICA);
                // tables created and dropped move the primary's table ids ahead of the replica's own
                for (int i = 0; i < 5; i++) {
                    nodeA.execute("CREATE TABLE gone" + i + " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    nodeA.execute("DROP TABLE gone" + i);
                }
                nodeA.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                nodeA.execute("CREATE TABLE u (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                nodeA.execute("INSERT INTO u VALUES ('2024-01-01', 1)");
                lastTxn = writeThroughThreeWals(nodeA, 0);
                lastTxn = Math.max(lastTxn, writeThroughThreeWals(nodeA, 3));
                awaitSame(nodeA, nodeB, "t");
                awaitSame(nodeA, nodeB, "u");

                final TableToken t = nodeA.getEngine().verifyTableName("t");
                final TableToken u = nodeA.getEngine().verifyTableName("u");
                // the replica keeps the primary's identities
                Assert.assertEquals(t, nodeB.getEngine().verifyTableName("t"));
                Assert.assertEquals(u, nodeB.getEngine().verifyTableName("u"));
                maxTableId = Math.max(t.getTableId(), u.getTableId());
                maxWalId = scalar(nodeA, "SELECT max(walId) FROM wal_transactions('t')");
                // three writers at a time: the primary used at least three WAL ids
                Assert.assertTrue("maxWalId=" + maxWalId, maxWalId >= 3);
                Assert.assertEquals(maxWalId, scalar(nodeB, "SELECT max(walId) FROM wal_transactions('t')"));
            }

            // promote b: restart it as the primary. Then restart it once more: no restart brings an id back
            writeConfiguration(b, "primary", commit);
            allowPromotion(b);
            for (int round = 0; round < 2; round++) {
                try (TestServerMain nodeB = start(b)) {
                    awaitRole(nodeB, EngineRole.PRIMARY);
                    final String created = "n" + round;
                    nodeB.execute("CREATE TABLE " + created + " (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    final long tableId = nodeB.getEngine().verifyTableName(created).getTableId();
                    Assert.assertTrue("table id reused [id=" + tableId + ", max=" + maxTableId + ']', tableId > maxTableId);
                    maxTableId = tableId;

                    final long newLastTxn = writeThroughThreeWals(nodeB, 6 + 3 * round);
                    Assert.assertEquals(lastTxn + 3, newLastTxn);
                    final long minNewWalId = scalar(nodeB, "SELECT min(walId) FROM wal_transactions('t') WHERE sequencerTxn > " + lastTxn);
                    Assert.assertTrue("WAL id reused [id=" + minNewWalId + ", max=" + maxWalId + ']', minNewWalId > maxWalId);
                    // each of the three writers has an id of its own
                    Assert.assertEquals(3, scalar(nodeB, "SELECT count_distinct(walId) FROM wal_transactions('t') WHERE sequencerTxn > " + lastTxn));
                    maxWalId = scalar(nodeB, "SELECT max(walId) FROM wal_transactions('t')");
                    lastTxn = newLastTxn;
                    awaitApplied(nodeB, "t");
                    awaitUploaded(nodeB, "t");
                    awaitUploaded(nodeB, created);
                }
            }

            // the former primary rejoins as a replica: b's WALs land next to the ones it wrote itself
            writeConfiguration(a, "replica", commit);
            try (TestServerMain nodeB = start(b); TestServerMain nodeA = start(a)) {
                awaitRole(nodeB, EngineRole.PRIMARY);
                awaitRole(nodeA, EngineRole.REPLICA);
                awaitSame(nodeB, nodeA, "t");
                awaitSame(nodeB, nodeA, "u");
                awaitSame(nodeB, nodeA, "n0");
                awaitSame(nodeB, nodeA, "n1");
                Assert.assertEquals(12, scalar(nodeA, "SELECT count() FROM t"));
                Assert.assertEquals(nodeB.getEngine().verifyTableName("n1"), nodeA.getEngine().verifyTableName("n1"));
                Assert.assertEquals(maxWalId, scalar(nodeA, "SELECT max(walId) FROM wal_transactions('t')"));
            }
        });
    }
}
