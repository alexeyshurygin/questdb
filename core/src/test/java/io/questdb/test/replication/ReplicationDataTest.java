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
import io.questdb.cairo.wal.WalUtils;
import io.questdb.griffin.SqlException;
import io.questdb.replication.ReplicatedCairoEngine;
import io.questdb.replication.ReplicatedCairoEngine.EngineRole;
import io.questdb.replication.ReplicationService;
import io.questdb.replication.ReplicationWalDirectoryPolicy;
import io.questdb.replication.StoreKeys;
import io.questdb.replication.codec.IndexTable;
import io.questdb.replication.codec.ReplicationIndex;
import io.questdb.std.Rnd;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Data shapes through replication: every column type, schema changes, WAL segment and transaction
 * log part rollover, concurrent writers, and tables that existed before replication.
 */
public class ReplicationDataTest extends AbstractReplicationTest {

    @Test
    public void testAllColumnTypesAndSchemaChanges() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String r = nodeRoot("r");
            writeConfiguration(p, "primary");
            writeConfiguration(r, "replica");
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("""
                        CREATE TABLE types (
                            ts TIMESTAMP, b BOOLEAN, bt BYTE, sh SHORT, ch CHAR, i INT, l LONG, f FLOAT, d DOUBLE,
                            s STRING, vc VARCHAR, sym SYMBOL, dt DATE, tn TIMESTAMP_NS, u UUID, ip IPV4, l256 LONG256,
                            g1 GEOHASH(5b), g2 GEOHASH(3c), g4 GEOHASH(6c), g8 GEOHASH(12c), bin BINARY,
                            dec8 DECIMAL(2, 1), dec16 DECIMAL(4, 2), dec32 DECIMAL(9, 3), dec64 DECIMAL(18, 4),
                            dec128 DECIMAL(38, 5), dec256 DECIMAL(76, 6), arr DOUBLE[], arr2 DOUBLE[][]
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
                for (int batch = 0; batch < 5; batch++) {
                    primary.execute("""
                            INSERT INTO types SELECT
                                timestamp_sequence('2024-01-0%d', 7_000_000_000), rnd_boolean(), rnd_byte(), rnd_short(), rnd_char(),
                                rnd_int(0, 1000, 2), rnd_long(0, 100000, 2), rnd_float(2), rnd_double(2), rnd_str(3, 20, 2),
                                rnd_varchar(1, 40, 2), rnd_symbol(20, 1, 8, 2), rnd_date(), rnd_timestamp('2020-01-01'::timestamp_ns, '2030-01-01'::timestamp_ns, 2),
                                rnd_uuid4(2), rnd_ipv4(), rnd_long256(), rnd_geohash(5), rnd_geohash(15), rnd_geohash(30), rnd_geohash(60),
                                rnd_bin(1, 30, 2), rnd_decimal(2, 1, 2), rnd_decimal(4, 2, 2), rnd_decimal(9, 3, 2), rnd_decimal(18, 4, 2),
                                rnd_decimal(38, 5, 2), rnd_decimal(76, 6, 2), rnd_double_array(1, 2), rnd_double_array(2, 2)
                            FROM long_sequence(200)""".formatted(batch + 1));
                }
                primary.execute("ALTER TABLE types ADD COLUMN added LONG");
                primary.execute("INSERT INTO types (ts, l, added) VALUES ('2024-02-01', 1, 2)");
                primary.execute("ALTER TABLE types RENAME COLUMN added TO renamed");
                primary.execute("ALTER TABLE types DROP COLUMN bin");
                primary.execute("ALTER TABLE types ALTER COLUMN i TYPE LONG");
                primary.execute("ALTER TABLE types DEDUP ENABLE UPSERT KEYS(ts)");
                primary.execute("INSERT INTO types (ts, l, renamed) VALUES ('2024-02-01', 3, 4), ('2024-02-02', 5, 6)");
                primary.execute("UPDATE types SET vc = 'updated', renamed = 7 WHERE ts >= '2024-02-01'");
                primary.execute("ALTER TABLE types DROP PARTITION LIST '2024-01-01'");
                awaitSame(primary, replica, "types");

                primary.execute("CREATE TABLE trunc (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                primary.execute("INSERT INTO trunc VALUES ('2024-01-01', 1), ('2024-01-02', 2)");
                primary.execute("TRUNCATE TABLE trunc");
                primary.execute("INSERT INTO trunc VALUES ('2024-01-03', 3)");
                awaitSame(primary, replica, "trunc");
            }
        });
    }

    @Test
    public void testExistingTableNeedsCheckpointCopy() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String r = nodeRoot("r");
            // the table exists before replication is turned on
            writeConfiguration(p, "none");
            try (TestServerMain plain = start(p)) {
                plain.execute("CREATE TABLE old (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                plain.execute("INSERT INTO old VALUES ('2024-01-01', 1), ('2024-01-02', 2)");
                awaitApplied(plain, "old");
            }
            writeConfiguration(p, "primary");
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("INSERT INTO old VALUES ('2024-01-03', 3)");
                awaitApplied(primary, "old");
                writeConfiguration(r, "replica");
                // an empty replica cannot build the table from the store: its history starts later
                try (TestServerMain replica = start(r)) {
                    awaitRole(replica, EngineRole.REPLICA);
                    Thread.sleep(1_000);
                    Assert.assertNull(replica.getEngine().getTableTokenIfExists("old"));
                }
            }
            // bootstrap the replica from a copy of the primary's database, then it follows
            TestUtils.removeTestPath(r + File.separator + "db");
            copyDirectory(Paths.get(p, "db"), Paths.get(r, "db"));
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                awaitRole(replica, EngineRole.REPLICA);
                primary.execute("INSERT INTO old VALUES ('2024-01-04', 4)");
                awaitSame(primary, replica, "old");
                replica.assertSql("SELECT count() n FROM old", "n\n4\n");
            }
        });
    }

    @Test
    public void testReplicatedTableIsNotConvertedToNonWal() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String r = nodeRoot("r");
            final Path convertFile;
            writeConfiguration(p, "primary");
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                primary.execute("CREATE TABLE local (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                primary.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                convertFile = Paths.get(p, "db", primary.getEngine().verifyTableName("t").getDirName(), WalUtils.CONVERT_FILE_NAME);
                // the conversion would delete the sequencer and the WAL the store continues from
                try {
                    primary.getEngine().execute("ALTER TABLE t SET TYPE BYPASS WAL", primary.getSqlExecutionContext());
                    Assert.fail("a primary accepted the conversion of a replicated table");
                } catch (SqlException e) {
                    TestUtils.assertEquals("cannot convert a replicated table to non-WAL, drop and create the table again instead", e.getFlyweightMessage());
                    Assert.assertEquals("ALTER TABLE ".length(), e.getPosition());
                }
                Assert.assertFalse(Files.exists(convertFile));
                // a request for the type the table has cancels a pending one and stays allowed, and so
                // does the conversion of a table that is not replicated
                primary.execute("ALTER TABLE t SET TYPE WAL");
                primary.execute("ALTER TABLE local SET TYPE WAL");
                primary.execute("ALTER TABLE local SET TYPE BYPASS WAL");
                awaitApplied(primary, "t");
                awaitUploaded(primary, "t");
            }
            // a run with replication off accepts the request, which a start acts on
            writeConfiguration(p, "none");
            try (TestServerMain plain = start(p)) {
                plain.execute("ALTER TABLE t SET TYPE BYPASS WAL");
                Assert.assertTrue(Files.exists(convertFile));
            }
            // a start with replication on cancels it: the table stays a WAL table and keeps replicating
            writeConfiguration(p, "primary");
            writeConfiguration(r, "replica");
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                awaitRole(replica, EngineRole.REPLICA);
                Assert.assertFalse(Files.exists(convertFile));
                primary.assertSql("SELECT walEnabled FROM tables() WHERE table_name = 't'", "walEnabled\ntrue\n");
                primary.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                awaitSame(primary, replica, "t");
                replica.assertSql("SELECT count() n FROM t", "n\n2\n");
                final IndexTable entry = liveEntry(readIndex(), "t");
                Assert.assertEquals(1, entry.getFirstTxn());
                Assert.assertEquals(2, entry.getLastTxn());
            }
        });
    }

    @Test
    public void testRolloverPartsAndConcurrentWriters() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String r = nodeRoot("r");
            final String[] small = {
                    PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT.getPropertyPath() + "=25",
                    PropertyKey.REPLICATION_PRIMARY_SEQUENCER_PART_TXN_COUNT.getPropertyPath() + "=3"
            };
            writeConfiguration(p, "primary", small);
            writeConfiguration(r, "replica");
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("CREATE TABLE a (ts TIMESTAMP, w INT, v LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY HOUR WAL");
                primary.execute("CREATE TABLE b (ts TIMESTAMP, w INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY HOUR WAL");
                final int writers = 4;
                final CyclicBarrier barrier = new CyclicBarrier(writers);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final Thread[] threads = new Thread[writers];
                for (int w = 0; w < writers; w++) {
                    final int writer = w;
                    threads[w] = new Thread(() -> {
                        try {
                            barrier.await();
                            final Rnd rnd = new Rnd(writer, writer + 7);
                            for (int i = 0; i < 20; i++) {
                                final String table = (i + writer) % 2 == 0 ? "a" : "b";
                                final StringBuilder sql = new StringBuilder("INSERT INTO ").append(table).append(" VALUES ");
                                final int rows = 1 + rnd.nextInt(40);
                                for (int j = 0; j < rows; j++) {
                                    if (j > 0) {
                                        sql.append(',');
                                    }
                                    final long ts = 1_704_067_200_000_000L + (long) rnd.nextInt(72) * 3_600_000_000L + rnd.nextInt(1_000_000);
                                    sql.append('(').append(ts).append("::timestamp, ").append(writer).append(", ");
                                    if (table.equals("a")) {
                                        sql.append(rnd.nextLong()).append(", 'sym").append(rnd.nextInt(30)).append("')");
                                    } else {
                                        sql.append('\'').append("v").append(rnd.nextInt()).append("')");
                                    }
                                }
                                primary.execute(sql.toString());
                            }
                        } catch (Throwable th) {
                            failure.compareAndSet(null, th);
                        } finally {
                            io.questdb.std.str.Path.clearThreadLocals();
                        }
                    });
                    threads[w].start();
                }
                for (Thread t : threads) {
                    t.join();
                }
                if (failure.get() != null) {
                    throw new AssertionError(failure.get());
                }
                awaitSame(primary, replica, "a");
                awaitSame(primary, replica, "b");
            }
            // a restart mid-part re-uploads the part in the new epoch; the replica keeps up
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                for (int i = 0; i < 7; i++) {
                    primary.execute("INSERT INTO a VALUES ('2024-02-01T0" + i + "', 9, " + i + ", 'z')");
                }
                awaitSame(primary, replica, "a");
            }
        });
    }

    @Test
    public void testV2SequencerWithPurgeAndSkippedViews() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String r = nodeRoot("r");
            final String[] v2 = {
                    PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT.getPropertyPath() + "=3",
                    PropertyKey.CAIRO_WAL_PURGE_INTERVAL.getPropertyPath() + "=100",
                    PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT.getPropertyPath() + "=4"
            };
            writeConfiguration(p, "primary", v2);
            writeConfiguration(r, "replica", v2);
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                primary.execute("CREATE VIEW v AS (SELECT * FROM t)");
                primary.execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, count() c FROM t SAMPLE BY 1d) PARTITION BY DAY");
                for (int i = 0; i < 20; i++) {
                    primary.execute("INSERT INTO t (ts, v) SELECT timestamp_sequence('2024-01-" + (10 + i) + "', 1_000_000), x FROM long_sequence(3)");
                    if (i == 10) {
                        primary.execute("ALTER TABLE t ADD COLUMN c" + i + " INT");
                    }
                }
                awaitSame(primary, replica, "t");
                // views and materialized views are not replicated in this version
                Assert.assertNull(replica.getEngine().getTableTokenIfExists("v"));
                Assert.assertNull(replica.getEngine().getTableTokenIfExists("mv"));
            }
            // a restart lists the views among the existing tables and skips them again
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("INSERT INTO t (ts, v) VALUES ('2024-03-01', 99)");
                awaitSame(primary, replica, "t");
            }
        });
    }

    @Test
    public void testPromotionRefusesACopyFromBeforeAConversionToWal() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String r = nodeRoot("r");
            writeConfiguration(p, "primary");
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("CREATE TABLE c (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                primary.execute("INSERT INTO c VALUES ('2024-01-01', 1)");
            }
            // the other node starts from a copy in which the table is not a WAL table yet
            copyTree(p + File.separator + "db", r + File.separator + "db");
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("ALTER TABLE c SET TYPE WAL");
            }
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("INSERT INTO c VALUES ('2024-01-02', 2)");
                awaitUploaded(primary, "c");
                TestUtils.assertEventually(() -> Assert.assertEquals(1, liveEntry(readIndex(), "c").getLastTxn()), 60);
            }
            final ReplicationIndex released = readIndex();
            Assert.assertTrue(released.isReleased());

            // promoted, it would end the history of the table and drop the row its copy lacks
            writeConfiguration(r, "primary");
            allowPromotion(r);
            try (TestServerMain node = start(r)) {
                awaitRole(node, EngineRole.FENCED);
                TestUtils.assertContains(
                        ((ReplicatedCairoEngine) node.getEngine()).getFenceReason(),
                        "this node's copy of a table is not the one the object store holds; bootstrap this node from a checkpoint copy, or, if this node's copy is"
                                + " to replace the store's, write the dirName of each such table on a line of its own to a file _end_table_history in "
                                + r + " and restart it: [table=c, dirName=" + liveEntry(released, "c").getDirName() + ", isWal=false, storeLastTxn=1]"
                );
                node.assertSql("SELECT count() n FROM c", "n\n1\n");
            }
            final ReplicationIndex untouched = readIndex();
            Assert.assertEquals(released.getSequence(), untouched.getSequence());
            Assert.assertEquals(released.getOwnerInstanceId(), untouched.getOwnerInstanceId());
            Assert.assertEquals(1, liveEntry(untouched, "c").getLastTxn());
            Assert.assertTrue(Files.exists(Paths.get(r, ReplicationService.MIGRATE_PRIMARY_FILE)));
        });
    }

    @Test
    public void testReplicaKeepsItsRowsWhenATableRestartsItsHistory() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String r = nodeRoot("r");
            writeConfiguration(p, "primary");
            writeConfiguration(r, "replica");
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                primary.execute("CREATE TABLE o (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                primary.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                primary.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                primary.execute("INSERT INTO o VALUES ('2024-01-01', 1)");
                awaitSame(primary, replica, "t");
                awaitSame(primary, replica, "o");
            }
            // With replication off the table becomes a non-WAL table and a WAL table again, and takes two
            // transactions: as many as the replica holds of its first history.
            writeConfiguration(p, "none");
            try (TestServerMain plain = start(p)) {
                plain.execute("ALTER TABLE t SET TYPE BYPASS WAL");
            }
            try (TestServerMain plain = start(p)) {
                plain.execute("ALTER TABLE t SET TYPE WAL");
            }
            try (TestServerMain plain = start(p)) {
                plain.execute("INSERT INTO t VALUES ('2024-01-03', 3)");
                plain.execute("INSERT INTO t VALUES ('2024-01-04', 4)");
                awaitApplied(plain, "t");
            }
            writeConfiguration(p, "primary");
            confirmEndOfHistory(p, liveEntry(readIndex(), "t").getDirName());
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                awaitRole(replica, EngineRole.REPLICA);
                primary.execute("INSERT INTO t VALUES ('2024-01-05', 5)");
                awaitUploaded(primary, "t");
                TestUtils.assertEventually(() -> Assert.assertEquals(3, liveEntry(readIndex(), "t").getLastTxn()), 60);
                // the replica reads an index that names the transaction, and one more round ends after that one
                for (int i = 2; i < 4; i++) {
                    primary.execute("INSERT INTO o VALUES ('2024-01-0" + i + "', " + i + ")");
                    awaitSame(primary, replica, "o");
                }
                // transaction 3 of the new history does not continue transaction 2 of the old one
                Assert.assertEquals(2, replica.getEngine().getTableSequencerAPI().lastTxn(replica.getEngine().verifyTableName("t")));
                replica.assertSql("SELECT ts, v FROM t ORDER BY ts", """
                        ts\tv
                        2024-01-01T00:00:00.000000Z\t1
                        2024-01-02T00:00:00.000000Z\t2
                        """);
                primary.assertSql("SELECT count() n FROM t", "n\n5\n");
            }
        });
    }

    @Test
    public void testTableConvertedToWalNeedsCheckpointCopy() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String r = nodeRoot("r");
            writeConfiguration(p, "primary");
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("CREATE TABLE c (ts TIMESTAMP, v LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                primary.execute("INSERT INTO c VALUES ('2024-01-01', 1, 'a'), ('2024-01-02', 2, 'b')");
                primary.execute("ALTER TABLE c SET TYPE WAL");
            }
            // the start converts the table: it is a WAL table now, with two rows no transaction carries
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.assertSql("SELECT walEnabled FROM tables() WHERE table_name = 'c'", "walEnabled\ntrue\n");
                primary.execute("INSERT INTO c VALUES ('2024-01-03', 3, 'c')");
                primary.execute("CREATE TABLE fresh (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                primary.execute("INSERT INTO fresh VALUES ('2024-01-01', 1)");
                awaitApplied(primary, "c");
                awaitUploaded(primary, "c");
                awaitUploaded(primary, "fresh");
                TestUtils.assertEventually(() -> {
                    final ReplicationIndex index = readIndex();
                    Assert.assertEquals(1, liveEntry(index, "c").getLastTxn());
                    Assert.assertEquals(1, liveEntry(index, "fresh").getLastTxn());
                }, 60);
                final ReplicationIndex index = readIndex();
                // the store can build the table that started empty, and has no create manifest for the other
                Assert.assertEquals(1, liveEntry(index, "c").getFirstTxn());
                Assert.assertTrue(Files.exists(Paths.get(storeRoot, StoreKeys.create(liveEntry(index, "fresh").getKey()))));
                Assert.assertFalse(Files.exists(Paths.get(storeRoot, StoreKeys.create(liveEntry(index, "c").getKey()))));
                // the converted table's sequencer says so on disk, for the starts to come
                final Path convertedSeq = Paths.get(p, "db", liveEntry(index, "c").getDirName(), WalUtils.SEQ_DIR);
                final Path freshSeq = Paths.get(p, "db", liveEntry(index, "fresh").getDirName(), WalUtils.SEQ_DIR);
                Assert.assertTrue(Files.exists(convertedSeq.resolve(ReplicationWalDirectoryPolicy.PREEXISTING_MARKER)));
                Assert.assertFalse(Files.exists(freshSeq.resolve(ReplicationWalDirectoryPolicy.PREEXISTING_MARKER)));

                writeConfiguration(r, "replica");
                try (TestServerMain replica = start(r)) {
                    awaitRole(replica, EngineRole.REPLICA);
                    awaitSame(primary, replica, "fresh");
                    // one more round, which starts after the one that built the table has finished
                    primary.execute("INSERT INTO fresh VALUES ('2024-01-02', 2)");
                    awaitSame(primary, replica, "fresh");
                    // an empty replica does not start the converted table from its third row
                    Assert.assertNull(replica.getEngine().getTableTokenIfExists("c"));
                }
            }
            // a replica bootstrapped from a copy of the primary's database follows the table
            TestUtils.removeTestPath(r + File.separator + "db");
            copyDirectory(Paths.get(p, "db"), Paths.get(r, "db"));
            try (TestServerMain primary = start(p); TestServerMain replica = start(r)) {
                awaitRole(primary, EngineRole.PRIMARY);
                awaitRole(replica, EngineRole.REPLICA);
                primary.execute("INSERT INTO c VALUES ('2024-01-04', 4, 'a')");
                awaitSame(primary, replica, "c");
                replica.assertSql("SELECT ts, v, s FROM c ORDER BY ts", """
                        ts\tv\ts
                        2024-01-01T00:00:00.000000Z\t1\ta
                        2024-01-02T00:00:00.000000Z\t2\tb
                        2024-01-03T00:00:00.000000Z\t3\tc
                        2024-01-04T00:00:00.000000Z\t4\ta
                        """);
            }
        });
    }

    @Test
    public void testTableThatChangedItsTypeWhileReplicationWasOff() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            final String oldKey;
            final String dirName;
            writeConfiguration(p, "primary");
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                primary.execute("INSERT INTO t VALUES ('2024-01-01', 1)");
                primary.execute("INSERT INTO t VALUES ('2024-01-02', 2)");
                awaitApplied(primary, "t");
                awaitUploaded(primary, "t");
                TestUtils.assertEventually(() -> Assert.assertEquals(2, liveEntry(readIndex(), "t").getLastTxn()), 60);
                oldKey = liveEntry(readIndex(), "t").getKey();
                dirName = liveEntry(readIndex(), "t").getDirName();
            }
            // with replication off the table becomes a non-WAL table: its sequencer and WAL are gone
            writeConfiguration(p, "none");
            try (TestServerMain plain = start(p)) {
                plain.execute("ALTER TABLE t SET TYPE BYPASS WAL");
            }
            try (TestServerMain plain = start(p)) {
                plain.assertSql("SELECT walEnabled FROM tables() WHERE table_name = 't'", "walEnabled\nfalse\n");
                Assert.assertFalse(Files.exists(Paths.get(p, "db", dirName, WalUtils.SEQ_DIR)));
            }
            // The node comes back as the primary. The table is its own now, but the history the store holds
            // for it ends only when the operator says so.
            writeConfiguration(p, "primary");
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.FENCED);
                TestUtils.assertContains(((ReplicatedCairoEngine) primary.getEngine()).getFenceReason(), "write the dirName of each such table");
                Assert.assertFalse(entry(readIndex(), oldKey).isDropped());
            }
            confirmEndOfHistory(p, dirName);
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                TestUtils.assertEventually(() -> {
                    final IndexTable ended = entry(readIndex(), oldKey);
                    Assert.assertTrue(ended.isDropped());
                    Assert.assertEquals(2, ended.getLastTxn());
                }, 60);
                primary.execute("INSERT INTO t VALUES ('2024-01-03', 3)");
                primary.assertSql("SELECT count() n FROM t", "n\n3\n");
            }
            // back to a WAL table, again with replication off: a new sequencer that starts at transaction 1
            writeConfiguration(p, "none");
            try (TestServerMain plain = start(p)) {
                plain.execute("ALTER TABLE t SET TYPE WAL");
            }
            try (TestServerMain plain = start(p)) {
                plain.assertSql("SELECT walEnabled FROM tables() WHERE table_name = 't'", "walEnabled\ntrue\n");
            }
            writeConfiguration(p, "primary");
            final String newKey;
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("INSERT INTO t VALUES ('2024-01-04', 4)");
                awaitApplied(primary, "t");
                awaitUploaded(primary, "t");
                TestUtils.assertEventually(() -> Assert.assertEquals(1, liveEntry(readIndex(), "t").getLastTxn()), 60);
                final ReplicationIndex index = readIndex();
                final IndexTable entry = liveEntry(index, "t");
                newKey = entry.getKey();
                // its own history in the store, apart from the one that ended, and nothing to build it from
                Assert.assertNotEquals(oldKey, newKey);
                Assert.assertEquals(dirName, entry.getDirName());
                Assert.assertEquals(1, entry.getFirstTxn());
                Assert.assertFalse(Files.exists(Paths.get(storeRoot, StoreKeys.create(newKey))));
                Assert.assertTrue(entry(index, oldKey).isDropped());
                Assert.assertEquals(2, entry(index, oldKey).getLastTxn());
                primary.assertSql("SELECT count() n FROM t", "n\n4\n");
            }
            // a restart goes on with the new history, although the index lists the directory twice
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("INSERT INTO t VALUES ('2024-01-05', 5)");
                awaitApplied(primary, "t");
                awaitUploaded(primary, "t");
                TestUtils.assertEventually(() -> Assert.assertEquals(2, liveEntry(readIndex(), "t").getLastTxn()), 60);
                final ReplicationIndex index = readIndex();
                Assert.assertEquals(newKey, liveEntry(index, "t").getKey());
                Assert.assertEquals(1, liveEntry(index, "t").getFirstTxn());
                Assert.assertTrue(entry(index, oldKey).isDropped());
                primary.assertSql("SELECT count() n FROM t", "n\n5\n");
            }
        });
    }

    @Test
    public void testUploadMarkersComeOff() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String p = nodeRoot("p");
            writeConfiguration(p, "primary", PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT.getPropertyPath() + "=5");
            try (TestServerMain primary = start(p)) {
                awaitRole(primary, EngineRole.PRIMARY);
                primary.execute("CREATE TABLE m (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                for (int i = 0; i < 10; i++) {
                    primary.execute("INSERT INTO m SELECT timestamp_sequence('2024-01-01', 1_000_000), x FROM long_sequence(6)");
                }
                awaitApplied(primary, "m");
                final Path tableDir = Paths.get(p, "db", primary.getEngine().getTableTokenIfExists("m").getDirName());
                // closed segments that the store holds lose their markers; the WAL pool's writer keeps its current one
                TestUtils.assertEventually(() -> Assert.assertTrue("markers: " + markers(tableDir), markers(tableDir) <= 2), 60);
            }
        });
    }

    private static void copyDirectory(Path from, Path to) throws Exception {
        try (Stream<Path> paths = Files.walk(from)) {
            for (Path src : (Iterable<Path>) paths::iterator) {
                final Path dst = to.resolve(from.relativize(src).toString());
                if (Files.isDirectory(src)) {
                    Files.createDirectories(dst);
                } else {
                    Files.copy(src, dst);
                }
            }
        }
    }

    // the entry of a table key
    private static IndexTable entry(ReplicationIndex index, String key) {
        Assert.assertNotNull("the store holds no index", index);
        for (int i = 0, n = index.getTables().size(); i < n; i++) {
            final IndexTable t = index.getTables().getQuick(i);
            if (t.getKey().equals(key)) {
                return t;
            }
        }
        throw new AssertionError("the index does not list " + key);
    }

    // the entry of a table that is not dropped, by name
    private static IndexTable liveEntry(ReplicationIndex index, String tableName) {
        Assert.assertNotNull("the store holds no index", index);
        IndexTable found = null;
        for (int i = 0, n = index.getTables().size(); i < n; i++) {
            final IndexTable t = index.getTables().getQuick(i);
            if (t.getTableName().equals(tableName) && !t.isDropped()) {
                Assert.assertNull("the index lists two live tables named " + tableName, found);
                found = t;
            }
        }
        if (found == null) {
            throw new AssertionError("the index lists no live table named " + tableName);
        }
        return found;
    }

    private static long markers(Path tableDir) {
        try (Stream<Path> paths = Files.walk(tableDir)) {
            return paths.filter(x -> x.getFileName().toString().equals(ReplicationWalDirectoryPolicy.UPLOAD_PENDING_MARKER)
                    && !x.getParent().getFileName().toString().equals("txn_seq")).count();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
