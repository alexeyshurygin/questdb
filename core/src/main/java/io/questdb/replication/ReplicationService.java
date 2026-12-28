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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DataID;
import io.questdb.cairo.DatabaseCheckpointAgent;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.pool.WriterPool;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.replication.codec.IndexTable;
import io.questdb.replication.codec.ReplicationIndex;
import io.questdb.replication.store.ActivityObjectStore;
import io.questdb.replication.store.ObjectStore;
import io.questdb.replication.store.ObjectStoreException;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Runs replication on a node: on a primary it catches up with the object store, takes the ownership
 * lease and then uploads committed WAL transactions in batches, one index commit per batch; on a
 * replica it polls the index and applies what the store holds past the local log. One coordinator
 * thread drives the rounds; a pool of worker threads uploads or downloads the tables of a round in
 * parallel.
 * <p>
 * Lifecycle: construct and {@link #installHooks()} before the engine's {@code completeInit()}, so no
 * sequencer opens without the replication WAL policy; {@link #start()} once the engine is loaded;
 * {@link #close()} at shutdown, which drains a primary's pending uploads and releases its lease.
 */
public class ReplicationService implements QuietCloseable, ReplicationWalListener.Sink, ReplicationWalDirectoryPolicy.Pins,
        io.questdb.cairo.CheckpointListener {
    private static final long CATCHUP_BATCH = 10_000;
    /**
     * A file of this name in the install root lists, one per line, the directory names of tables whose
     * history in the object store is to end as this node becomes the primary, because the node holds
     * another table under that name: one converted to or from WAL while replication was off. The node
     * removes the file once it is the primary.
     */
    public static final String END_TABLE_HISTORY_FILE = "_end_table_history";
    private static final String INSTANCE_FILE = "instance";
    private static final Log LOG = LogFactory.getLog(ReplicationService.class);
    /**
     * An empty file of this name in the install root lets a node that does not own the object store, or
     * is behind it, become its primary. The node removes it once it is the primary.
     */
    public static final String MIGRATE_PRIMARY_FILE = "_migrate_primary";
    // how long the promotion flush waits before it asks again for a writer that is busy: the first wait and the longest
    // attempts to lock a table that nobody in this process holds, about three seconds
    private static final int PROMOTION_FLUSH_LOCK_ERROR_LIMIT = 20;
    private static final long PROMOTION_FLUSH_LOCK_RETRY_MAX_MILLIS = 200;
    private static final long PROMOTION_FLUSH_LOCK_RETRY_MILLIS = 5;
    private static final long UPLOAD_BATCH = 10_000;
    private static final int WHOLE_WAL = -1;
    private final ConcurrentLinkedQueue<ReplicationWorker> allWorkers = new ConcurrentLinkedQueue<>();
    private final WalCleaner cleaner;
    private final ReplicationConfiguration config;
    private final io.questdb.cairo.CheckpointListener configuredCheckpointListener;
    private final ConcurrentHashMap<String, TableToken> createdTables = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Boolean> dirtyTables = new ConcurrentHashMap<>();
    // closes of segments and WALs (segment WHOLE_WAL) of tables without an uploader yet: {walId, segmentId, lastTxn}
    private final Map<String, List<long[]>> earlyCloses = new HashMap<>();
    private final ReplicatedCairoEngine engine;
    private final ExecutorService executor;
    // the delete lists of other instances, which the list of this one covers once stored; coordinator thread only
    private final List<String> foreignDeleteLists = new ArrayList<>();
    private final IndexClient indexClient;
    // The coordinator and the lease keeper both write the index. The lock guards the index client and what
    // an index write changes: sequence, lastCommittedIndex, lastIndexWriteNanos.
    private final ReentrantLock indexLock = new ReentrantLock();
    private final boolean isChecksum;
    private final boolean isPrimary;
    private final ReentrantLock lock = new ReentrantLock();
    private final Path path = new Path();
    private final ConcurrentLinkedQueue<io.questdb.replication.codec.CheckpointHistory.Checkpoint> pendingCheckpoints = new ConcurrentLinkedQueue<>();
    // objects the WAL cleaner could not delete, or did not get to; coordinator thread only
    private final List<String> pendingDeletes = new ArrayList<>();
    private final ReplicaSegmentPins pins;
    private final ReplicationWalDirectoryPolicy policy;
    private final HashMap<String, TableReplayer> replayers = new HashMap<>();
    // by table key: histories that ended and the store still lists, carried over into every index until the
    // cleaner removes them
    private final ConcurrentHashMap<String, IndexTable> retainedEntries = new ConcurrentHashMap<>();
    // every request but the index's goes through it: see leaseKeeperMain()
    private final ActivityObjectStore store;
    private final ConcurrentHashMap<String, TableUploader> uploaders = new ConcurrentHashMap<>();
    // close(), the coordinator, the lease keeper and each pool thread hold a use of what they share: the
    // store, the index client, the worker contexts, the WAL policy, the pins and the path. The last to
    // give its use back frees them, so a thread that close() gave up on never runs on freed memory. The
    // engine is not theirs to free: its close() waits for them, see awaitThreadsEnd().
    private final Object useLock = new Object();
    private final Condition wakeUp = lock.newCondition();
    private final String workDir;
    private final ThreadLocal<ReplicationWorker> workerSlot = new ThreadLocal<>();
    private io.questdb.replication.codec.CheckpointHistory checkpointHistory;
    private volatile Runnable closeHook;
    private volatile Runnable engineCloseHook;
    // when close() began waiting for the coordinator, on System.nanoTime(); 0 until then
    private volatile long closeStartedNanos;
    private volatile long epoch;
    private volatile String instanceId;
    // the WAL cleaner changed index entries it could not commit yet; coordinator thread only
    private boolean isCleanerCommitPending;
    // guarded by this: close() gives its use back once, and a start() that runs at the same time either
    // starts the coordinator before close() looks for it or does not start it at all
    private boolean isClosed;
    // close() gave its use back; guarded by useLock
    private boolean isCloseUseReleased;
    private volatile boolean isCrashed;
    // the WAL cleaner read the delete lists in the store; coordinator thread only
    private boolean isDeleteListsLoaded;
    // the store holds this instance's delete list; coordinator thread only
    private boolean isDeleteListStored;
    // guarded by indexLock
    private boolean isIndexClientClosed;
    // this node's takeover landed in the store and no other node replaced the index since; set by the
    // coordinator, cleared under indexLock
    private volatile boolean isLeaseHeld;
    // set when the lease is released, the coordinator ends, or close() gives up waiting for it
    private volatile boolean isLeaseKeeperStopped;
    // this run removed the marker, on its way to a takeover that has not succeeded yet
    private boolean isMarkerRemoved;
    // an operator allowed this node to take over a store it does not own or is behind; read at start
    private volatile boolean isMigrationAllowed;
    private volatile boolean isNonDataPending;
    // the coordinator is flushing the tables before it opens writes, and sends no store request meanwhile
    private volatile boolean isPromotionFlushRunning;
    private volatile boolean isRestoredAtBoot;
    private volatile boolean isRunning;
    // the last use was given back and what the uses share is freed; guarded by useLock
    private boolean isSharedFreed;
    private volatile boolean isStarted;
    // prepareUploaders() decided which dropped tables still have a drop to upload
    private volatile boolean isUploadersPrepared;
    // the index the store accepted last from this node; guarded by indexLock
    private ReplicationIndex lastCommittedIndex;
    private ReplicationIndex lastIndex;
    // when the last accepted index write came back: paces the coordinator's own keepalive
    private volatile long lastIndexWriteEndNanos;
    // when the last accepted index write was sent: the lease and the keeper's renewals count from here
    private volatile long lastIndexWriteNanos;
    private volatile Thread leaseKeeperThread;
    private Thread mainThread;
    private long nextCheckpointUploadNanos;
    private long nextCleanerRunNanos;
    // -1 until this node became the primary; then the number of tables its promotion flush covered
    private volatile int promotionFlushedTableCount = -1;
    // the stall limit while the promotion flush runs, which passes through no loop and sends no request
    private volatile long promotionFlushLimitMillis;
    private volatile long sequence;
    // how long the lease keeper renews for a coordinator that shows no sign of life
    private volatile long stallLimitMillis;
    private volatile String status = "starting";
    private volatile Runnable takeoverHook;
    // makes the coordinator and lease keeper threads
    private volatile ThreadFactory threadFactory = Thread::new;
    // guarded by useLock; close() holds one use from the start
    private int useCount = 1;
    // the index version acquireLease() saw unchanged for the whole wait; null when it did not have to wait
    private String watchedEtag;
    private long watchedSequence;

    public ReplicationService(@NotNull ReplicatedCairoEngine engine, @NotNull ObjectStore store) {
        this.engine = engine;
        this.config = engine.getReplicationConfiguration();
        this.store = new ActivityObjectStore(store, config.getRequestBaseTimeout(), config.getMinThroughput(), config.getRetryAttempts(), config.getRetryInterval());
        this.isPrimary = config.getRole() == ReplicationRole.PRIMARY;
        final CairoConfiguration cairoConfig = engine.getConfiguration();
        this.workDir = Paths.get(cairoConfig.getInstallRoot(), ".replication").toString();
        this.isChecksum = ObjectIO.isChecksum(config.getChecksumMode(), store);
        // the index bypasses the activity record: the lease keeper's own writes must not count as progress
        this.indexClient = new IndexClient(store, isChecksum);
        this.cleaner = new WalCleaner(config, this.store);
        // longer than any request that is not an upload may take with all its attempts and the pauses between them
        this.stallLimitMillis = Math.max(60_000, Math.max(20 * config.getKeepaliveInterval(), requestTimeLimitMillis()));
        this.promotionFlushLimitMillis = 10 * stallLimitMillis;
        this.configuredCheckpointListener = cairoConfig.getCheckpointListener();
        this.pins = isPrimary ? null : new ReplicaSegmentPins(10 * 60_000L);
        this.policy = new ReplicationWalDirectoryPolicy(cairoConfig.getFilesFacade(), cairoConfig.getSystemTableNamePrefix(), isPrimary ? this : null, pins);
        final int threads = Math.max(1, Math.min(config.getMaxConcurrentRequests(), config.getMaxBatchSizeFast()));
        // No queue: a task goes to an idle thread, else to a new one up to the limit, else the submitting
        // thread runs it. Threads end after a minute of idleness, and each frees its context as it ends,
        // so the contexts alive match the concurrency in use.
        this.executor = new ThreadPoolExecutor(
                0,
                threads,
                60,
                TimeUnit.SECONDS,
                new SynchronousQueue<>(),
                this::newWorkerThread,
                (task, pool) -> {
                    if (pool.isShutdown()) {
                        throw new RejectedExecutionException("replication is stopping");
                    }
                    task.run();
                }
        );
    }

    @Override
    public void close() {
        synchronized (this) {
            if (isClosed) {
                return;
            }
            isClosed = true;
        }
        closeStartedNanos = System.nanoTime();
        isRunning = false;
        wake();
        final Runnable hook = closeHook;
        if (hook != null) {
            hook.run();
        }
        boolean isCoordinatorRunning = false;
        final Thread t = mainThread;
        if (t != null) {
            joinQuietly(t, shutdownTimeoutMillis());
            if (t.isAlive()) {
                LOG.critical().$("replication coordinator did not stop in time, interrupting it").$();
                // the uploads of the round it is in stop too: nothing they upload reaches the index
                t.interrupt();
                executor.shutdownNow();
                joinQuietly(t, shutdownTimeoutMillis());
                isCoordinatorRunning = t.isAlive();
            }
        }
        isLeaseKeeperStopped = true;
        final Thread keeper = leaseKeeperThread;
        if (keeper != null) {
            keeper.interrupt();
            joinQuietly(keeper, shutdownTimeoutMillis());
        }
        executor.shutdownNow();
        try {
            executor.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (isCoordinatorRunning) {
            LOG.critical().$("replication coordinator is still running; it frees what replication holds as it ends").$();
        } else {
            // the threads that ended give their uses back on their way out
            awaitLastUse(shutdownTimeoutMillis());
        }
        synchronized (useLock) {
            isCloseUseReleased = true;
        }
        releaseUse();
    }

    /**
     * Test seam: stops the coordinator as a crash would, without draining uploads or releasing the
     * lease, so a successor must wait for the lease to expire.
     */
    @org.jetbrains.annotations.TestOnly
    public void crashForTesting() {
        isCrashed = true;
        isRunning = false;
        wake();
        final Thread t = mainThread;
        if (t != null) {
            try {
                t.join(30_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * The number of tables whose segment or WAL closes are kept until the tables have an uploader.
     */
    @org.jetbrains.annotations.TestOnly
    public int getEarlyCloseTableCount() {
        synchronized (earlyCloses) {
            return earlyCloses.size();
        }
    }

    public long getEpoch() {
        return epoch;
    }

    public @Nullable String getInstanceId() {
        return instanceId;
    }

    /**
     * The number of tables flushed when this node became the primary: 0 when its commit mode asks for
     * no flush, -1 while it is not the primary.
     */
    public int getPromotionFlushedTableCount() {
        return promotionFlushedTableCount;
    }

    /**
     * Human-readable state of the coordinator, for logs and tests.
     */
    public String getStatus() {
        return status;
    }

    /**
     * The last transaction of the table that the object store holds from this primary, or -1 when it
     * uploaded none.
     */
    public long getUploadedTxn(@NotNull TableToken token) {
        final TableUploader u = uploaders.get(token.getDirName());
        if (u == null) {
            return -1;
        }
        synchronized (u) {
            return u.getCommittedTxn();
        }
    }

    /**
     * The number of per-thread contexts alive: one for the coordinator and one for each pool thread
     * that has not ended.
     */
    @org.jetbrains.annotations.TestOnly
    public int getWorkerContextCount() {
        return allWorkers.size();
    }

    /**
     * Installs the WAL directory policy and, on a primary, the WAL listener. Must run before the
     * engine's {@code completeInit()}.
     */
    public void installHooks() {
        engine.setWalDirectoryPolicy(policy);
        // the engine's close waits for the threads of this service
        engine.setReplicationThreads(this::awaitThreadsEnd);
        // also tells this service when a checkpoint restore ran: a restored copy is a new instance
        engine.setCheckpointListener(this);
        if (isPrimary) {
            engine.setWalListener(new ReplicationWalListener(this, engine.getConfiguration().getSystemTableNamePrefix()));
        }
    }

    @Override
    public boolean isSeqPartPinned(@NotNull String tableDir, long partId) {
        final TableUploader u = uploaders.get(tableDir);
        if (u != null) {
            return u.isSeqPartPinned(partId);
        }
        // not tracked yet: keep it, unless the table is node-local or gone
        final TableToken token = engine.getTableTokenByDirName(tableDir);
        if (token != null) {
            return policy.isReplicated(token);
        }
        // A table dropped before a restart: its log holds the drop record, which the store may still
        // lack. It stays until startup has looked: prepareUploaders() gives the table an uploader then,
        // or leaves it to the purge job.
        return !isUploadersPrepared && droppedToken(tableDir) != null;
    }

    /**
     * Test seam: a thread made as the worker pool makes its threads. It runs the task only while it
     * holds a use of what the threads of this service share, as a pool thread does.
     */
    @TestOnly
    public Thread newWorkerThreadForTesting(Runnable task) {
        return newWorkerThread(task);
    }

    @Override
    public void onCheckpointReleased(long timestampMicros, io.questdb.std.CharSequenceLongHashMap tableDirNamesToSeqTxn) {
        try {
            configuredCheckpointListener.onCheckpointReleased(timestampMicros, tableDirNamesToSeqTxn);
        } finally {
            if (config.isCheckpointHistoryEnabled()) {
                recordCheckpoint(timestampMicros, tableDirNamesToSeqTxn);
            }
        }
    }

    @Override
    public void onCheckpointRestoreComplete() {
        isRestoredAtBoot = true;
        configuredCheckpointListener.onCheckpointRestoreComplete();
    }

    @Override
    public void onCommit(TableToken token, long txn, boolean isNonData) {
        dirtyTables.put(token.getDirName(), Boolean.TRUE);
        if (isNonData && !config.isThrottleNonData()) {
            isNonDataPending = true;
            wake();
        }
    }

    @Override
    public void onSegmentClosed(TableToken token, int walId, int segmentId, long lastTxn) {
        final TableUploader u = uploaderOrKeepClose(token, walId, segmentId, lastTxn);
        if (u != null) {
            synchronized (u) {
                u.onSegmentClosed(walId, segmentId, lastTxn);
            }
        }
        if (!config.isThrottleNonData()) {
            dirtyTables.put(token.getDirName(), Boolean.TRUE);
        }
    }

    @Override
    public void onTableCreated(TableToken token) {
        createdTables.put(token.getDirName(), token);
        if (!config.isThrottleNonData()) {
            isNonDataPending = true;
            wake();
        }
    }

    @Override
    public void onWalClosed(TableToken token, int walId, long lastTxn) {
        final TableUploader u = uploaderOrKeepClose(token, walId, WHOLE_WAL, lastTxn);
        if (u != null) {
            synchronized (u) {
                u.onWalClosed(walId, lastTxn);
            }
        }
    }

    /**
     * Test seam: runs on the thread that called {@link #close()}, once close() has told the
     * coordinator to stop and before it waits for it.
     */
    @org.jetbrains.annotations.TestOnly
    public void setCloseHookForTesting(Runnable hook) {
        this.closeHook = hook;
    }

    /**
     * Runs as the engine's close starts waiting for the replication threads, while it holds the lock those
     * threads need to give their uses back.
     */
    @TestOnly
    public void setEngineCloseHookForTesting(Runnable hook) {
        this.engineCloseHook = hook;
    }

    /**
     * Test seam: like {@link #setStallLimitForTesting}, while the flush that precedes the opening of writes
     * finishes no table.
     */
    @TestOnly
    public void setPromotionFlushLimitForTesting(long millis) {
        this.promotionFlushLimitMillis = millis;
    }

    /**
     * Test seam: how long the lease keeper keeps renewing the lease while neither the coordinator nor
     * its upload and cleanup requests make progress.
     */
    @org.jetbrains.annotations.TestOnly
    public void setStallLimitForTesting(long millis) {
        this.stallLimitMillis = millis;
    }

    /**
     * Test seam: runs on the coordinator thread after this node decided it may take the lease and
     * before it reads the index its takeover is based on.
     */
    @org.jetbrains.annotations.TestOnly
    public void setTakeoverHookForTesting(Runnable hook) {
        this.takeoverHook = hook;
    }

    /**
     * Test seam: makes the coordinator and lease keeper threads, which this service names and starts.
     */
    @TestOnly
    public void setThreadFactoryForTesting(ThreadFactory factory) {
        this.threadFactory = factory;
    }

    /**
     * Test seam: how long an idle pool thread lives.
     */
    @org.jetbrains.annotations.TestOnly
    public void setWorkerKeepAliveForTesting(long millis) {
        ((ThreadPoolExecutor) executor).setKeepAliveTime(millis, TimeUnit.MILLISECONDS);
    }

    /**
     * Starts the coordinator thread. A primary stays read-only until it caught up and holds the lease.
     */
    public synchronized void start() {
        if (isStarted || isClosed) {
            return;
        }
        isStarted = true;
        isRunning = true;
        instanceId = loadInstanceId();
        isMigrationAllowed = isPrimary && Files.exists(Paths.get(engine.getConfiguration().getInstallRoot().toString(), MIGRATE_PRIMARY_FILE));
        if (!acquireUse()) {
            return;
        }
        final Thread t = newThread(this::run, "qdb-replication");
        mainThread = t;
        try {
            t.start();
        } catch (Throwable th) {
            mainThread = null;
            releaseUse();
            throw th;
        }
    }

    /**
     * Runs one replica round synchronously, for tests: polls the index and applies everything it names.
     *
     * @return the number of transactions applied
     */
    public long syncReplicaOnce() {
        return replicaRound(true);
    }

    private static void joinQuietly(Thread t, long millis) {
        try {
            t.join(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // waits for the lease: free, released, ours, or not renewed for 3 keepalive intervals
    private boolean acquireLease() {
        long observedSeq = Long.MIN_VALUE;
        String observedEtag = null;
        long observedSince = nanoTime();
        watchedEtag = null;
        while (isRunning) {
            final ReplicationIndex idx = indexClient.read();
            if (isFree(idx)) {
                return true;
            }
            final String etag = indexClient.getEtag();
            if (observedEtag == null || !observedEtag.equals(etag) || idx.getSequence() != observedSeq) {
                observedEtag = etag;
                observedSeq = idx.getSequence();
                observedSince = nanoTime();
            }
            final long waitedMs = TimeUnit.NANOSECONDS.toMillis(nanoTime() - observedSince);
            final long leaseMs = 3 * config.getKeepaliveInterval();
            if (waitedMs >= leaseMs) {
                LOG.advisory().$("taking over the replication lease of an unresponsive primary [previousOwner=")
                        .$(idx.getOwnerInstanceId()).$(", epoch=").$(idx.getEpoch()).I$();
                watchedEtag = observedEtag;
                watchedSequence = observedSeq;
                return true;
            }
            status = "waiting for lease, owner=" + idx.getOwnerInstanceId();
            LOG.info().$("waiting for the replication lease [owner=").$(idx.getOwnerInstanceId())
                    .$(", remainingMs=").$(leaseMs - waitedMs).I$();
            awaitWake(Math.min(config.getKeepaliveInterval(), Math.max(100, leaseMs - waitedMs)), false);
        }
        return false;
    }

    // false once the last use was given back and what the uses share is freed
    private boolean acquireUse() {
        synchronized (useLock) {
            if (useCount == 0) {
                return false;
            }
            useCount++;
            return true;
        }
    }

    // waits until close() holds the only use left
    private void awaitLastUse(long timeoutMillis) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        synchronized (useLock) {
            try {
                while (useCount > 1) {
                    final long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        LOG.critical().$("a replication thread did not end in time; it frees what replication holds as it ends").$();
                        return;
                    }
                    TimeUnit.NANOSECONDS.timedWait(useLock, remaining);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Waits until no thread of this service can use the engine: none holds a use, or the last of them
     * has freed what they share. A thread that close() gave up on is stuck in a request, and the
     * request ends by itself once it ran out of time and attempts, so this waits that long.
     *
     * @return true once no thread can use the engine; false when one still holds a use
     */
    private boolean awaitThreadsEnd() {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(requestTimeLimitMillis());
        synchronized (useLock) {
            final Runnable hook = engineCloseHook;
            if (hook != null) {
                // runs under useLock: a thread giving its use back waits until the close waits too
                hook.run();
            }
            try {
                // before close() gave its use back, a count of one is that use
                while (isCloseUseReleased ? !isSharedFreed : useCount > 1) {
                    final long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        return false;
                    }
                    TimeUnit.NANOSECONDS.timedWait(useLock, remaining);
                }
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    // no index, a released one, or this node's own: nobody else holds the lease
    private boolean isFree(ReplicationIndex idx) {
        return idx == null || idx.isReleased() || idx.getOwnerInstanceId() == null || instanceId.equals(idx.getOwnerInstanceId());
    }

    /**
     * Whether this node may replace the index it just read. acquireLease() decided on an earlier
     * read: the owner may have written again since, which proves it alive, and a conditional write
     * based on the newer version would succeed and leave two writable primaries until the old one's
     * next index write. So the version to replace must be free, or the very one that stayed unchanged
     * for the whole wait.
     */
    private boolean mayReplace(ReplicationIndex idx) {
        return isFree(idx)
                || watchedEtag != null && watchedEtag.equals(indexClient.getEtag()) && idx.getSequence() == watchedSequence;
    }

    private void adoptDataId(ReplicationIndex idx) {
        final DataID dataID = engine.getDataID();
        if (!dataID.isInitialized()) {
            dataID.initialize(idx.getDataIdLo(), idx.getDataIdHi());
            LOG.info().$("adopted the database id of the object store").$();
            return;
        }
        if (dataID.getHi() == idx.getDataIdHi() && dataID.getLo() == idx.getDataIdLo()) {
            return;
        }
        // an empty node that minted its id on this boot joins the store's database instead
        if (engine.isDataIdMintedAtBoot() && !hasReplicatedTables()) {
            dataID.change(idx.getDataIdLo(), idx.getDataIdHi());
            LOG.info().$("an empty node adopted the database id of the object store").$();
            return;
        }
        throw ReplicationException.divergence("the object store belongs to another database (DataID differs)");
    }

    private boolean hasReplicatedTables() {
        final ObjHashSet<TableToken> tokens = new ObjHashSet<>();
        engine.getTableTokens(tokens, false);
        for (int i = 0, n = tokens.size(); i < n; i++) {
            if (policy.isReplicated(tokens.get(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Waits for the timeout or a wake-up. The primary's upload loop also stops waiting while a
     * structural change waits to be uploaded. Nothing else may: the catch-up replays such changes
     * through this node's own WAL listener, and the flag they set stays up until the first upload
     * round of the node's term.
     */
    private void awaitWake(long millis, boolean isUploadLoop) {
        lock.lock();
        try {
            if (isRunning && !(isUploadLoop && isNonDataPending)) {
                wakeUp.await(millis, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            lock.unlock();
        }
    }

    private ReplicationIndex buildIndex(boolean isReleased) {
        final ReplicationIndex idx = new ReplicationIndex();
        final DataID dataID = engine.getDataID();
        idx.setDataId(dataID.getHi(), dataID.getLo());
        // a released index still names who released it: that node may come back as primary unasked
        idx.setOwner(instanceId, epoch, engine.getConfiguration().getMicrosecondClock().getTicks(), sequence + 1, isReleased);
        for (TableUploader u : uploaders.values()) {
            // a replica asks for the create manifest of every table the index lists and gives the table
            // up when it stays missing, so a table created under replication waits for its manifest
            if (!u.isCreateUploaded() && u.getEntry().getFirstTxn() <= 1) {
                continue;
            }
            final IndexTable t = new IndexTable();
            t.copyFrom(u.getEntry());
            idx.addTable(t);
        }
        for (IndexTable retained : retainedEntries.values()) {
            final IndexTable t = new IndexTable();
            t.copyFrom(retained);
            idx.addTable(t);
        }
        return idx;
    }

    /**
     * Replays what the index names and this node lacks. The caller passed the index to
     * {@link #checkStore} first.
     */
    private CatchUpResult catchUp(@Nullable ReplicationIndex idx) {
        if (idx == null) {
            return CatchUpResult.COMPLETE;
        }
        final ObjList<IndexTable> tables = idx.getTables();
        boolean isComplete = true;
        boolean isPossible = true;
        for (int i = 0, n = tables.size(); i < n; i++) {
            if (!isRunning) {
                return CatchUpResult.INCOMPLETE;
            }
            final IndexTable t = tables.getQuick(i);
            final TableToken local = localTable(t);
            if (local != null && !isSameHistory(t, local)) {
                // Nothing of the entry applies to the local table. checkStore() let it pass: the entry ended
                // earlier, or the operator confirmed that prepareUploaders() ends it.
                continue;
            }
            final TableToken token = engine.getTableTokenByDirName(t.getDirName());
            final TableReplayer r = replayers.computeIfAbsent(t.getKey(), TableReplayer::new);
            if (token == null && local != null) {
                // This node dropped the table and stopped before the drop reached the store. The table is
                // not to be created again from the store: its drop goes up as the local tail, provided the
                // store holds none of what came after it here.
                final long dropTxn = logLastTxn(t.getDirName());
                try {
                    if (dropTxn <= t.getLastTxn()) {
                        throw ReplicationException.divergence("the object store holds transactions past the drop of this table [storeLastTxn="
                                + t.getLastTxn() + ", dropTxn=" + dropTxn + ']');
                    }
                    r.checkCommonPrefix(engine, t, worker(), dropTxn);
                } catch (ReplicationException e) {
                    LOG.critical().$("dropped table diverged from the object store [dirName=").$safe(t.getDirName()).$(", error=").$safe(e.getMessage()).I$();
                    isPossible = false;
                }
                continue;
            }
            long applied;
            do {
                applied = r.replay(engine, t, worker(), null, CATCHUP_BATCH);
            } while (applied > 0 && isRunning);
            if (r.isStale()) {
                isPossible = false;
            } else if (!r.isCaughtUp()) {
                // The replayer gives up on an object missing from the store only after several rounds, and
                // reports each round before as nothing applied: that is not the same as caught up.
                LOG.info().$("table is not caught up with the object store [table=").$safe(t.getTableName())
                        .$(", dirName=").$safe(t.getDirName()).$(", storeLastTxn=").$(t.getLastTxn()).I$();
                isComplete = false;
            }
        }
        if (!isPossible) {
            return CatchUpResult.IMPOSSIBLE;
        }
        return isComplete ? CatchUpResult.COMPLETE : CatchUpResult.INCOMPLETE;
    }

    /**
     * Catches up with the index and says whether the takeover may go on. Fences the node when a table
     * cannot follow the store, and pauses when one is still behind it: the caller then starts over with
     * a fresh index.
     */
    private boolean isCaughtUp(@Nullable ReplicationIndex idx) {
        switch (catchUp(idx)) {
            case COMPLETE -> {
                return true;
            }
            case INCOMPLETE -> {
                if (isRunning) {
                    status = "primary catching up: tables are not caught up with the object store yet; see the log";
                    sleepQuietly(config.getRetryInterval());
                }
            }
            case IMPOSSIBLE -> fence("tables could not catch up with the object store; see the log");
        }
        return false;
    }

    /**
     * Replaces the index: the commit point of everything uploaded since the last one, and the renewal
     * of the lease.
     *
     * @return false when nothing was committed: a transient failure the caller retries, or a lost
     * lease, in which case a writable primary is fenced and a node still taking the lease keeps trying
     */
    private boolean commitIndex(boolean isReleased) {
        indexLock.lock();
        try {
            if (isReleased) {
                // under the lock, so no renewal can follow the release
                isLeaseKeeperStopped = true;
            }
            return isIndexWritable() && writeIndex(buildIndex(isReleased), isReleased, true);
        } finally {
            indexLock.unlock();
        }
    }

    /**
     * Renews the lease without committing anything: writes the last committed index again under the
     * next sequence. The lease keeper calls it while the coordinator is busy; nothing an upload in
     * progress has changed goes out with it.
     *
     * @return true when the store accepted the renewal
     */
    private boolean renewLeaseOnly(long dueNanos) {
        indexLock.lock();
        try {
            if (!isIndexWritable() || isLeaseKeeperStopped || isCrashed || !isLeaseHeld || lastCommittedIndex == null
                    || nanoTime() - lastIndexWriteNanos < dueNanos) {
                // released, stopped, fenced, lost, or the coordinator wrote the index meanwhile
                return false;
            }
            final byte[] text = lastCommittedIndex.encode();
            final ReplicationIndex idx = ReplicationIndex.decode(text, 0, text.length);
            idx.setOwner(instanceId, epoch, engine.getConfiguration().getMicrosecondClock().getTicks(), sequence + 1, false);
            return writeIndex(idx, false, false);
        } finally {
            indexLock.unlock();
        }
    }

    /**
     * A fenced node writes no index. Finding out that another node replaced the index reads that
     * node's version, and the index client would base its next write on it: a write that the store
     * would accept, over the new owner's index. The coordinator and the lease keeper share the client,
     * so whichever of them fences the node, the other must stop here.
     */
    private boolean isIndexWritable() {
        return !isIndexClientClosed && engine.getRole() != ReplicatedCairoEngine.EngineRole.FENCED;
    }

    /**
     * The coordinator's keepalive, counted from when the last index write came back. Counted from
     * when it was sent, as the lease is, a store that takes a keepalive interval to accept an index
     * would have the coordinator write one index after another and never reach its housekeeping; the
     * lease keeper covers the difference.
     */
    private boolean isKeepaliveDue() {
        return nanoTime() - lastIndexWriteEndNanos >= TimeUnit.MILLISECONDS.toNanos(config.getKeepaliveInterval());
    }

    /**
     * Makes durable, once, what this node holds as it becomes the primary. While it was a replica it
     * flushed nothing of what it replayed: the object store was the durable copy. From here on its own
     * disk is, so under the adaptive commit mode the files of every WAL table and its sequencer log are
     * flushed before writes are admitted, as QuestDB Enterprise does when it promotes a replica. A
     * failed flush stops the engine: the node must not acknowledge writes on top of files it cannot
     * make durable.
     * <p>
     * The WAL apply job is at work meanwhile: a node that restarts with WAL left to apply writes its
     * tables as it catches up. One filesystem-wide sync, where the platform has it, needs no writer kept
     * out; what remains is done table by table, see {@link #flushTableForPromotion}. The lease keeper
     * renews the lease meanwhile, as long as the flush gets on with its tables: see {@link #leaseKeeperMain}.
     *
     * @return false when the service stopped, or another node took the lease, before the tables were flushed
     */
    private boolean flushForPromotion() {
        if (engine.getResolvedCommitMode() != CommitMode.ADAPTIVE) {
            promotionFlushedTableCount = 0;
            return true;
        }
        final ObjHashSet<TableToken> all = new ObjHashSet<>();
        engine.getTableTokens(all, false);
        final ObjList<TableToken> tables = new ObjList<>();
        for (int i = 0, n = all.size(); i < n; i++) {
            final TableToken token = all.get(i);
            if (policy.isReplicated(token)) {
                tables.add(token);
            }
        }
        final long start = nanoTime();
        final int tableCount = tables.size();
        isPromotionFlushRunning = true;
        try {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            if (tableCount > 0 && ff.isSyncfsFileSystemWide()) {
                // everything a replica run left unflushed was written before this point
                try (Path dbRoot = new Path()) {
                    DatabaseCheckpointAgent.syncRestoredState(ff, dbRoot.of(engine.getConfiguration().getDbRoot()), true);
                }
            }
            for (int i = 0; i < tableCount; i++) {
                if (!flushTableForPromotion(tables.getQuick(i))) {
                    return false;
                }
                store.touch();
            }
        } catch (Throwable th) {
            LOG.critical().$("could not flush the tables as this node becomes the primary [error=").$(th).I$();
            engine.handleDataSyncFailure(th);
            throw th;
        } finally {
            store.touch();
            isPromotionFlushRunning = false;
        }
        promotionFlushedTableCount = tableCount;
        LOG.info().$("flushed the tables as this node becomes the primary [tables=").$(tableCount)
                .$(", ms=").$(TimeUnit.NANOSECONDS.toMillis(nanoTime() - start)).I$();
        return true;
    }

    /**
     * Flushes one table while its writer is locked. The flush reads the table's _txn and walks the
     * partition directories it names: a _txn read in mid-commit, or a partition directory the writer has
     * replaced since, would fail the flush and fence a healthy node.
     * <p>
     * A WAL apply job with a backlog gives the writer back and takes it again at once, so the job is kept
     * from taking this table's writer until the flush had it: the wait lasts as long as the apply in
     * progress, not as long as the backlog. The lock carries the WAL apply's own reason: the job then
     * takes the table for one that another apply is serving and leaves it alone, and the notification sent
     * at the end is the one that other apply would send.
     * <p>
     * A writer that somebody holds is waited for. A table that nobody holds and that cannot be locked all the
     * same has a lock file this node cannot open, or that another process has locked: after a few attempts
     * the promotion fails with that reason.
     *
     * @return false when the service stopped, or another node took the lease, before the table was flushed
     */
    private boolean flushTableForPromotion(TableToken token) {
        final CairoConfiguration configuration = engine.getConfiguration();
        boolean isLocked = false;
        engine.setWalApplyPausedTable(token);
        try {
            long pauseMillis = PROMOTION_FLUSH_LOCK_RETRY_MILLIS;
            int lockErrorCount = 0;
            while (isRunning && isLeaseHeld) {
                final String busyReason = engine.lockTableWriter(token, TableUtils.WAL_2_TABLE_WRITE_REASON);
                if (busyReason == null) {
                    isLocked = true;
                    break;
                }
                lockErrorCount = WriterPool.OWNERSHIP_REASON_MISSING.equals(busyReason) ? lockErrorCount + 1 : 0;
                if (lockErrorCount == PROMOTION_FLUSH_LOCK_ERROR_LIMIT) {
                    throw tableLockError(token);
                }
                if (pauseMillis == PROMOTION_FLUSH_LOCK_RETRY_MILLIS) {
                    LOG.info().$("waiting for the writer of a table to flush the table before this node becomes the primary [table=").$(token).I$();
                }
                status = "primary catching up: waiting for the writer of table " + token.getTableName() + " to flush the table";
                sleepQuietly(pauseMillis);
                pauseMillis = Math.min(2 * pauseMillis, PROMOTION_FLUSH_LOCK_RETRY_MAX_MILLIS);
            }
            if (!isLocked) {
                return false;
            }
            try (TableMetadata metadata = engine.getTableMetadata(token)) {
                DurableEpochManifest.fsyncTableFiles(configuration, token, metadata.getTimestampType(), metadata.getPartitionBy());
            }
            return true;
        } finally {
            engine.setWalApplyPausedTable(null);
            if (isLocked) {
                engine.unlockTableWriter(token);
            }
            engine.notifyWalTxnCommitted(token);
        }
    }

    /**
     * Makes this node the writable primary, unless another node took the lease since the takeover. A
     * renewal that finds the lease lost holds the same lock: it fences a primary, and sends a node that is
     * not one yet back to catching up.
     */
    private boolean openWrites() {
        indexLock.lock();
        try {
            if (!isLeaseHeld) {
                return false;
            }
            engine.setRole(ReplicatedCairoEngine.EngineRole.PRIMARY, null);
            return true;
        } finally {
            indexLock.unlock();
        }
    }

    // the caller holds indexLock; isCommit is false for a renewal that carries no upload
    private boolean writeIndex(ReplicationIndex idx, boolean isReleased, boolean isCommit) {
        // the lease counts from before the request: the store accepted the write no earlier than this
        final long writeStartNanos = nanoTime();
        try {
            indexClient.write(idx, config.getCompressionLevel());
        } catch (ObjectStoreException e) {
            // S3 answers a conditional replace of an object that is gone with "not found"
            final boolean isConflict = e.getKind() == ObjectStoreException.Kind.PRECONDITION_FAILED
                    || e.getKind() == ObjectStoreException.Kind.NOT_FOUND;
            if (!isConflict && !e.isRetryable()) {
                throw e;
            }
            // Ask the index itself what happened. The write may have landed despite the error; a store
            // client that retries a request whose answer was lost even reports a conflict with its own
            // first attempt.
            final ReplicationIndex current;
            try {
                current = indexClient.read();
            } catch (ObjectStoreException readError) {
                if (!readError.isRetryable()) {
                    throw readError;
                }
                LOG.error().$("could not commit the replication index, will retry [error=").$safe(e.getMessage()).I$();
                return false;
            } catch (RuntimeException readError) {
                // somebody replaced the index with something this node cannot read
                LOG.critical().$("the replication index is unreadable [error=").$safe(String.valueOf(readError.getMessage())).I$();
                onLeaseLost("the replication index in the object store is unreadable: this node lost its lease");
                return false;
            }
            final boolean isOurs = current != null && instanceId.equals(current.getOwnerInstanceId());
            final boolean isOurTerm = current != null && current.getSequence() == idx.getSequence() && current.getEpoch() == idx.getEpoch()
                    && (isOurs || current.isReleased());
            if (isOurTerm && current.getRenewedAt() == idx.getRenewedAt() && current.isReleased() == isReleased) {
                LOG.info().$("replication index commit landed despite an error [sequence=").$(idx.getSequence()).I$();
            } else if (isOurTerm) {
                // an earlier write of this node landed without it noticing, and the store holds that one,
                // not this one: build the next index on top of it
                sequence = current.getSequence();
                lastCommittedIndex = current;
                LOG.info().$("an earlier replication index commit had landed, committing again [sequence=").$(sequence).I$();
                return false;
            } else if (current == null ? sequence == 0 : current.getSequence() == sequence) {
                // the index this write was based on is still there: the write did not land and nobody
                // else wrote; the read above refreshed the tag the next attempt compares against
                LOG.error().$("could not commit the replication index, will retry [error=").$safe(e.getMessage()).I$();
                return false;
            } else {
                onLeaseLost(current == null
                        ? "the replication index is gone from the object store: this node lost its lease"
                        : "another primary replaced the replication index: this node lost its lease");
                return false;
            }
        }
        sequence = idx.getSequence();
        lastCommittedIndex = idx;
        // the lease counts from when the write was sent, so the next renewal is due from then too: a
        // write that took long must not push the next one past the end of the lease
        lastIndexWriteNanos = writeStartNanos;
        lastIndexWriteEndNanos = nanoTime();
        if (!isReleased) {
            engine.renewLease(writeStartNanos + TimeUnit.MILLISECONDS.toNanos(leaseMillis()));
        }
        if (isCommit) {
            for (TableUploader u : uploaders.values()) {
                synchronized (u) {
                    u.onCommitted();
                }
            }
        }
        return true;
    }

    /**
     * The coordinator renews the lease with every index it commits and, when idle, every keepalive
     * interval. A long upload or cleanup round keeps it from both, and the engine refuses writes once
     * the lease lapses. This thread renews the lease for it one keepalive interval after the last
     * accepted index write was sent, which leaves one and a half intervals for the renewal to land.
     * So a reachable store never makes a healthy primary read-only. The store accepts its write, like
     * any index write, only if no other node wrote the index.
     * <p>
     * It runs from the takeover, before the node flushes its tables and opens writes, until the lease is
     * released, the node fences itself or the coordinator ends. The shutdown drain is included: that is the
     * longest round of all, and a node waiting for the lease must not take it mid-drain.
     * <p>
     * It renews only while replication is alive: the coordinator passes through its loop, requests
     * return, listings deliver keys, or an upload is within the time its size allows. When none of
     * that happens for the stall limit, the coordinator is stuck, nothing is being replicated, and the
     * lease is left to lapse: the node turns read-only and another node can take the store over. The
     * flush that precedes the opening of writes shows progress only with each table it finishes, and has ten
     * times as long for that. A node whose flush ends after its lease lapsed opens no writes before the store
     * accepts a renewal.
     */
    private void leaseKeeperMain() {
        final long dueNanos = TimeUnit.MILLISECONDS.toNanos(config.getKeepaliveInterval());
        final long pauseMillis = Math.max(1, config.getKeepaliveInterval() / 4);
        boolean isStalled = false;
        try {
            while (!isLeaseKeeperStopped && !isCrashed && engine.getRole() != ReplicatedCairoEngine.EngineRole.FENCED) {
                final long idleNanos = store.getIdleNanos();
                final long limitMillis = isPromotionFlushRunning ? promotionFlushLimitMillis : stallLimitMillis;
                if (!isLeaseHeld) {
                    // another node took the lease before this one opened writes; the coordinator waits for it again
                    isStalled = false;
                } else if (idleNanos >= TimeUnit.MILLISECONDS.toNanos(limitMillis)) {
                    if (!isStalled) {
                        isStalled = true;
                        LOG.critical().$("the replication coordinator made no progress, its lease is left to lapse [idleMs=")
                                .$(TimeUnit.NANOSECONDS.toMillis(idleNanos)).I$();
                    }
                } else if (nanoTime() - lastIndexWriteNanos >= dueNanos) {
                    isStalled = false;
                    try {
                        if (renewLeaseOnly(dueNanos)) {
                            LOG.info().$("replication lease renewed while the coordinator is busy [sequence=").$(sequence).I$();
                        }
                    } catch (Throwable th) {
                        LOG.error().$("could not renew the replication lease, will retry [error=").$safe(String.valueOf(th.getMessage())).I$();
                    }
                }
                try {
                    Thread.sleep(pauseMillis);
                } catch (InterruptedException e) {
                    break;
                }
            }
        } finally {
            Path.clearThreadLocals();
            releaseUse();
        }
    }

    private void startLeaseKeeper() {
        if (leaseKeeperThread != null) {
            // an earlier takeover of this run started it
            return;
        }
        // the coordinator holds a use, so there is one to take
        if (!acquireUse()) {
            return;
        }
        final Thread t = newThread(this::leaseKeeperMain, "qdb-replication-lease");
        leaseKeeperThread = t;
        try {
            t.start();
        } catch (Throwable th) {
            releaseUse();
            throw th;
        }
    }

    private void fence(String reason) {
        LOG.critical().$("replication fenced this node [reason=").$(reason).I$();
        status = "fenced: " + reason;
        isLeaseHeld = false;
        engine.setRole(ReplicatedCairoEngine.EngineRole.FENCED, reason);
        isRunning = false;
    }

    // what keeps this node from locking a table whose writer nobody in this process holds
    private CairoException tableLockError(TableToken token) {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        try (Path lockFile = new Path()) {
            TableUtils.lockName(lockFile.of(engine.getConfiguration().getDbRoot()).concat(token));
            final long fd = ff.openRWNoCache(lockFile.$(), CairoConfiguration.O_NONE);
            final int errno = fd < 0 ? ff.errno() : 0;
            if (fd > -1) {
                ff.close(fd);
            }
            return CairoException.critical(errno).put("could not lock a table to flush it before this node becomes the primary [table=").put(token.getTableName())
                    .put(", lockFile=").put(lockFile)
                    .put(", error=").put(fd < 0 ? "could not open the lock file" : "another process holds the lock")
                    .put(']');
        }
    }

    // another node committed an index after the one this node last saw
    private void onLeaseLost(String reason) {
        isLeaseHeld = false;
        if (engine.isPrimaryRole()) {
            fence(reason);
        } else {
            // not writable yet, so nothing of this node's is at stake: catch up and wait for the lease again
            LOG.info().$("another node took the replication lease first, waiting for it again").$();
        }
    }

    // makes the uploader visible and hands it the closes that arrived before it existed
    private void registerUploader(String tableDir, TableUploader u) {
        final List<long[]> closes;
        synchronized (earlyCloses) {
            uploaders.put(tableDir, u);
            closes = earlyCloses.remove(tableDir);
        }
        if (closes != null) {
            synchronized (u) {
                for (long[] c : closes) {
                    if (c[1] == WHOLE_WAL) {
                        u.onWalClosed((int) c[0], c[2]);
                    } else {
                        u.onSegmentClosed((int) c[0], (int) c[1], c[2]);
                    }
                }
            }
        }
    }

    // A table created a moment ago has no uploader until the next round picks it up. A segment its
    // writer closes meanwhile must not be forgotten: the uploader releases a segment's marker on that
    // close only, and without it the segment would stay on disk until a restart.
    private TableUploader uploaderOrKeepClose(TableToken token, int walId, int segmentId, long lastTxn) {
        synchronized (earlyCloses) {
            final TableUploader u = uploaders.get(token.getDirName());
            // views and materialized views never get an uploader
            if (u == null && isPrimary && !token.isView() && !token.isMatView()) {
                earlyCloses.computeIfAbsent(token.getDirName(), k -> new ArrayList<>()).add(new long[]{walId, segmentId, lastTxn});
            }
            return u;
        }
    }

    // frees what the uses share; the last user calls it, so no thread still runs with any of it
    private void freeShared() {
        ReplicationWorker w;
        while ((w = allWorkers.poll()) != null) {
            Misc.free(w);
        }
        indexLock.lock();
        try {
            isIndexClientClosed = true;
            indexClient.close();
        } finally {
            indexLock.unlock();
        }
        Misc.free(policy);
        Misc.free(pins);
        Misc.free(store);
        path.close();
    }

    private void releaseUse() {
        final boolean isLast;
        synchronized (useLock) {
            isLast = --useCount == 0;
            useLock.notifyAll();
        }
        if (isLast) {
            try {
                freeShared();
            } finally {
                synchronized (useLock) {
                    isSharedFreed = true;
                    useLock.notifyAll();
                }
            }
        }
    }

    // gives up the calling thread's context, if it has one
    private void releaseWorkerOfThisThread() {
        final ReplicationWorker w = workerSlot.get();
        if (w != null) {
            workerSlot.remove();
            // the last user frees whatever is still registered: only one of the two gets each context
            if (allWorkers.remove(w)) {
                Misc.free(w);
            }
        }
    }

    // the calling thread's buffers, codecs and readers, created on first use
    private ReplicationWorker worker() {
        ReplicationWorker w = workerSlot.get();
        if (w == null) {
            final CairoConfiguration cairoConfig = engine.getConfiguration();
            w = new ReplicationWorker(
                    store,
                    config.getCompressionLevel(),
                    isChecksum,
                    cairoConfig.getFilesFacade(),
                    cairoConfig.getMkDirMode(),
                    engine,
                    workDir
            );
            allWorkers.add(w);
            workerSlot.set(w);
        }
        return w;
    }

    private String loadInstanceId() {
        try {
            final java.nio.file.Path dir = Paths.get(workDir);
            Files.createDirectories(dir);
            final java.nio.file.Path file = dir.resolve(INSTANCE_FILE);
            // a node restored from a checkpoint copy may carry its source's id: it is another instance
            if (Files.exists(file) && !isRestoredAtBoot) {
                final String id = Files.readString(file, StandardCharsets.UTF_8).trim();
                if (!id.isEmpty()) {
                    return id;
                }
            }
            final String id = UUID.randomUUID().toString();
            final java.nio.file.Path tmp = dir.resolve(INSTANCE_FILE + ".tmp");
            Files.writeString(tmp, id, StandardCharsets.UTF_8);
            Files.move(tmp, file, java.nio.file.StandardCopyOption.REPLACE_EXISTING, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            LOG.info().$("new replication instance id [id=").$(id).$(", restoredFromCheckpoint=").$(isRestoredAtBoot).I$();
            return id;
        } catch (java.io.IOException e) {
            throw CairoException.critical(0).put("could not load the replication instance id [dir=").put(workDir)
                    .put(", error=").put(e.getMessage()).put(']');
        }
    }

    // Under SYNC and ADAPTIVE, only what is durable locally: a crash could cut the rest and reissue its
    // numbers. Once a flush of the table's log failed, nothing more of the table goes up. In production that
    // stops the process; where the engine outlives it, another flush can succeed without having written what
    // the failed one lost.
    private long durableTarget(TableUploader u, long last) {
        // the engine resolves the mode: a primary runs the configured one
        final int commitMode = engine.getResolvedCommitMode();
        if (commitMode == CommitMode.ADAPTIVE || commitMode == CommitMode.SYNC) {
            final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTrackerIfExists(u.getToken());
            final long pending = u.getPendingTxn();
            if (tracker != null && tracker.isDropped()) {
                // A dropped table has no frontier to wait for. The drop flushed the log, its record is the
                // last one, and no writer flushes the table again; an apply still running when the drop
                // landed can publish a save point afterwards and leave the frontier below the drop for good.
                return tracker.isDurableFrontierFenced() ? pending : last;
            }
            if (tracker != null) {
                final long durable = tracker.getLocalDurableSeqTxn();
                if (last <= pending || durable >= last) {
                    return last;
                }
                if (durable >= pending) {
                    return durable;
                }
                if (tracker.isDurableFrontierFenced()) {
                    return pending;
                }
                // The frontier says nothing about the records after the uploaded ones: no writer flushed
                // the log since the start, or the uploads ran ahead of it. Those records may be in the
                // page cache only, so the log is flushed here, from the first of them on, before any goes
                // up. The writers made their own segment files durable before they sequenced.
                long covered;
                try {
                    covered = engine.getTableSequencerAPI().fdatasyncTxnLog(u.getToken(), pending + 1);
                } catch (CairoException e) {
                    if (!e.isTableDropped()) {
                        throw e;
                    }
                    // dropped, with a tracker that did not say so: the drop flushed the log, as above
                    covered = last;
                }
                // The flush of another thread can have failed since the check above. The system reports a
                // lost write once, so this flush succeeded all the same.
                return tracker.isDurableFrontierFenced() ? pending : Math.max(pending, Math.min(last, covered));
            }
        }
        return last;
    }

    // see TableReplayer.isSameHistory()
    private boolean isSameHistory(IndexTable t, TableToken token) {
        return TableReplayer.isSameHistory(engine, worker(), t, token);
    }

    private long localLastTxn(TableUploader u) {
        final TableToken token = u.getToken();
        try {
            return engine.getTableSequencerAPI().lastTxn(token);
        } catch (CairoException e) {
            // a dropped table: read the log itself, which the drop leaves in place until it is uploaded
            return logLastTxn(token.getDirName());
        }
    }

    // the last transaction in the sequencer log of a table directory, read from the log files
    private long logLastTxn(CharSequence dirName) {
        final TxnLogReader r = worker().getTxnLogReader();
        try {
            return r.of(engine.getConfiguration().getDbRoot(), dirName).getMaxTxn();
        } finally {
            r.closeFiles();
        }
    }

    // The clock of the lease. The timings that the lease depends on or that pace the rounds read it: the
    // lease wait and its renewals, keepalives, the throttle window, housekeeping and the cleaner's pace.
    // What waits for threads (close(), the joins, the waits for uses) and the sleeps keep to the system
    // clock: a test clock that jumps or stands still must not cut those waits short or stretch them.
    private long nanoTime() {
        return engine.getNanoTime();
    }

    // the token of a table this node dropped and whose directory the purge job has not removed yet
    private @Nullable TableToken droppedToken(CharSequence dirName) {
        final io.questdb.cairo.TableNameRegistry registry = engine.getTableNameRegistry();
        if (registry.isWalTableDropped(dirName)) {
            final TableToken token = registry.getTokenByDirName(dirName);
            if (token != null && policy.isReplicated(token)) {
                return token;
            }
        }
        return null;
    }

    /**
     * The table this node holds, or dropped and did not purge yet, under the directory name of the entry;
     * null when there is none. A dropped one matters only while the entry is alive.
     */
    private @Nullable TableToken localTable(IndexTable t) {
        final TableToken token = engine.getTableTokenByDirName(t.getDirName());
        return token != null || t.isDropped() ? token : droppedToken(t.getDirName());
    }

    // sets up an uploader for each replicated table, and ends the entries that checkTableHistories() let pass
    private void prepareUploaders(@Nullable ReplicationIndex idx) {
        // by directory name, which only one live history can have
        final HashMap<String, IndexTable> live = new HashMap<>();
        retainedEntries.clear();
        if (idx != null) {
            for (int i = 0, n = idx.getTables().size(); i < n; i++) {
                final IndexTable t = idx.getTables().getQuick(i);
                // histories that ended stay listed until the cleaner removes them, however many one directory had
                if (t.isDropped() || live.putIfAbsent(t.getDirName(), t) != null) {
                    retainedEntries.put(t.getKey(), t);
                }
            }
        }
        final ObjHashSet<TableToken> tokens = new ObjHashSet<>();
        engine.getTableTokens(tokens, false);
        for (int i = 0, n = tokens.size(); i < n; i++) {
            final TableToken token = tokens.get(i);
            if (token.isView() || token.isMatView()) {
                LOG.advisory().$("views and materialized views are not replicated in this version [name=").$(token).I$();
                continue;
            }
            if (!policy.isReplicated(token)) {
                continue;
            }
            final IndexTable t = live.get(token.getDirName());
            final long local = engine.getTableSequencerAPI().lastTxn(token);
            final TableUploader u;
            if (t != null && isSameHistory(t, token)) {
                live.remove(token.getDirName());
                u = new TableUploader(token, t, true);
            } else {
                // new to the store, or its history starts over and the one the store holds ends below
                u = newUploader(token, local);
                // an ended history goes on when the operator promotes a copy that still has the table
                retainedEntries.remove(u.getEntry().getKey());
            }
            u.setStartupLastTxn(local, path, engine.getConfiguration().getDbRoot(), engine.getConfiguration().getFilesFacade());
            registerUploader(token.getDirName(), u);
            dirtyTables.put(token.getDirName(), Boolean.TRUE);
        }
        for (IndexTable t : live.values()) {
            final TableToken token = localTable(t);
            if (token != null && !isSameHistory(t, token)) {
                // The operator confirmed it, see checkTableHistories(). The entry ends as a dropped table's
                // does, without a drop record: replicas keep the copy they hold and get nothing more for it,
                // and the cleaner frees the store.
                t.setDropped(engine.getConfiguration().getMicrosecondClock().getTicks());
                LOG.advisory().$("the replicated history of a table ends, as ").$(END_TABLE_HISTORY_FILE)
                        .$(" says; replicas keep their copy as it is and need a new checkpoint copy of the table [table=")
                        .$safe(t.getTableName()).$(", dirName=").$safe(t.getDirName()).$(", storeLastTxn=").$(t.getLastTxn()).I$();
            } else if (token != null && engine.getTableTokenByDirName(t.getDirName()) == null) {
                // dropped here before the drop reached the store: the rest of its log goes up, the drop
                // record last, so that replicas drop the table too
                final TableUploader u = new TableUploader(token, t, true);
                u.setStartupLastTxn(logLastTxn(t.getDirName()), path, engine.getConfiguration().getDbRoot(), engine.getConfiguration().getFilesFacade());
                registerUploader(t.getDirName(), u);
                dirtyTables.put(t.getDirName(), Boolean.TRUE);
                LOG.advisory().$("table was dropped before its drop was uploaded, uploading it now [table=").$(token).I$();
                continue;
            }
            // what is still alive here is a table this node does not replicate any more: the store keeps it
            retainedEntries.put(t.getKey(), t);
        }
        isUploadersPrepared = true;
    }

    /**
     * Marks dirty every table whose sequencer is ahead of its uploads. The commit callbacks do that for
     * each transaction but one kind: the sequencer reports no structural change or rename of a table
     * whose WAL apply is suspended, so such a transaction would wait for the table's next data commit.
     * Runs with every keepalive; the tracker follows the log for every transaction, suspended or not.
     */
    private void markLaggingTablesDirty() {
        final TableSequencerAPI api = engine.getTableSequencerAPI();
        for (TableUploader u : uploaders.values()) {
            final long pending;
            final TableToken token;
            synchronized (u) {
                if (u.isDropCommitted()) {
                    continue;
                }
                pending = u.getPendingTxn();
                token = u.getToken();
            }
            final SeqTxnTracker tracker = api.getTxnTrackerIfExists(token);
            if (tracker != null && tracker.getSeqTxn() > pending) {
                dirtyTables.put(token.getDirName(), Boolean.TRUE);
            }
        }
    }

    private Thread newThread(Runnable r, String name) {
        final Thread t = threadFactory.newThread(r);
        t.setName(name);
        t.setDaemon(true);
        return t;
    }

    private TableUploader newUploader(TableToken token, long localLastTxn) {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        path.of(engine.getConfiguration().getDbRoot()).concat(token.getDirName()).concat(WalUtils.SEQ_DIR).slash()
                .put(ReplicationWalDirectoryPolicy.UPLOAD_PENDING_MARKER);
        // A sequencer created under replication carries the marker, and all of its WAL is still here. One
        // that also carries the other marker belongs to a table that held data before its first
        // replicated transaction: it existed before replication, or was converted from a non-WAL table.
        final boolean hasPendingMarker = ff.exists(path.$());
        final int seqLen = path.size() - ReplicationWalDirectoryPolicy.UPLOAD_PENDING_MARKER.length();
        final boolean isCreatedUnderReplication = hasPendingMarker
                && !ff.exists(path.trimTo(seqLen).put(ReplicationWalDirectoryPolicy.PREEXISTING_MARKER).$());
        final IndexTable t = new IndexTable().of(
                token.getTableId(),
                readCreateTimestamp(token),
                token.getDirName(),
                token.getTableName(),
                IndexTable.KIND_TABLE,
                config.getSequencerPartTxnCount()
        );
        t.setFirstTxn(isCreatedUnderReplication ? 1 : localLastTxn + 1);
        t.setLastTxn(t.getFirstTxn() - 1);
        if (!isCreatedUnderReplication) {
            LOG.advisory().$("table existed before replication; replicas need a checkpoint copy of it [table=").$(token)
                    .$(", firstReplicatedTxn=").$(t.getFirstTxn()).I$();
            // Keep its sequencer until its drop, if any, is uploaded. The other marker goes first: a start
            // that finds the pending marker alone takes the table for one created under replication.
            path.of(engine.getConfiguration().getDbRoot()).concat(token.getDirName()).concat(WalUtils.SEQ_DIR).slash();
            policy.markPreexisting(path);
            policy.initDirectory(path, token);
        }
        // The create manifest builds an empty table, which is what a table created under replication was
        // before its first transaction. A table that held data before it has none: a replica without a
        // copy of it must not start it empty, and one bootstrapped from a checkpoint needs no manifest.
        return new TableUploader(token, t, !isCreatedUnderReplication);
    }

    // a thread of the worker pool
    private Thread newWorkerThread(Runnable r) {
        final Thread t = new Thread(() -> {
            // the coordinator submits, and it holds a use: a pool thread that finds none left started
            // after the last use was given back, and has nobody to work for
            if (!acquireUse()) {
                return;
            }
            try {
                r.run();
            } finally {
                releaseWorkerOfThisThread();
                Path.clearThreadLocals();
                releaseUse();
            }
        }, "qdb-replication-worker");
        t.setDaemon(true);
        return t;
    }

    /**
     * One primary round. With {@code isUpload}, it sets up the tables created since the last round,
     * uploads what the dirty tables hold, one batch per table, and commits the index when there is
     * anything to commit or a keepalive is due; without it, it only commits the index.
     *
     * @return the number of transactions uploaded
     */
    private long primaryRound(boolean isUpload) {
        if (!isUpload) {
            commitIndex(false);
            return 0;
        }
        // Pick up tables created since the last round. A table whose uploader cannot be set up stays
        // listed: a later round retries it, and a stop does not release the lease without it.
        List<String> failedSetups = null;
        for (TableToken token : createdTables.values()) {
            final String dir = token.getDirName();
            if (!uploaders.containsKey(dir) && !token.isView() && !token.isMatView()) {
                try {
                    registerUploader(dir, newUploader(token, 0));
                } catch (Throwable th) {
                    // the listener reports a table before the name registry lists it, so only the disk can
                    // tell a table that is gone
                    if (!engine.getConfiguration().getFilesFacade().exists(path.of(engine.getConfiguration().getDbRoot()).concat(dir).$())) {
                        // dropped and purged before it was set up: the store never knew it, and nothing is left to upload
                        createdTables.remove(dir);
                        // nor is an uploader ever coming for the closes kept for it
                        synchronized (earlyCloses) {
                            earlyCloses.remove(dir);
                        }
                        LOG.advisory().$("a new table is gone before its upload was set up [table=").$(token).I$();
                    } else {
                        LOG.error().$("could not set up the upload of a new table, will retry [table=").$(token)
                                .$(", error=").$(th).I$();
                        if (failedSetups == null) {
                            failedSetups = new ArrayList<>();
                        }
                        failedSetups.add(dir);
                    }
                    continue;
                }
                dirtyTables.put(dir, Boolean.TRUE);
            }
            createdTables.remove(dir);
        }
        final List<String> dirs = new ArrayList<>();
        final List<Future<Long>> futures = new ArrayList<>();
        for (String dir : dirtyTables.keySet()) {
            dirtyTables.remove(dir);
            final TableUploader u = uploaders.get(dir);
            if (u == null || u.isDropCommitted()) {
                continue;
            }
            final Future<Long> future;
            try {
                future = executor.submit(() -> {
                    synchronized (u) {
                        try {
                            final TableToken current = engine.getTableTokenByDirName(dir);
                            if (current != null) {
                                u.setToken(current);
                            }
                            final long last = localLastTxn(u);
                            final long n = u.upload(engine, worker(), epoch, durableTarget(u, last), UPLOAD_BATCH);
                            if (u.getPendingTxn() < last) {
                                // more to upload: a batch limit or a durable frontier still behind the log
                                dirtyTables.put(dir, Boolean.TRUE);
                            }
                            return n;
                        } catch (Throwable th) {
                            // retried on the next round
                            dirtyTables.put(dir, Boolean.TRUE);
                            LOG.error().$("table upload failed, will retry [table=").$(u.getToken()).$(", error=").$(th).I$();
                            return 0L;
                        }
                    }
                });
            } catch (RejectedExecutionException e) {
                // the stop shut the pool down: this table, and those not reached yet, are still to upload
                dirtyTables.put(dir, Boolean.TRUE);
                throw e;
            }
            dirs.add(dir);
            futures.add(future);
        }
        if (failedSetups != null) {
            // the throttle window brings the retry
            for (int i = 0, n = failedSetups.size(); i < n; i++) {
                dirtyTables.put(failedSetups.get(i), Boolean.TRUE);
            }
        }
        long uploaded = 0;
        boolean hasPending = false;
        for (int i = 0, n = futures.size(); i < n; i++) {
            try {
                uploaded += futures.get(i).get();
            } catch (InterruptedException e) {
                // The stop gave up waiting for this round, whose uploads may still be running. Nothing is
                // committed, and the tables not waited for count as not uploaded, so the stop keeps the
                // lease. The interrupt stays for the drain to see.
                Thread.currentThread().interrupt();
                for (int j = i; j < n; j++) {
                    dirtyTables.put(dirs.get(j), Boolean.TRUE);
                }
                LOG.error().$("replication upload round interrupted [tablesLeft=").$(n - i).I$();
                return uploaded;
            } catch (Exception e) {
                dirtyTables.put(dirs.get(i), Boolean.TRUE);
                final Throwable cause = e.getCause() != null ? e.getCause() : e;
                LOG.error().$("table upload failed, will retry [error=").$safe(String.valueOf(cause.getMessage())).I$();
            }
        }
        for (TableUploader u : uploaders.values()) {
            hasPending |= u.hasPending();
        }
        final boolean isKeepaliveDue = isKeepaliveDue();
        if (hasPending || isKeepaliveDue) {
            if (commitIndex(false) && uploaded > 0) {
                status = "primary, epoch " + epoch;
                for (TableUploader u : uploaders.values()) {
                    synchronized (u) {
                        u.releaseMarkers(policy, path, engine.getConfiguration().getDbRoot());
                    }
                }
            }
        }
        return uploaded;
    }

    private void primaryMain() {
        // catch up, take the lease, open writes
        ReplicationIndex idx;
        status = "primary catching up";
        while (true) {
            if (!isRunning) {
                return;
            }
            try {
                idx = indexClient.read();
                // Only an answer of the store clears the error of the previous attempt. A read from a store
                // that is down can take minutes to time out, and the status names the cause all that time.
                status = "primary catching up";
                checkStore(idx);
                if (!isCaughtUp(idx)) {
                    continue;
                }
                if (!acquireLease()) {
                    return;
                }
                final Runnable hook = takeoverHook;
                if (hook != null) {
                    hook.run();
                }
                // the previous owner may have committed more while this node waited: catch up again; a
                // commit that still slips in makes the index write below fail and the loop start over
                idx = indexClient.read();
                if (!mayReplace(idx)) {
                    LOG.info().$("the replication lease owner wrote again, waiting for the lease again [owner=")
                            .$(idx.getOwnerInstanceId()).I$();
                    continue;
                }
                // this may be another index than the one checked above: the store had none then, or the
                // one it had changed hands
                checkStore(idx);
                if (!isCaughtUp(idx)) {
                    continue;
                }
                epoch = (idx != null ? idx.getEpoch() : 0) + 1;
                sequence = idx != null ? idx.getSequence() : 0;
                if (idx != null) {
                    // the catch-up can take long: a confirmation withdrawn meanwhile no longer counts
                    checkTableHistories(idx);
                }
                isUploadersPrepared = false;
                uploaders.clear();
                prepareUploaders(idx);
                for (TableUploader u : uploaders.values()) {
                    if (!u.isDropCommitted()) {
                        u.loadPart(worker());
                    }
                }
                // the marker allows one promotion: it goes before the store changes hands, and a marker
                // that cannot be removed stops the promotion instead of allowing every later one
                if (!removeMigrationMarker(idx)) {
                    return;
                }
                if (!commitIndex(false)) {
                    continue;
                }
                if (!removeEndedHistoriesFile()) {
                    return;
                }
            } catch (ObjectStoreException e) {
                // the store is unreachable or refuses the node: nothing is decided, so the node stays
                // read-only and keeps trying instead of fencing itself until a restart
                status = "primary catching up, object store error: " + e.getMessage();
                LOG.error().$("replication cannot reach the object store while starting, will retry [error=").$safe(e.getMessage()).I$();
                sleepQuietly(config.getRetryInterval());
                continue;
            }
            // The store is this node's. The flush can take long, so the lease keeper starts before it. A
            // node that lost the lease all the same is not writable yet: it starts over.
            isLeaseHeld = true;
            store.touch();
            startLeaseKeeper();
            if (flushForPromotion() && openWrites()) {
                break;
            }
        }
        status = "primary, epoch " + epoch;
        LOG.advisory().$("replication primary is writable [epoch=").$(epoch).$(", instance=").$(instanceId)
                .$(", store=").$(store.getDescription()).I$();
        isMigrationAllowed = false;
        long firstDirtyNanos = 0;
        boolean wasLeaseLapsed = false;
        while (isRunning) {
            store.touch();
            final long window = config.getThrottleWindowDuration();
            if (engine.isLeaseLapsed()) {
                // The node refuses writes by now. Another node may have taken the store over, so nothing
                // goes up and nothing is deleted until the store accepts this node's next index, which it
                // does only if nobody replaced the one this node wrote last. If somebody did, the node fences.
                if (!wasLeaseLapsed) {
                    wasLeaseLapsed = true;
                    status = "primary, lease lapsed: read-only until the object store accepts a renewal";
                    LOG.critical().$("replication lease lapsed, the primary is read-only until it renews it [epoch=").$(epoch).I$();
                }
                if (!renewLapsedLease()) {
                    if (isRunning) {
                        sleepQuietly(config.getRetryInterval());
                    }
                    continue;
                }
            }
            if (wasLeaseLapsed) {
                wasLeaseLapsed = false;
                status = "primary, epoch " + epoch;
                LOG.advisory().$("replication lease renewed, the primary accepts writes again [epoch=").$(epoch).I$();
            }
            if (!dirtyTables.isEmpty() && firstDirtyNanos == 0) {
                firstDirtyNanos = nanoTime();
            }
            final boolean isWindowDue = firstDirtyNanos != 0 && nanoTime() - firstDirtyNanos >= TimeUnit.MILLISECONDS.toNanos(window);
            final boolean isKeepaliveDue = isKeepaliveDue();
            if (isKeepaliveDue) {
                markLaggingTablesDirty();
            }
            // a new table sets isNonDataPending unless structural changes wait for the window too
            final boolean isUploadDue = isNonDataPending || isWindowDue;
            if (isUploadDue || isKeepaliveDue) {
                if (isUploadDue) {
                    isNonDataPending = false;
                    firstDirtyNanos = 0;
                }
                try {
                    // a keepalive alone renews the lease and leaves data to its window
                    primaryRound(isUploadDue);
                } catch (ObjectStoreException e) {
                    LOG.error().$("replication upload round failed, will retry [error=").$safe(e.getMessage()).I$();
                    sleepQuietly(config.getRetryInterval());
                } catch (Throwable th) {
                    // an unforeseen failure must not end the coordinator: the node would stay writable
                    // with nothing uploading and the lease running out
                    LOG.critical().$("replication upload round failed unexpectedly, will retry [error=").$(th).I$();
                    sleepQuietly(config.getRetryInterval());
                }
                continue;
            }
            runHousekeeping(true);
            awaitWake(Math.max(1, Math.min(window, config.getKeepaliveInterval()) / 4), true);
        }
        // drain what is committed, then hand the lease over
        if (engine.isPrimaryRole() && !isCrashed) {
            try {
                drainAndRelease();
            } catch (Throwable th) {
                LOG.error().$("could not drain replication uploads at shutdown [error=").$safe(String.valueOf(th.getMessage())).I$();
            }
        }
    }

    /**
     * Uploads every committed transaction, batch after batch, and only then releases the lease. A
     * released lease tells the next primary that the store is complete and that it need not wait; when
     * the drain falls short (a store failure, the deadline), the lease stays held and expires on its
     * own, as after a crash.
     */
    private void drainAndRelease() {
        if (engine.isLeaseLapsed() && !renewLapsedLease()) {
            LOG.error().$("replication stops with a lapsed lease it could not renew; nothing more is uploaded").$();
            return;
        }
        for (TableUploader u : uploaders.values()) {
            dirtyTables.put(u.getToken().getDirName(), Boolean.TRUE);
        }
        // close() interrupts the coordinator once it has waited shutdownTimeoutMillis() for it: no
        // round starts in the second half of that wait, which is left to the round in progress and to
        // the release. Measured on the clock of close(), the system's.
        final long closeStarted = closeStartedNanos;
        final long deadline = (closeStarted != 0 ? closeStarted : System.nanoTime()) + TimeUnit.MILLISECONDS.toNanos(shutdownTimeoutMillis() / 2);
        while (deadline - System.nanoTime() > 0) {
            store.touch();
            final long uploaded = primaryRound(true);
            if (uploaded == 0 || dirtyTables.isEmpty() || !engine.isPrimaryRole()) {
                break;
            }
        }
        if (!engine.isPrimaryRole()) {
            return;
        }
        if (dirtyTables.isEmpty() && createdTables.isEmpty()) {
            if (commitIndex(true)) {
                LOG.info().$("replication drained and released the lease [epoch=").$(epoch).I$();
            } else {
                LOG.error().$("replication uploaded everything but could not release the lease; it stays held until it expires").$();
            }
            return;
        }
        LOG.error().$("replication stops with transactions it could not upload; the lease stays held until it expires [tables=")
                .$(dirtyTables.size() + createdTables.size()).I$();
    }

    /**
     * How long a primary may act on one accepted index write. Another node takes the store over once
     * the index has not changed for three keepalive intervals, counted from when that node first saw
     * it, which is never before the write. This primary stops half an interval earlier: the margin
     * covers a write that passed the lease check just before the bound.
     */
    private long leaseMillis() {
        return config.getKeepaliveInterval() * 5 / 2;
    }

    // how long a request that is not an upload may take with all its attempts and the pauses between them
    private long requestTimeLimitMillis() {
        return (config.getRetryAttempts() + 2) * config.getRequestBaseTimeout()
                + io.questdb.replication.store.ObjectStoreUtils.totalRetryPause(config.getRetryAttempts(), config.getRetryInterval());
    }

    private long shutdownTimeoutMillis() {
        return Math.max(5_000, 3 * config.getRequestBaseTimeout());
    }

    // what a node must pass before it takes over the store that holds this index
    private void checkStore(@Nullable ReplicationIndex idx) {
        if (idx != null) {
            checkMayBecomePrimary(idx);
            if (!engine.getDataID().isInitialized()) {
                throw ReplicationException.divergence("this primary has no database id");
            }
            adoptDataId(idx);
            checkTableHistories(idx);
        }
    }

    /**
     * Refuses the takeover when this node's copy of a table is not the one whose history the store holds:
     * a non-WAL table the store holds as a WAL table, or a WAL table of another creation, see
     * {@link TableReplayer#isSameHistory}. Taking over with it ends the store's history of the table, and
     * the WAL cleaner deletes it. Nothing on this node tells whether its copy is the newer one, converted
     * here while replication was off, or an older one from a disk that was rolled back, so the node never
     * decides that: the operator confirms it for each table in {@value #END_TABLE_HISTORY_FILE}. The file
     * counts while it is there, and a table it lists that is no such table is ignored.
     */
    private void checkTableHistories(ReplicationIndex idx) {
        final HashSet<String> confirmed = readEndedHistories();
        final StringBuilder unconfirmed = new StringBuilder();
        final ObjList<IndexTable> tables = idx.getTables();
        for (int i = 0, n = tables.size(); i < n; i++) {
            final IndexTable t = tables.getQuick(i);
            if (t.isDropped()) {
                // a history that ended: the local table may be its successor
                continue;
            }
            final TableToken token = localTable(t);
            if (token != null && !isSameHistory(t, token) && !confirmed.remove(t.getDirName())) {
                final String table = "[table=" + t.getTableName() + ", dirName=" + t.getDirName() + ", isWal=" + token.isWal()
                        + ", storeLastTxn=" + t.getLastTxn() + ']';
                // a record of its own: the log cuts one that lists many tables
                LOG.critical().$("this node's copy of a table is not the one the object store holds ").$safe(table).$();
                unconfirmed.append(unconfirmed.isEmpty() ? "" : ", ").append(table);
            }
        }
        for (String dirName : confirmed) {
            LOG.advisory().$("ignoring a table listed in ").$(END_TABLE_HISTORY_FILE)
                    .$(": this node holds no other table under the name than the object store does [dirName=").$safe(dirName).I$();
        }
        if (!unconfirmed.isEmpty()) {
            throw ReplicationException.divergence("this node's copy of a table is not the one the object store holds"
                    + "; bootstrap this node from a checkpoint copy, or, if this node's copy is to replace the store's, write the dirName of each such"
                    + " table on a line of its own to a file " + END_TABLE_HISTORY_FILE + " in " + engine.getConfiguration().getInstallRoot()
                    + " and restart it: " + unconfirmed);
        }
    }

    private java.nio.file.Path endedHistoriesFile() {
        return Paths.get(engine.getConfiguration().getInstallRoot().toString(), END_TABLE_HISTORY_FILE);
    }

    // the directory names of the tables whose stored history the operator lets this node end
    private HashSet<String> readEndedHistories() {
        final java.nio.file.Path file = endedHistoriesFile();
        final HashSet<String> dirNames = new HashSet<>();
        try {
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (!line.isBlank()) {
                    dirNames.add(line.strip());
                }
            }
        } catch (java.nio.file.NoSuchFileException e) {
            // nothing is confirmed
        } catch (java.io.IOException e) {
            throw ReplicationException.divergence("could not read " + file + ", which names the tables whose history is to end [error=" + e + ']');
        }
        return dirNames;
    }

    /**
     * Uses up the confirmation once the index that ends the histories is committed.
     *
     * @return false when the node fenced itself because it cannot remove the file, which would otherwise
     * confirm later conversions of the same tables too
     */
    private boolean removeEndedHistoriesFile() {
        final java.nio.file.Path file = endedHistoriesFile();
        try {
            if (Files.deleteIfExists(file)) {
                LOG.advisory().$("replication removed ").$(END_TABLE_HISTORY_FILE).$(", this node is the primary").$();
            }
            return true;
        } catch (java.io.IOException e) {
            LOG.critical().$("could not remove ").$(END_TABLE_HISTORY_FILE).$(" [error=").$safe(String.valueOf(e.getMessage())).I$();
            fence("could not remove " + file + ", which ends table histories once; remove it and restart this node");
            return false;
        }
    }

    /**
     * A node configured as primary takes a store over by itself only when it is the store's own
     * primary coming back: the index names it as the owner and holds nothing this node lacks. Any other
     * node needs an empty {@value #MIGRATE_PRIMARY_FILE} file in its install root, as QuestDB Enterprise
     * requires for a restart-based promotion. A replica whose role was set to primary by mistake, or a
     * restored copy started with the wrong role, therefore changes nothing in the store.
     */
    private void checkMayBecomePrimary(ReplicationIndex idx) {
        // The marker counts while it is there: an operator who deletes it while the node still waits
        // for the lease takes the permission back. Once this run removed it, on its way to a takeover
        // that another node's write then foiled, the permission stays for this run.
        if (isMigrationAllowed && (isMarkerRemoved || Files.exists(Paths.get(engine.getConfiguration().getInstallRoot().toString(), MIGRATE_PRIMARY_FILE)))) {
            return;
        }
        final String why;
        if (!instanceId.equals(idx.getOwnerInstanceId())) {
            why = "the object store belongs to another primary [owner=" + idx.getOwnerInstanceId() + ']';
        } else {
            final String behind = firstTableBehind(idx);
            if (behind == null) {
                return;
            }
            why = "this node is behind the object store [table=" + behind + ']';
        }
        throw ReplicationException.divergence(why + "; to make this node the primary, create an empty " + MIGRATE_PRIMARY_FILE
                + " file in " + engine.getConfiguration().getInstallRoot() + " and restart it");
    }

    /**
     * Uses up the marker right before the takeover.
     *
     * @return false when the node fenced itself because it cannot remove the marker
     * @throws ReplicationException when the operator deleted the marker meanwhile and the node may
     *                              not take over the store that holds {@code idx} without it
     */
    private boolean removeMigrationMarker(@Nullable ReplicationIndex idx) {
        if (!isMigrationAllowed || isMarkerRemoved) {
            return true;
        }
        final java.nio.file.Path marker = Paths.get(engine.getConfiguration().getInstallRoot().toString(), MIGRATE_PRIMARY_FILE);
        try {
            if (Files.deleteIfExists(marker)) {
                isMarkerRemoved = true;
                LOG.advisory().$("replication removed ").$(MIGRATE_PRIMARY_FILE).$(", this node becomes the primary").$();
            } else {
                // the operator took the permission back after the last check: the node goes on only if
                // it needs none
                isMigrationAllowed = false;
                if (idx != null) {
                    checkMayBecomePrimary(idx);
                }
            }
            return true;
        } catch (java.io.IOException e) {
            LOG.critical().$("could not remove ").$(MIGRATE_PRIMARY_FILE).$(" [error=").$safe(String.valueOf(e.getMessage())).I$();
            fence("could not remove " + marker + ", which allows one promotion; remove it and restart this node");
            return false;
        }
    }

    // the name of a table the store holds more of than this node, or null
    private String firstTableBehind(ReplicationIndex idx) {
        final ObjList<IndexTable> tables = idx.getTables();
        for (int i = 0, n = tables.size(); i < n; i++) {
            final IndexTable t = tables.getQuick(i);
            final TableToken token = engine.getTableTokenByDirName(t.getDirName());
            if (token == null) {
                // a table this node dropped itself is ahead of the store, not behind it
                if (!t.isDropped() && droppedToken(t.getDirName()) == null) {
                    return t.getTableName();
                }
            } else if (isSameHistory(t, token) && (t.isDropped() || engine.getTableSequencerAPI().lastTxn(token) < t.getLastTxn())) {
                // another table under the same name is neither ahead nor behind: checkTableHistories() deals with it
                return t.getTableName();
            }
        }
        return null;
    }

    // one index write with nothing new in it; true when the store accepted it
    private boolean renewLapsedLease() {
        try {
            return commitIndex(false) && !engine.isLeaseLapsed();
        } catch (ObjectStoreException e) {
            LOG.error().$("could not renew the replication lease, will retry [error=").$safe(e.getMessage()).I$();
            return false;
        } catch (Throwable th) {
            LOG.critical().$("could not renew the replication lease, will retry [error=").$(th).I$();
            return false;
        }
    }

    private long readCreateTimestamp(TableToken token) {
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        path.of(engine.getConfiguration().getDbRoot()).concat(token.getDirName()).concat(WalUtils.SEQ_DIR).concat(WalUtils.TXNLOG_FILE_NAME);
        final long fd = ff.openRO(path.$());
        if (fd < 0) {
            throw CairoException.critical(ff.errno()).put("could not open sequencer log [path=").put(path).put(']');
        }
        try {
            final long v = ff.readNonNegativeLong(fd, 12);
            return v < 0 ? 0 : v;
        } finally {
            ff.close(fd);
        }
    }

    private long replicaRound(boolean isForced) {
        final ReplicationIndex idx = isForced ? indexClient.read() : indexClient.readIfChanged();
        if (idx == null && !isForced) {
            return hasReplicaWork() ? replicaApply(null) : 0;
        }
        if (idx == null) {
            return 0;
        }
        adoptDataId(idx);
        lastIndex = idx;
        return replicaApply(idx);
    }

    private boolean hasReplicaWork() {
        return lastIndex != null;
    }

    private long replicaApply(@Nullable ReplicationIndex fresh) {
        final ReplicationIndex idx = fresh != null ? fresh : lastIndex;
        long total = 0;
        // drops and existing tables first, so that a re-created name is free before its new table arrives
        for (int phase = 0; phase < 2; phase++) {
            final List<Future<Long>> futures = new ArrayList<>();
            final ObjList<IndexTable> tables = idx.getTables();
            for (int i = 0, n = tables.size(); i < n; i++) {
                final IndexTable t = tables.getQuick(i);
                final boolean isKnown = engine.getTableTokenByDirName(t.getDirName()) != null;
                if ((phase == 0) != (isKnown || t.isDropped())) {
                    continue;
                }
                final TableReplayer r = replayers.computeIfAbsent(t.getKey(), TableReplayer::new);
                if (r.isDone() || r.isStale()) {
                    continue;
                }
                futures.add(executor.submit(() -> r.replay(engine, t, worker(), pins, CATCHUP_BATCH)));
            }
            for (Future<Long> f : futures) {
                try {
                    total += f.get();
                } catch (Exception e) {
                    final Throwable cause = e.getCause() != null ? e.getCause() : e;
                    LOG.error().$("table replication failed, will retry [error=").$safe(String.valueOf(cause.getMessage())).I$();
                }
            }
        }
        return total;
    }

    private void replicaMain() {
        status = "replica";
        while (isRunning) {
            long applied = 0;
            try {
                applied = replicaRound(false);
            } catch (ObjectStoreException e) {
                LOG.error().$("replica poll failed, will retry [error=").$safe(e.getMessage()).I$();
            } catch (ReplicationException e) {
                LOG.critical().$("replication stopped [error=").$safe(e.getMessage()).I$();
                status = "stopped: " + e.getMessage();
                return;
            } catch (Throwable th) {
                LOG.critical().$("replica round failed unexpectedly, will retry [error=").$(th).I$();
            }
            runHousekeeping(false);
            if (applied == 0) {
                awaitWake(config.getReplicaPollInterval(), false);
            }
        }
    }

    // checkpoint history uploads on every node, the WAL cleaner on the primary
    private void runHousekeeping(boolean isPrimaryNode) {
        final long now = nanoTime();
        if (!pendingCheckpoints.isEmpty() && now >= nextCheckpointUploadNanos) {
            try {
                uploadCheckpointHistory();
            } catch (Throwable th) {
                LOG.error().$("could not record the checkpoint history, will retry [error=").$(th).I$();
                nextCheckpointUploadNanos = now + TimeUnit.MILLISECONDS.toNanos(config.getCheckpointHistoryLongRetryInterval());
            }
        }
        if (isPrimaryNode && config.isCleanerEnabled()) {
            if (nextCleanerRunNanos == 0) {
                nextCleanerRunNanos = now + TimeUnit.MILLISECONDS.toNanos(config.getCleanerInterval());
            } else if (now >= nextCleanerRunNanos) {
                try {
                    runCleaner();
                } catch (Throwable th) {
                    LOG.error().$("WAL cleaner run failed, will retry [error=").$(th).I$();
                }
                nextCleanerRunNanos = nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.getCleanerInterval());
            }
        }
    }

    private void runCleaner() {
        if (isCleanerCommitPending) {
            // an earlier run changed the entries in memory and could not commit them
            if (!commitIndex(false)) {
                return;
            }
            isCleanerCommitPending = false;
        }
        final ReplicationWorker w = worker();
        if (!isDeleteListsLoaded) {
            // what the cleaner of an earlier primary, this node's included, took out of the index and
            // had not deleted when it stopped
            loadDeleteLists(w);
            isDeleteListsLoaded = true;
        }
        final List<io.questdb.replication.codec.CheckpointHistory.Checkpoint> checkpoints = config.isCleanerCheckpointSource()
                ? cleaner.loadKeptCheckpoints(w)
                : List.of();
        // what earlier runs could not delete goes first: no index names those objects any more, so no
        // later plan would find them
        final List<String> keys = new ArrayList<>(pendingDeletes);
        pendingDeletes.clear();
        boolean isIndexChanged = false;
        try {
            if (!checkpoints.isEmpty()) {
                for (TableUploader u : uploaders.values()) {
                    synchronized (u) {
                        if (u.isDropCommitted() || u.hasPending()) {
                            continue;
                        }
                        final long cutoff = WalCleaner.getCutoff(checkpoints, u.getEntry());
                        if (cutoff <= 0) {
                            continue;
                        }
                        final WalCleaner.TablePlan plan = cleaner.planTable(u.getEntry(), cutoff, w);
                        if (plan != null) {
                            u.getEntry().setFirstTxn(plan.getNewFirstTxn());
                            keys.addAll(plan.getKeys());
                            isIndexChanged = true;
                            LOG.info().$("WAL cleaner frees table history [table=").$(u.getToken()).$(", newFirstTxn=")
                                    .$(plan.getNewFirstTxn()).$(", objects=").$(plan.getKeys().size()).I$();
                        }
                    }
                }
            }
            final long nowMicros = engine.getConfiguration().getMicrosecondClock().getTicks();
            final long cooloffMicros = config.getCleanerDroppedTableCooloff() * 1000;
            for (Map.Entry<String, IndexTable> e : retainedEntries.entrySet()) {
                final IndexTable t = e.getValue();
                if (t.isDropped() && nowMicros - t.getDroppedAt() >= cooloffMicros) {
                    keys.addAll(cleaner.planDroppedTable(t));
                    retainedEntries.remove(e.getKey());
                    isIndexChanged = true;
                }
            }
            for (Map.Entry<String, TableUploader> e : uploaders.entrySet()) {
                final TableUploader u = e.getValue();
                if (u.isDropCommitted() && nowMicros - u.getEntry().getDroppedAt() >= cooloffMicros) {
                    keys.addAll(cleaner.planDroppedTable(u.getEntry()));
                    uploaders.remove(e.getKey());
                    isIndexChanged = true;
                }
            }
            // the index stops naming the objects before they go
            if (isIndexChanged && !commitIndex(false)) {
                pendingDeletes.addAll(keys);
                isCleanerCommitPending = true;
                return;
            }
        } catch (Throwable th) {
            // a failed listing or commit must not lose what was planned: the entries changed in memory
            // reach the index with the next commit, after which no plan finds these objects again
            pendingDeletes.addAll(keys);
            isCleanerCommitPending |= isIndexChanged;
            throw th;
        }
        if (!keys.isEmpty()) {
            try {
                // no index names these objects now; the list names them until they are gone, so a stop
                // that cuts the deletes short leaves them to the next primary instead of the store for good
                storeDeleteList(w, keys);
            } catch (Throwable th) {
                pendingDeletes.addAll(keys);
                throw th;
            }
        }
        deleteObjects(keys);
        if (isRunning) {
            dropDeleteLists(pendingDeletes.isEmpty());
        }
    }

    /**
     * Deletes the delete lists of other instances, which the list of this one covers, and this
     * instance's own once it has nothing left to delete.
     */
    private void dropDeleteLists(boolean isOwnDone) {
        for (int i = foreignDeleteLists.size() - 1; i >= 0; i--) {
            store.delete(foreignDeleteLists.get(i));
            foreignDeleteLists.remove(i);
        }
        if (isOwnDone && isDeleteListStored) {
            store.delete(StoreKeys.deleteList(instanceId));
            isDeleteListStored = false;
        }
    }

    /**
     * Adds the objects that the delete lists in the store name to the pending deletes. A list names
     * only objects that an accepted index stopped naming, and object keys are never reused, so every
     * one of them can go.
     */
    private void loadDeleteLists(ReplicationWorker w) {
        final List<String> lists = new ArrayList<>();
        store.list(StoreKeys.DELETES_PREFIX, null, (key, size) -> {
            lists.add(key);
            return true;
        });
        final String own = StoreKeys.deleteList(instanceId);
        final io.questdb.replication.codec.NativeBuffer buf = w.getBuffer();
        for (int i = 0, n = lists.size(); i < n; i++) {
            final String key = lists.get(i);
            try {
                if (!w.getIo().get(key, buf)) {
                    continue;
                }
            } catch (ReplicationException e) {
                LOG.error().$("ignoring an unreadable delete list [key=").$safe(key).$(", error=").$safe(e.getMessage()).I$();
                continue;
            }
            final byte[] text = new byte[(int) buf.size()];
            io.questdb.std.Unsafe.copyMemory(null, buf.ptr(), text, io.questdb.std.Unsafe.BYTE_OFFSET, text.length);
            int count = 0;
            for (String object : new String(text, StandardCharsets.UTF_8).split("\n")) {
                // the cleaner deletes table objects only, whatever a list says
                if (object.startsWith(StoreKeys.TABLES_PREFIX)) {
                    pendingDeletes.add(object);
                    count++;
                }
            }
            if (key.equals(own)) {
                isDeleteListStored = true;
            } else {
                foreignDeleteLists.add(key);
            }
            LOG.info().$("WAL cleaner resumes the deletes of an earlier run [list=").$safe(key).$(", objects=").$(count).I$();
        }
    }

    private void storeDeleteList(ReplicationWorker w, List<String> keys) {
        final byte[] text = String.join("\n", keys).getBytes(StandardCharsets.UTF_8);
        final io.questdb.replication.codec.NativeBuffer buf = w.getBuffer();
        buf.clear();
        buf.putBytes(text, 0, text.length);
        w.getIo().put(StoreKeys.deleteList(instanceId), buf, false);
        isDeleteListStored = true;
    }

    private void deleteObjects(List<String> keys) {
        if (keys.isEmpty()) {
            return;
        }
        int rps = config.getCleanerMaxRequestsPerSecond();
        if (rps < 0) {
            rps = store.getDefaultCleanerMaxRequestsPerSecond();
        }
        final int concurrency = Math.max(1, config.getCleanerDeleteConcurrency());
        final long startNanos = nanoTime();
        int deleted = 0;
        int next = 0;
        for (int n = keys.size(); next < n && isRunning; next += concurrency) {
            final int i = next;
            final List<Future<?>> futures = new ArrayList<>();
            for (int j = i; j < Math.min(n, i + concurrency); j++) {
                final String key = keys.get(j);
                futures.add(executor.submit(() -> store.delete(key)));
            }
            for (int j = 0, m = futures.size(); j < m; j++) {
                try {
                    futures.get(j).get();
                    deleted++;
                } catch (Exception e) {
                    pendingDeletes.add(keys.get(i + j));
                    LOG.error().$("could not delete an object, the next run retries [key=").$safe(keys.get(i + j))
                            .$(", error=").$(e.getCause() != null ? e.getCause() : e).I$();
                }
            }
            if (rps > 0) {
                final long dueNanos = startNanos + TimeUnit.SECONDS.toNanos(Math.min(keys.size(), i + concurrency)) / rps;
                final long sleepNanos = dueNanos - nanoTime();
                if (sleepNanos > 0) {
                    sleepQuietly(TimeUnit.NANOSECONDS.toMillis(sleepNanos) + 1);
                }
            }
        }
        // a stop cut the run short: the rest waits for the next one
        for (int n = keys.size(); next < n; next++) {
            pendingDeletes.add(keys.get(next));
        }
        LOG.info().$("WAL cleaner deleted objects [count=").$(deleted).$(", requested=").$(keys.size())
                .$(", left=").$(pendingDeletes.size()).I$();
    }

    private void uploadCheckpointHistory() {
        final ReplicationWorker w = worker();
        final String key = StoreKeys.checkpointHistory(instanceId);
        if (checkpointHistory == null) {
            if (w.getIo().get(key, w.getBuffer())) {
                final byte[] text = new byte[(int) w.getBuffer().size()];
                io.questdb.std.Unsafe.copyMemory(null, w.getBuffer().ptr(), text, io.questdb.std.Unsafe.BYTE_OFFSET, text.length);
                checkpointHistory = io.questdb.replication.codec.CheckpointHistory.decode(text, 0, text.length);
            } else {
                checkpointHistory = new io.questdb.replication.codec.CheckpointHistory();
            }
        }
        final int queued = pendingCheckpoints.size();
        for (int i = 0; i < queued; i++) {
            final io.questdb.replication.codec.CheckpointHistory.Checkpoint checkpoint = pendingCheckpoints.peek();
            final List<io.questdb.replication.codec.CheckpointHistory.Checkpoint> recorded = checkpointHistory.getCheckpoints();
            // a put that failed leaves the checkpoint in the history: the retry must not record it twice,
            // or the copies would pass for the distinct checkpoints the cleaner waits for
            if (recorded.isEmpty() || recorded.get(recorded.size() - 1) != checkpoint) {
                checkpointHistory.add(checkpoint);
                checkpointHistory.keepLatest(config.getCheckpointHistoryKeepCount());
            }
            final byte[] text = checkpointHistory.encode();
            w.getBuffer().clear();
            w.getBuffer().putBytes(text, 0, text.length);
            w.getIo().put(key, w.getBuffer(), false);
            pendingCheckpoints.poll();
            LOG.info().$("recorded a checkpoint in the replication history [instance=").$(instanceId)
                    .$(", checkpoints=").$(checkpointHistory.getCheckpoints().size()).I$();
        }
    }

    // Names the history a released checkpoint holds. Only a restart converts a table, and a checkpoint does
    // not outlive one, so the log on disk is still the one of the checkpoint; 0 when it is gone or unreadable.
    private long checkpointedCreateTimestamp(TxnLogReader reader, CharSequence dirName) {
        try {
            return reader.of(engine.getConfiguration().getDbRoot(), dirName).getCreateTimestamp();
        } catch (CairoException e) {
            LOG.info().$("could not read which history of a table the checkpoint holds, the cleaner keeps all of it [dirName=")
                    .$safe(dirName).$(", error=").$safe(e.getFlyweightMessage()).I$();
            return 0;
        }
    }

    private void recordCheckpoint(long timestampMicros, io.questdb.std.CharSequenceLongHashMap tableDirNamesToSeqTxn) {
        final io.questdb.replication.codec.CheckpointHistory.Checkpoint c = new io.questdb.replication.codec.CheckpointHistory.Checkpoint(timestampMicros);
        final ObjList<CharSequence> keys = tableDirNamesToSeqTxn.keys();
        // the thread that releases the checkpoint has no worker context
        try (TxnLogReader reader = new TxnLogReader(engine.getConfiguration().getFilesFacade())) {
            for (int i = 0, n = keys.size(); i < n; i++) {
                final CharSequence dir = keys.getQuick(i);
                final long seqTxn = tableDirNamesToSeqTxn.get(dir);
                if (seqTxn != io.questdb.std.Numbers.LONG_NULL && seqTxn >= 0) {
                    c.addTable(dir.toString(), checkpointedCreateTimestamp(reader, dir), seqTxn);
                }
            }
        }
        pendingCheckpoints.add(c);
        nextCheckpointUploadNanos = 0;
        wake();
    }

    private void run() {
        try {
            if (isPrimary) {
                primaryMain();
            } else {
                replicaMain();
            }
        } catch (Throwable th) {
            LOG.critical().$("replication coordinator failed [error=").$(th).I$();
            status = "failed: " + th.getMessage();
            if (isPrimary) {
                // without its coordinator a primary uploads nothing and renews nothing: it must not go on
                // acknowledging writes
                fence(th instanceof ReplicationException ? th.getMessage() : "replication coordinator failed: " + th.getMessage());
            }
        } finally {
            // nobody is left to upload: the lease keeper must not hold the lease for this node
            isLeaseKeeperStopped = true;
            releaseWorkerOfThisThread();
            Path.clearThreadLocals();
            releaseUse();
        }
    }

    private void wake() {
        lock.lock();
        try {
            wakeUp.signalAll();
        } finally {
            lock.unlock();
        }
    }

    // what replaying an index came to
    private enum CatchUpResult {
        /**
         * This node holds everything the index names.
         */
        COMPLETE,
        /**
         * A table cannot follow the store: its history differs, or the store lacks what it needs.
         */
        IMPOSSIBLE,
        /**
         * A table is still behind the index, or the service is stopping. Worth another attempt with a
         * fresh index.
         */
        INCOMPLETE
    }
}
