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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.DefaultWalDirectoryPolicy;
import io.questdb.cairo.wal.WalDirectoryPolicy;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.std.FilesFacade;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Keeps the WAL purge job away from what replication still needs.
 * <p>
 * On a primary, every WAL segment and sequencer directory of a replicated table gets an
 * {@value #UPLOAD_PENDING_MARKER} file when it is created; the purge job keeps a directory with the
 * marker, and the uploader removes it once the object store holds everything in it. The marker is a
 * file so that it survives a restart. Sequencer parts whose transactions are not uploaded yet are
 * pinned through {@link Pins}.
 * <p>
 * On a replica, the newest downloaded segment of each WAL is pinned through
 * {@link ReplicaSegmentPins}: the primary may still append to it.
 * <p>
 * Live views and system tables are node-local and never pinned; under an empty system table prefix no
 * table is a system table.
 */
public class ReplicationWalDirectoryPolicy implements WalDirectoryPolicy, QuietCloseable {
    /**
     * Marks, next to {@value #UPLOAD_PENDING_MARKER}, the sequencer directory of a table that held data
     * before its first replicated transaction: one that existed before replication, or that was
     * converted from a non-WAL table. The object store cannot build such a table, so it gets no create
     * manifest, and a replica needs a checkpoint copy of it.
     */
    public static final String PREEXISTING_MARKER = "upload.preexisting";
    public static final String UPLOAD_PENDING_MARKER = "upload.pending";
    private final FilesFacade ff;
    private final Path markerPath = new Path();
    private final @Nullable Pins primaryPins;
    private final @Nullable ReplicaSegmentPins replicaPins;
    private final String systemTablePrefix;
    // guarded by markerPath
    private boolean isClosed;

    /**
     * @param systemTablePrefix the engine's {@code cairo.system.table.prefix}, which tells node-local
     *                          system tables from replicated ones
     */
    public ReplicationWalDirectoryPolicy(
            @NotNull FilesFacade ff,
            @NotNull CharSequence systemTablePrefix,
            @Nullable Pins primaryPins,
            @Nullable ReplicaSegmentPins replicaPins
    ) {
        this.ff = ff;
        this.systemTablePrefix = systemTablePrefix.toString();
        this.primaryPins = primaryPins;
        this.replicaPins = replicaPins;
    }

    /**
     * Whether the token is one of the node's own system tables, which replication leaves alone. An empty
     * prefix makes none: every name starts with it, so every token reads as a system table.
     */
    public static boolean isNodeLocalSystemTable(@NotNull TableToken token, @NotNull CharSequence systemTablePrefix) {
        return token.isSystem() && systemTablePrefix.length() > 0;
    }

    public static boolean isReplicated(@NotNull TableToken token, @NotNull CharSequence systemTablePrefix) {
        // views and materialized views are not uploaded: marking their WAL as pending would keep the
        // purge job off it for good
        return token.isWal() && !token.isLiveView() && !token.isView() && !token.isMatView()
                && !isNodeLocalSystemTable(token, systemTablePrefix);
    }

    /**
     * Frees the marker path. The engine outlives the replication service and still consults the policy
     * while it shuts down (a pooled WAL writer rolls back an empty segment, the purge job asks about a
     * directory): the policy keeps answering, and frees the path again after each such call, because a
     * closed {@link Path} allocates anew when used.
     */
    @Override
    public void close() {
        synchronized (markerPath) {
            isClosed = true;
            markerPath.close();
        }
    }

    @Override
    public void initDirectory(Path dirPath) {
        // without a token we cannot tell a node-local table: no marker
    }

    /**
     * Creates the marker of a new directory of a replicated table. A directory left without it would be
     * open to the purge job before its upload, so a failed creation fails the directory's creator.
     */
    @Override
    public void initDirectory(Path dirPath, TableToken tableToken) {
        if (primaryPins == null || tableToken == null || !isReplicated(tableToken)) {
            return;
        }
        synchronized (markerPath) {
            try {
                if (isSequencerOfConvertedTable(dirPath)) {
                    // before the pending marker: whoever finds that one alone takes the table for a new one
                    createMarker(dirPath, PREEXISTING_MARKER);
                }
                createMarker(dirPath, UPLOAD_PENDING_MARKER);
            } finally {
                releaseMarkerPath();
            }
        }
    }

    @Override
    public boolean isInUse(Path path) {
        if (primaryPins != null) {
            synchronized (markerPath) {
                try {
                    return ff.exists(markerOf(path));
                } finally {
                    releaseMarkerPath();
                }
            }
        }
        if (replicaPins != null) {
            return isReplicaSegmentPinned(path);
        }
        return false;
    }

    public boolean isReplicated(@NotNull TableToken token) {
        return isReplicated(token, systemTablePrefix);
    }

    @Override
    public boolean isSeqPartInUse(Path seqDirPath, long partId) {
        if (primaryPins == null) {
            return false;
        }
        final String tableDir = parentName(seqDirPath);
        return tableDir != null && primaryPins.isSeqPartPinned(tableDir, partId);
    }

    /**
     * Marks the sequencer directory of a table that existed before replication; see
     * {@link #PREEXISTING_MARKER}.
     */
    public void markPreexisting(Path seqDirPath) {
        if (primaryPins == null) {
            return;
        }
        synchronized (markerPath) {
            try {
                createMarker(seqDirPath, PREEXISTING_MARKER);
            } finally {
                releaseMarkerPath();
            }
        }
    }

    /**
     * Removes the marker of a directory, once the object store holds all of it.
     */
    public void removeMarker(Path dirPath) {
        if (primaryPins == null) {
            return;
        }
        synchronized (markerPath) {
            try {
                ff.removeQuiet(markerOf(dirPath));
            } finally {
                releaseMarkerPath();
            }
        }
    }

    @Override
    public void rollbackDirectory(Path path) {
        // a segment closed without a single event record holds nothing to upload
        removeMarker(path);
    }

    @Override
    public boolean truncateFilesOnClose() {
        return DefaultWalDirectoryPolicy.INSTANCE.truncateFilesOnClose();
    }

    // name of the directory that holds <path>, e.g. "t~3" for <root>/t~3/txn_seq
    private static @Nullable String parentName(Utf8Sequence path) {
        final String s = path.toString();
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == '/') {
            end--;
        }
        final int last = s.lastIndexOf('/', end - 1);
        if (last < 1) {
            return null;
        }
        final int prev = s.lastIndexOf('/', last - 1);
        return s.substring(prev + 1, last);
    }

    // <root>/<tableDir>/wal<N>/<segment>
    private boolean isReplicaSegmentPinned(Utf8Sequence path) {
        final String s = path.toString();
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == '/') {
            end--;
        }
        final int segSlash = s.lastIndexOf('/', end - 1);
        if (segSlash < 1) {
            return false;
        }
        final int walSlash = s.lastIndexOf('/', segSlash - 1);
        if (walSlash < 1) {
            return false;
        }
        final int dirSlash = s.lastIndexOf('/', walSlash - 1);
        final String walName = s.substring(walSlash + 1, segSlash);
        if (!walName.startsWith(WalUtils.WAL_NAME_BASE)) {
            return false;
        }
        try {
            final int walId = Integer.parseInt(walName.substring(WalUtils.WAL_NAME_BASE.length()));
            final int segmentId = Integer.parseInt(s.substring(segSlash + 1, end));
            final String tableDir = s.substring(dirSlash + 1, walSlash);
            return replicaPins.isPinned(tableDir, walId, segmentId, System.currentTimeMillis());
        } catch (NumberFormatException e) {
            return false;
        }
    }

    // the caller holds the lock of markerPath
    private void createMarker(Path dirPath, String marker) {
        final long fd = ff.openRW(fileOf(dirPath, marker), 0);
        if (fd < 0) {
            throw CairoException.critical(ff.errno()).put("could not create upload marker [path=").put(markerPath).put(']');
        }
        ff.close(fd);
    }

    // a file of a directory, in markerPath; the caller holds its lock
    private LPSZ fileOf(Path dirPath, String name) {
        markerPath.of(dirPath);
        if (markerPath.size() > 0 && markerPath.byteAt(markerPath.size() - 1) != '/') {
            markerPath.slash();
        }
        return markerPath.put(name).$();
    }

    /**
     * True for the new sequencer directory of a table that a start is converting from non-WAL: the
     * converter registers the table with a sequencer while the table's {@code _convert} file is still
     * there. The table keeps the rows it held, which no transaction of the new sequencer carries. The
     * caller holds the lock of markerPath.
     */
    private boolean isSequencerOfConvertedTable(Path dirPath) {
        int end = dirPath.size();
        while (end > 0 && dirPath.byteAt(end - 1) == '/') {
            end--;
        }
        final int nameLen = WalUtils.SEQ_DIR.length();
        if (end <= nameLen || dirPath.byteAt(end - nameLen - 1) != '/') {
            return false;
        }
        for (int i = 0; i < nameLen; i++) {
            if (dirPath.byteAt(end - nameLen + i) != WalUtils.SEQ_DIR.charAt(i)) {
                return false;
            }
        }
        markerPath.of(dirPath).trimTo(end - nameLen).put(WalUtils.CONVERT_FILE_NAME);
        return ff.exists(markerPath.$());
    }

    // the marker file of a directory, in markerPath; the caller holds its lock
    private LPSZ markerOf(Path dirPath) {
        return fileOf(dirPath, UPLOAD_PENDING_MARKER);
    }

    private void releaseMarkerPath() {
        if (isClosed) {
            markerPath.close();
        }
    }

    /**
     * Which sequencer parts the primary's uploader still needs.
     */
    public interface Pins {
        boolean isSeqPartPinned(@NotNull String tableDir, long partId);
    }
}
