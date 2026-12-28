package io.questdb.test.cutlass.http.processors;

import io.questdb.cutlass.Services;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpChunkedResponse;
import io.questdb.cutlass.http.HttpRequestHandler;
import io.questdb.cutlass.http.HttpRequestHandlerFactory;
import io.questdb.cutlass.http.HttpResponseHeader;
import io.questdb.cutlass.http.HttpServer;
import io.questdb.cutlass.http.processors.LifecycleProcessor;
import io.questdb.lifecycle.LifecycleSnapshot;
import io.questdb.lifecycle.ProgressEvent;
import io.questdb.lifecycle.RestoreProgress;
import io.questdb.lifecycle.State;
import io.questdb.mp.WorkerPool;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.NoSpaceLeftInResponseBufferException;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.std.IntList;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cutlass.http.HttpServerConfigurationBuilder;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class LifecycleProcessorTest extends AbstractTest {

    @Test
    public void testEmptyComponentsArray() throws Exception {
        LifecycleSnapshot snap = new LifecycleSnapshot(1000L, new ObjList<>());
        String body = captureResponseBody(snap);
        Assert.assertEquals("{\"capturedAtMicros\":1000,\"components\":[]}", body);
    }

    @Test
    public void testHardDepsArrayShape() throws Exception {
        ObjList<LifecycleSnapshot.ComponentSnapshot> components = new ObjList<>();
        ObjList<String> hardDeps = new ObjList<>();
        hardDeps.add("factory-provider");
        hardDeps.add("backup-restore");
        components.add(new LifecycleSnapshot.ComponentSnapshot("engine", State.READY, 100L, null, hardDeps, new ObjList<>()));
        LifecycleSnapshot snap = new LifecycleSnapshot(1000L, components);
        String body = captureResponseBody(snap);
        Assert.assertTrue("body must contain hardRequiredDependencies factory-provider + backup-restore",
                body.contains("\"hardRequiredDependencies\":[\"factory-provider\",\"backup-restore\"]"));
    }

    @Test
    public void testMultipleComponentsHaveCommaSeparator() throws Exception {
        ObjList<LifecycleSnapshot.ComponentSnapshot> components = new ObjList<>();
        components.add(new LifecycleSnapshot.ComponentSnapshot("min-http", State.READY, 100L, null, new ObjList<>(), new ObjList<>()));
        components.add(new LifecycleSnapshot.ComponentSnapshot("engine", State.READY, 200L, null, listOf("backup-restore"), new ObjList<>()));
        LifecycleSnapshot snap = new LifecycleSnapshot(1000L, components);
        String body = captureResponseBody(snap);
        int firstCompEnd = body.indexOf("},");
        int secondCompStart = body.indexOf("{\"name\":\"engine\"");
        Assert.assertTrue(firstCompEnd > 0 && secondCompStart > firstCompEnd);
        Assert.assertFalse("no trailing comma before ]}", body.contains(",]"));
    }

    @Test
    public void testSingleComponentWithNullProgress() throws Exception {
        ObjList<LifecycleSnapshot.ComponentSnapshot> components = new ObjList<>();
        components.add(new LifecycleSnapshot.ComponentSnapshot("min-http", State.READY, 500L, null, listOf("factory-provider"), new ObjList<>()));
        LifecycleSnapshot snap = new LifecycleSnapshot(1000L, components);
        String body = captureResponseBody(snap);
        Assert.assertTrue("body must contain latestProgress:null literal", body.contains("\"latestProgress\":null"));
        Assert.assertTrue("body must contain min-http name", body.contains("\"name\":\"min-http\""));
        Assert.assertTrue("body must contain state READY (uppercase)", body.contains("\"state\":\"READY\""));
        Assert.assertTrue("body must contain lastTransitionMicros 500", body.contains("\"lastTransitionMicros\":500"));
        Assert.assertTrue("body must contain hardRequiredDependencies factory-provider",
                body.contains("\"hardRequiredDependencies\":[\"factory-provider\"]"));
    }

    @Test
    public void testSingleComponentWithRestoreProgress() throws Exception {
        ObjList<LifecycleSnapshot.ComponentSnapshot> components = new ObjList<>();
        components.add(new LifecycleSnapshot.ComponentSnapshot("backup-restore", State.STARTING, 600L,
                new RestoreProgress(3, 7, 0L, 0L), listOf("factory-provider"), new ObjList<>()));
        LifecycleSnapshot snap = new LifecycleSnapshot(1000L, components);
        String body = captureResponseBody(snap);
        Assert.assertTrue("body must contain restore progress payload",
                body.contains("\"latestProgress\":{\"type\":\"restore\",\"tablesDone\":3,\"tablesTotal\":7,\"bytesDone\":0,\"bytesTotal\":0}"));
    }

    @Test
    public void testResumableSerializationAcrossBufferOverflow() throws Exception {
        // Build a snapshot whose full JSON (~700 bytes) far exceeds the 200-byte bounded buffer,
        // so the resumable serializer must overflow and flush several times to emit it all.
        ObjList<LifecycleSnapshot.ComponentSnapshot> components = new ObjList<>();
        for (int i = 0; i < 5; i++) {
            components.add(new LifecycleSnapshot.ComponentSnapshot(
                    "comp" + i, State.READY, 100L + i, null, listOf("factory-provider"), new ObjList<>()));
        }
        LifecycleSnapshot snap = new LifecycleSnapshot(1000L, components);

        // Canonical full body via the non-resumable writer.
        StringBuilder full = new StringBuilder();
        LifecycleProcessor.writeSnapshot(new FakeHttpChunkedResponse(full), snap);

        // Resumable writer through a small bounded buffer that forces overflow/flush cycles.
        BoundedFakeHttpChunkedResponse bounded = new BoundedFakeHttpChunkedResponse(200);
        LifecycleProcessor.writeSnapshotResumable(bounded, snap);

        Assert.assertEquals(
                "resumable output across overflow boundaries must equal the full snapshot",
                full.toString(), bounded.flushed.toString());
        Assert.assertTrue(
                "the bounded buffer must have forced at least one mid-write flush; partialFlushes="
                        + bounded.partialFlushes,
                bounded.partialFlushes > 0);
    }

    @Test
    public void testPeerDisconnectsWhileResponseIsParked() throws Exception {
        // A short write parks the response in the middle of a chunk, and the peer goes away while the
        // server sends the rest of that chunk. The server must have sent only bytes of the correct
        // response, drop the connection without leaking, and serve the next connection.
        final ResponseShape shape = severalChunksShape();
        assertWithServer(shape, Integer.MAX_VALUE, true, (port, nf) -> {
            final Response reference;
            try (Socket socket = connect(port)) {
                reference = request(socket, new ResponseReader(socket));
            }
            assertResponse(shape.name(), shape, true, reference);
            Assert.assertTrue(shape.name() + " must have at least 3 chunks", reference.chunks().size() >= 3);

            // Cut the second chunk in the middle of its data, then lose the peer halfway through the rest.
            final int chunkStart = reference.chunkOffsets().getQuick(1);
            final int chunkEnd = chunkStart + reference.chunks().getQuick(1).length();
            final int cutOffset = (chunkStart + chunkEnd) / 2;
            final int disconnectOffset = (cutOffset + chunkEnd) / 2;
            nf.cutNextResponse(cutOffset, disconnectOffset);
            try (Socket socket = connect(port)) {
                sendRequest(socket);
                Assert.assertEquals(
                        "bytes sent before the peer disconnected",
                        reference.raw().substring(0, disconnectOffset),
                        new ResponseReader(socket).readToEndOfStream()
                );
            }
            Assert.assertTrue(nf.isCutDone());
            Assert.assertTrue(nf.isPeerGone());

            nf.cutNextResponse(-1, -1);
            try (Socket socket = connect(port)) {
                Assert.assertEquals(reference.raw(), request(socket, new ResponseReader(socket)).raw());
            }
        });
    }

    @Test
    public void testResponseIntactWhenEveryWriteIsShort() throws Exception {
        // The response is about five times the default http.min.send.buffer.size of 1024 bytes.
        // Each socket write sends at most fragmentSize bytes and then parks the response, so the
        // response resumes many times inside the header, every chunk and the end-of-stream marker.
        final ResponseShape shape = manyComponentsShape();
        for (int fragmentSize : new int[]{1, 2, 7, 64, 300, 1_000, 1_024}) {
            for (boolean keepAlive : new boolean[]{true, false}) {
                final String context = "fragmentSize=" + fragmentSize + ", keepAlive=" + keepAlive;
                assertWithServer(shape, fragmentSize, keepAlive, (port, nf) -> {
                    try (Socket socket = connect(port)) {
                        final ResponseReader reader = new ResponseReader(socket);
                        final Response response = request(socket, reader);
                        assertResponse(context, shape, keepAlive, response);
                        shape.assertChunks(response.chunks());
                        if (keepAlive) {
                            // stray bytes after the first response would corrupt the second one
                            assertResponse(context, shape, true, request(socket, reader));
                        } else {
                            reader.assertEndOfStream();
                        }
                    }
                });
            }
        }
    }

    @Test
    public void testShortWriteAtEveryOffsetConnectionClose() throws Exception {
        // With keep-alive off, the server closes the connection after each response. One write
        // of each response is cut short at an offset that walks the whole response, header and
        // end-of-stream marker included. The client must receive exactly the response the server
        // sends without a short write, followed by the end of the stream.
        final ObjList<ResponseShape> shapes = responseShapes();
        for (int i = 0, n = shapes.size(); i < n; i++) {
            final ResponseShape shape = shapes.getQuick(i);
            assertWithServer(shape, Integer.MAX_VALUE, false, (port, nf) -> {
                final Response reference;
                try (Socket socket = connect(port)) {
                    final ResponseReader reader = new ResponseReader(socket);
                    reference = request(socket, reader);
                    reader.assertEndOfStream();
                }
                assertResponse(shape.name(), shape, false, reference);
                shape.assertChunks(reference.chunks());

                final int length = reference.raw().length();
                for (int offset = 0; offset < length; offset++) {
                    final String context = shape.name() + ", short write at offset " + offset + " of " + length;
                    nf.cutNextResponse(offset, -1);
                    try (Socket socket = connect(port)) {
                        final ResponseReader reader = new ResponseReader(socket);
                        final Response response = request(socket, reader);
                        Assert.assertTrue(context, nf.isCutDone());
                        assertResponse(context, shape, false, response);
                        Assert.assertEquals(context, reference.raw(), response.raw());
                        reader.assertEndOfStream();
                    }
                }
            });
        }
    }

    @Test
    public void testShortWriteAtEveryOffsetKeepAlive() throws Exception {
        // One write of each response is cut short at an offset that walks the whole response, header
        // and end-of-stream marker included, and the server resumes the response once the socket is
        // writable. All requests share one connection, so stray bytes after a response would corrupt
        // the next one.
        final ObjList<ResponseShape> shapes = responseShapes();
        for (int i = 0, n = shapes.size(); i < n; i++) {
            final ResponseShape shape = shapes.getQuick(i);
            assertWithServer(shape, Integer.MAX_VALUE, true, (port, nf) -> {
                try (Socket socket = connect(port)) {
                    final ResponseReader reader = new ResponseReader(socket);
                    final Response reference = request(socket, reader);
                    assertResponse(shape.name(), shape, true, reference);
                    shape.assertChunks(reference.chunks());

                    final int length = reference.raw().length();
                    for (int offset = 0; offset < length; offset++) {
                        final String context = shape.name() + ", short write at offset " + offset + " of " + length;
                        nf.cutNextResponse(offset, -1);
                        final Response response = request(socket, reader);
                        Assert.assertTrue(context, nf.isCutDone());
                        assertResponse(context, shape, true, response);
                        Assert.assertEquals(context, reference.raw(), response.raw());
                    }

                    nf.cutNextResponse(-1, -1);
                    Assert.assertEquals(shape.name(), reference.raw(), request(socket, reader).raw());
                }
            });
        }
    }

    @Test
    public void testStateNameUppercase() throws Exception {
        ObjList<LifecycleSnapshot.ComponentSnapshot> components = new ObjList<>();
        components.add(new LifecycleSnapshot.ComponentSnapshot("min-http", State.READY, 100L, null, new ObjList<>(), new ObjList<>()));
        LifecycleSnapshot snap = new LifecycleSnapshot(2000L, components);
        String body = captureResponseBody(snap);
        Assert.assertTrue("state must be uppercase READY", body.contains("\"state\":\"READY\""));
    }

    @Test
    public void testTerminalFlushParkResumesAndNeverStrands() throws Exception {
        // A slow reader can park the terminal sendChunk(true) with PeerIsSlowToReadException. The
        // terminal chunk is then already framed and queued in the response buffer; resumeSend drains
        // it via resumeResponseSend() and re-enters the serializer, which must finalize the state
        // without issuing sendChunk(true) a second time (that would send a second end-of-stream marker).
        ObjList<LifecycleSnapshot.ComponentSnapshot> components = new ObjList<>();
        components.add(new LifecycleSnapshot.ComponentSnapshot("min-http", State.READY, 100L, null, listOf("factory-provider"), new ObjList<>()));
        LifecycleSnapshot snap = new LifecycleSnapshot(1000L, components);

        // Canonical full body via the non-resumable writer.
        StringBuilder full = new StringBuilder();
        LifecycleProcessor.writeSnapshot(new FakeHttpChunkedResponse(full), snap);

        // A buffer large enough to hold the whole body in one pass, so the only sendChunk is the
        // terminal one -- isolating the slow-reader park to the final flush.
        BoundedFakeHttpChunkedResponse bounded = new BoundedFakeHttpChunkedResponse(4096);
        bounded.throwOnceOnTerminal = true;

        // Caller-held state shared across the park and the resume (a fresh-state-per-call writer cannot
        // model this).
        LifecycleProcessor.LifecycleState state = LifecycleProcessor.LifecycleState.newTestState(snap);

        // First drive: the terminal flush parks. The state must stay resumable -- snapshot non-null --
        // so the framework's resumeSend can re-enter and finish.
        try {
            LifecycleProcessor.writeSnapshotResumable(bounded, state);
            Assert.fail("the terminal flush must park with PeerIsSlowToReadException");
        } catch (PeerIsSlowToReadException expected) {
            // The framework parks the connection here and calls resumeSend later.
        }
        Assert.assertTrue(
                "snapshot must remain non-null through the slow-reader park so resumeSend re-enters",
                state.hasSnapshot());
        Assert.assertTrue("the terminal chunk has been issued and is queued", state.isTerminalFlushed());
        Assert.assertEquals("no terminal flush has completed yet", 0, bounded.terminalFlushes);

        // Resume: the reader has drained, resumeResponseSend() sends the queued terminal chunk and the
        // serializer finalizes the state without sending anything more.
        bounded.resumeSend();
        LifecycleProcessor.writeSnapshotResumable(bounded, state);
        Assert.assertEquals(
                "the resumed terminal flush must emit the full snapshot body",
                full.toString(), bounded.flushed.toString());
        Assert.assertEquals("the terminal chunk must be sent exactly once", 1, bounded.terminalFlushes);
        Assert.assertFalse("snapshot must be nulled once the response is complete", state.hasSnapshot());
    }

    private static void assertResponse(String context, ResponseShape shape, boolean keepAlive, Response response) {
        Assert.assertEquals(context, "HTTP/1.1 200 OK", response.statusLine());
        final StringBuilder headers = new StringBuilder();
        for (int i = 0, n = response.headers().size(); i < n; i++) {
            final String header = response.headers().getQuick(i);
            if (!header.startsWith("Date: ")) {
                headers.append(header).append('\n');
            }
        }
        Assert.assertEquals(
                context,
                "Server: questDB/1.0\n"
                        + "Transfer-Encoding: chunked\n"
                        + "Content-Type: application/json; charset=utf-8\n"
                        + (keepAlive ? "" : "Connection: close\n"),
                headers.toString()
        );
        Assert.assertEquals(context, shape.json(), response.body());
    }

    private static void assertWithServer(
            ResponseShape shape,
            int forceSendFragmentationChunkSize,
            boolean keepAlive,
            ServerCode code
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ShortWriteFacade nf = new ShortWriteFacade();
            final DefaultHttpServerConfiguration httpConfiguration = new HttpServerConfigurationBuilder()
                    .withBaseDir(root)
                    .withNetwork(nf)
                    .withPort(0)
                    .withWorkerCount(1)
                    .withSendBufferSize(shape.sendBufferSize())
                    .withForceSendFragmentationChunkSize(forceSendFragmentationChunkSize)
                    .withServerKeepAlive(keepAlive)
                    .build(new DefaultTestCairoConfiguration(root));
            try (
                    WorkerPool workerPool = new TestWorkerPool(httpConfiguration);
                    HttpServer httpServer = Services.INSTANCE.createMinHttpServer(httpConfiguration, workerPool)
            ) {
                Assert.assertNotNull(httpServer);
                httpServer.bind(new HttpRequestHandlerFactory() {
                    @Override
                    public ObjHashSet<String> getUrls() {
                        final ObjHashSet<String> urls = new ObjHashSet<>();
                        urls.add("/lifecycle");
                        return urls;
                    }

                    @Override
                    public HttpRequestHandler newInstance() {
                        return new LifecycleProcessor(httpConfiguration, shape::snapshot);
                    }
                });
                workerPool.start();
                try {
                    code.run(httpServer.getPort(), nf);
                } finally {
                    workerPool.halt();
                }
            }
        });
    }

    private static String captureResponseBody(LifecycleSnapshot snap) throws Exception {
        StringBuilder buf = new StringBuilder();
        LifecycleProcessor.writeSnapshot(new FakeHttpChunkedResponse(buf), snap);
        return buf.toString();
    }

    private static Socket connect(int port) throws IOException {
        final Socket socket = new Socket("127.0.0.1", port);
        // only a corrupted response leaves the client waiting for bytes that never come
        socket.setSoTimeout(10_000);
        return socket;
    }

    // One component that fills the send buffer to one byte short of the two-byte footer, so the
    // footer does not fit, the server flushes the component, and the terminal chunk carries "]}" alone.
    private static ResponseShape footerAloneShape() {
        final int sendBufferSize = 256;
        final int jsonWithoutName = new ShapeBuilder()
                .component("", State.READY, 100, null, "null", listOf(), listOf())
                .jsonLength();
        final String name = "x".repeat(sendBufferSize - 1 - jsonWithoutName);
        return new ShapeBuilder()
                .component(name, State.READY, 100, null, "null", listOf(), listOf())
                .build("footer alone in the terminal chunk", sendBufferSize, chunks -> {
                    Assert.assertEquals(2, chunks.size());
                    Assert.assertEquals(sendBufferSize - 1, chunks.getQuick(0).length());
                    Assert.assertEquals("]}", chunks.getQuick(1));
                });
    }

    private static ObjList<String> listOf(String... items) {
        ObjList<String> list = new ObjList<>();
        for (String s : items) {
            list.add(s);
        }
        return list;
    }

    // About 5 KB of JSON at the default http.min.send.buffer.size of 1024 bytes.
    private static ResponseShape manyComponentsShape() {
        final ShapeBuilder builder = new ShapeBuilder();
        for (int i = 0; i < 32; i++) {
            builder.component(
                    "component-" + i, State.READY, 100 + i, null, "null", listOf("factory-provider"), listOf());
        }
        return builder.build("32 components", 1_024, chunks -> Assert.assertTrue(chunks.size() > 4));
    }

    private static Response request(Socket socket, ResponseReader reader) throws IOException {
        sendRequest(socket);
        return reader.readResponse();
    }

    private static ObjList<ResponseShape> responseShapes() {
        final ObjList<ResponseShape> shapes = new ObjList<>();
        shapes.add(new ShapeBuilder().build("no components", 512, chunks -> {
            Assert.assertEquals(1, chunks.size());
            Assert.assertEquals("{\"capturedAtMicros\":1000,\"components\":[]}", chunks.getQuick(0));
        }));
        shapes.add(severalChunksShape());
        shapes.add(footerAloneShape());
        return shapes;
    }

    private static void sendRequest(Socket socket) throws IOException {
        final OutputStream out = socket.getOutputStream();
        out.write("GET /lifecycle HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        out.flush();
    }

    // Components with every kind of value, in several chunks.
    private static ResponseShape severalChunksShape() {
        return new ShapeBuilder()
                .component("min-http", State.READY, 100, null, "null", listOf("factory-provider"), listOf())
                .component(
                        "backup-restore", State.STARTING, 0, new RestoreProgress(3, 7, 1_024, 4_096),
                        "{\"type\":\"restore\",\"tablesDone\":3,\"tablesTotal\":7,"
                                + "\"bytesDone\":1024,\"bytesTotal\":4096}",
                        listOf("factory-provider"), listOf()
                )
                .component(
                        "engine", State.DEGRADED, 1_700_000_000_000_000L, new ProgressEvent.NoOpProgress(), "null",
                        listOf("factory-provider", "backup-restore"), listOf("min-http")
                )
                .component(
                        "pg-wire", State.FAILED, 400, null, "null",
                        listOf("engine"), listOf("min-http", "backup-restore")
                )
                .component("http", State.STOPPING, 500, null, "null", listOf(), listOf("engine"))
                .component("line-tcp", State.INIT, 600, null, "null", listOf(), listOf())
                .build("several chunks", 512, chunks -> Assert.assertTrue(chunks.size() >= 3));
    }

    private static final class FakeHttpChunkedResponse implements HttpChunkedResponse {
        private final StringBuilder buf;
        private int[] ryuScratch;

        FakeHttpChunkedResponse(StringBuilder buf) {
            this.buf = buf;
        }

        @Override
        public void bookmark() {
        }

        @Override
        public void done() throws PeerDisconnectedException, PeerIsSlowToReadException {
        }

        @Override
        public HttpResponseHeader headers() {
            return null;
        }

        @Override
        public @NotNull FakeHttpChunkedResponse put(byte b) {
            buf.append((char) (b & 0xFF));
            return this;
        }

        @Override
        public @NotNull FakeHttpChunkedResponse put(@Nullable Utf8Sequence us) {
            if (us != null) {
                buf.append(us.toString());
            }
            return this;
        }

        @Override
        public @NotNull FakeHttpChunkedResponse putNonAscii(long lo, long hi) {
            // not needed in tests; all strings in JSON output are ASCII
            return this;
        }

        @Override
        public int[] ryuScratch() {
            if (ryuScratch == null) {
                ryuScratch = new int[1];
            }
            return ryuScratch;
        }

        @Override
        public boolean resetToBookmark() {
            return false;
        }

        @Override
        public void sendChunk(boolean done) throws PeerDisconnectedException, PeerIsSlowToReadException {
        }

        @Override
        public void sendHeader() throws PeerDisconnectedException, PeerIsSlowToReadException {
        }

        @Override
        public void shutdownWrite() {
        }

        @Override
        public void status(int status, CharSequence contentType) {
        }

        @Override
        public int writeBytes(long srcAddr, int len) {
            return len;
        }
    }

    /**
     * A fake response with a fixed-size working buffer that throws
     * {@link NoSpaceLeftInResponseBufferException} once the buffer is full, mirroring the real
     * HttpChunkedResponse overflow contract so the resumable serializer's bookmark / reset /
     * sendChunk loop can be exercised without a live HTTP server. {@code bookmark} marks the
     * current write position; {@code resetToBookmark} rewinds to it and reports whether there is
     * committed content before the mark to flush; {@code sendChunk} flushes the buffer into
     * {@code flushed} and clears it.
     */
    private static final class BoundedFakeHttpChunkedResponse implements HttpChunkedResponse {
        final StringBuilder flushed = new StringBuilder();
        int partialFlushes;
        int terminalFlushes;
        // When true, the first terminal sendChunk(true) throws PeerIsSlowToReadException exactly once
        // (mirroring a slow reader whose TCP buffer is full on the final flush) and then clears the
        // flag. Like the real response sink, the chunk stays queued until resumeSend() drains it.
        boolean throwOnceOnTerminal;
        private final int cap;
        private final StringBuilder working = new StringBuilder();
        private int bookmark;
        private boolean pendingTerminal;
        private int[] ryuScratch;

        BoundedFakeHttpChunkedResponse(int cap) {
            this.cap = cap;
        }

        @Override
        public void bookmark() {
            bookmark = working.length();
        }

        @Override
        public void done() throws PeerDisconnectedException, PeerIsSlowToReadException {
        }

        @Override
        public HttpResponseHeader headers() {
            return null;
        }

        @Override
        public @NotNull BoundedFakeHttpChunkedResponse put(byte b) {
            if (working.length() + 1 > cap) {
                throw NoSpaceLeftInResponseBufferException.instance(1, cap - working.length(), cap);
            }
            working.append((char) (b & 0xFF));
            return this;
        }

        @Override
        public @NotNull BoundedFakeHttpChunkedResponse put(@Nullable Utf8Sequence us) {
            if (us != null) {
                final String s = us.toString();
                for (int i = 0, n = s.length(); i < n; i++) {
                    put((byte) s.charAt(i));
                }
            }
            return this;
        }

        @Override
        public @NotNull BoundedFakeHttpChunkedResponse putNonAscii(long lo, long hi) {
            return this;
        }

        @Override
        public int[] ryuScratch() {
            if (ryuScratch == null) {
                ryuScratch = new int[1];
            }
            return ryuScratch;
        }

        @Override
        public boolean resetToBookmark() {
            working.setLength(bookmark);
            // True only when there is committed content before the bookmark that flushing can clear;
            // false when the bookmark is at the buffer start (the unit alone exceeds capacity).
            return bookmark > 0;
        }

        @Override
        public void sendChunk(boolean done) throws PeerDisconnectedException, PeerIsSlowToReadException {
            if (done) {
                if (throwOnceOnTerminal) {
                    throwOnceOnTerminal = false;
                    // The slow reader's TCP buffer is full on the terminal flush; the framework parks
                    // the connection and later drains the queued chunk via resumeSend().
                    pendingTerminal = true;
                    throw PeerIsSlowToReadException.INSTANCE;
                }
                terminalFlushes++;
            } else {
                partialFlushes++;
            }
            flushed.append(working);
            working.setLength(0);
            bookmark = 0;
        }

        @Override
        public void sendHeader() throws PeerDisconnectedException, PeerIsSlowToReadException {
        }

        @Override
        public void shutdownWrite() {
        }

        @Override
        public void status(int status, CharSequence contentType) {
        }

        @Override
        public int writeBytes(long srcAddr, int len) {
            return len;
        }

        // Models HttpConnectionContext.resumeResponseSend(): sends the chunk queued by a parked flush.
        void resumeSend() {
            if (pendingTerminal) {
                pendingTerminal = false;
                terminalFlushes++;
                flushed.append(working);
                working.setLength(0);
                bookmark = 0;
            }
        }
    }

    @FunctionalInterface
    private interface ChunksAssertion {
        void check(ObjList<String> chunks);
    }

    @FunctionalInterface
    private interface ServerCode {
        void run(int port, ShortWriteFacade nf) throws Exception;
    }

    private record Response(
            String raw,
            String statusLine,
            ObjList<String> headers,
            ObjList<String> chunks,
            IntList chunkOffsets
    ) {
        String body() {
            final StringBuilder body = new StringBuilder();
            for (int i = 0, n = chunks.size(); i < n; i++) {
                body.append(chunks.getQuick(i));
            }
            return body.toString();
        }
    }

    /**
     * Reads HTTP/1.1 responses from a connection and checks the chunked framing strictly (RFC 9112,
     * section 7.1): every chunk-size line is hexadecimal, the data of every chunk is followed by CRLF,
     * and the last chunk is followed by an empty trailer section. The raw bytes of the response are
     * kept for byte-exact comparisons.
     */
    private static final class ResponseReader {
        private static final int MAX_RESPONSE_BYTES = 64 * 1024;
        private final InputStream in;
        private final StringBuilder raw = new StringBuilder();

        ResponseReader(Socket socket) throws IOException {
            in = new BufferedInputStream(socket.getInputStream());
        }

        void assertEndOfStream() throws IOException {
            final StringBuilder stray = new StringBuilder();
            for (int b = in.read(); b >= 0 && stray.length() < 1_024; b = in.read()) {
                stray.append((char) b);
            }
            Assert.assertEquals("bytes after the end of the response", "", stray.toString());
        }

        Response readResponse() throws IOException {
            raw.setLength(0);
            final String statusLine = readLine();
            if (!statusLine.startsWith("HTTP/1.1 ")) {
                throw new AssertionError("invalid status line [raw=" + raw + ']');
            }
            final ObjList<String> headers = new ObjList<>();
            for (String line = readLine(); !line.isEmpty(); line = readLine()) {
                final int colon = line.indexOf(':');
                if (colon < 1 || line.lastIndexOf(' ', colon) >= 0) {
                    throw new AssertionError("invalid header line [raw=" + raw + ']');
                }
                headers.add(line);
            }
            final ObjList<String> chunks = new ObjList<>();
            final IntList chunkOffsets = new IntList();
            while (true) {
                final int size = parseChunkSize(readLine());
                if (size == 0) {
                    if (!readLine().isEmpty()) {
                        throw new AssertionError("the last chunk must be followed by an empty line [raw=" + raw + ']');
                    }
                    return new Response(raw.toString(), statusLine, headers, chunks, chunkOffsets);
                }
                final int offset = raw.length();
                for (int i = 0; i < size; i++) {
                    readByte();
                }
                chunkOffsets.add(offset);
                chunks.add(raw.substring(offset));
                if (readByte() != '\r' || readByte() != '\n') {
                    throw new AssertionError("chunk data must be followed by CRLF [raw=" + raw + ']');
                }
            }
        }

        String readToEndOfStream() throws IOException {
            raw.setLength(0);
            for (int b = in.read(); b >= 0; b = in.read()) {
                if (raw.length() >= MAX_RESPONSE_BYTES) {
                    throw new AssertionError("response is longer than " + MAX_RESPONSE_BYTES + " bytes");
                }
                raw.append((char) b);
            }
            return raw.toString();
        }

        private int parseChunkSize(String line) {
            boolean isHex = !line.isEmpty() && line.length() <= 8;
            for (int i = 0, n = line.length(); i < n && isHex; i++) {
                isHex = Character.digit(line.charAt(i), 16) >= 0;
            }
            if (!isHex) {
                throw new AssertionError("invalid chunk-size line [line=" + line + ", raw=" + raw + ']');
            }
            return Integer.parseInt(line, 16);
        }

        private int readByte() throws IOException {
            if (raw.length() >= MAX_RESPONSE_BYTES) {
                throw new AssertionError("response is longer than " + MAX_RESPONSE_BYTES
                        + " bytes [start=" + raw.substring(0, 1_024) + ']');
            }
            final int b = in.read();
            if (b < 0) {
                throw new AssertionError("connection closed in the middle of the response [raw=" + raw + ']');
            }
            raw.append((char) b);
            return b;
        }

        private String readLine() throws IOException {
            final int start = raw.length();
            while (readByte() != '\n') {
                if (raw.length() - start > 256) {
                    throw new AssertionError("line is too long [line=" + raw.substring(start) + ']');
                }
            }
            final int end = raw.length() - 2;
            if (end < start || raw.charAt(end) != '\r') {
                throw new AssertionError("line must end with CRLF [raw=" + raw + ']');
            }
            return raw.substring(start, end);
        }
    }

    private record ResponseShape(
            String name,
            int sendBufferSize,
            LifecycleSnapshot snapshot,
            String json,
            ChunksAssertion chunksAssertion
    ) {
        // proves that the response takes the chunk layout the shape exists for
        void assertChunks(ObjList<String> chunks) {
            chunksAssertion.check(chunks);
        }
    }

    /**
     * Builds a snapshot and, independently of the serializer, the JSON that GET /lifecycle must return
     * for it, following the shape documented on {@link LifecycleProcessor}.
     */
    private static final class ShapeBuilder {
        private final ObjList<LifecycleSnapshot.ComponentSnapshot> components = new ObjList<>();
        private final StringBuilder json = new StringBuilder("{\"capturedAtMicros\":1000,\"components\":[");

        private static void appendArray(StringBuilder json, ObjList<String> items) {
            json.append('[');
            for (int i = 0, n = items.size(); i < n; i++) {
                if (i > 0) {
                    json.append(',');
                }
                json.append('"').append(items.getQuick(i)).append('"');
            }
            json.append(']');
        }

        ResponseShape build(String name, int sendBufferSize, ChunksAssertion chunksAssertion) {
            return new ResponseShape(
                    name,
                    sendBufferSize,
                    new LifecycleSnapshot(1000L, components),
                    json + "]}",
                    chunksAssertion
            );
        }

        ShapeBuilder component(
                String name,
                State state,
                long lastTransitionMicros,
                ProgressEvent progress,
                String progressJson,
                ObjList<String> hardDependencies,
                ObjList<String> softDependencies
        ) {
            if (components.size() > 0) {
                json.append(',');
            }
            components.add(new LifecycleSnapshot.ComponentSnapshot(
                    name, state, lastTransitionMicros, progress, hardDependencies, softDependencies));
            json.append("{\"name\":\"").append(name)
                    .append("\",\"state\":\"").append(state.name())
                    .append("\",\"lastTransitionMicros\":").append(lastTransitionMicros)
                    .append(",\"latestProgress\":").append(progressJson)
                    .append(",\"hardRequiredDependencies\":");
            appendArray(json, hardDependencies);
            json.append(",\"softDependencies\":");
            appendArray(json, softDependencies);
            json.append('}');
            return this;
        }

        int jsonLength() {
            return json.length();
        }
    }

    /**
     * Cuts one socket write of the server short, as a slow reader does: the write that reaches the cut
     * offset sends only the bytes before it, and the next write sends nothing, so the server parks the
     * response until the socket is writable again. A cut at the first byte of a write sends nothing at
     * all. Optionally, the peer goes away at a later offset: the write that reaches it sends the bytes
     * before it, and the next write fails. Offsets count from the first byte of the next response.
     */
    private static final class ShortWriteFacade extends NetworkFacadeImpl {
        // written by the test thread before it sends the request
        private volatile int armedCount;
        private volatile long nextCutOffset = -1;
        private volatile long nextDisconnectOffset = -1;
        // read by the test thread after it has received the response
        private volatile boolean isCutDone;
        private volatile boolean isPeerGone;
        // owned by the server thread, which resets them at the first write of each armed response:
        // the test thread cannot, as the server may still be counting the last write of the previous
        // response after the client has received it
        private long cutOffset = -1;
        private long disconnectOffset = -1;
        private boolean isParkPending;
        private int seenArmedCount;
        private long sent;

        void cutNextResponse(long cutOffset, long disconnectOffset) {
            nextCutOffset = cutOffset;
            nextDisconnectOffset = disconnectOffset;
            armedCount++;
        }

        boolean isCutDone() {
            return isCutDone;
        }

        boolean isPeerGone() {
            return isPeerGone;
        }

        @Override
        public int sendRaw(long fd, long buffer, int bufferLen) {
            final int armed = armedCount;
            if (armed != seenArmedCount) {
                seenArmedCount = armed;
                cutOffset = nextCutOffset;
                disconnectOffset = nextDisconnectOffset;
                sent = 0;
                isParkPending = false;
                isCutDone = false;
                isPeerGone = false;
            }
            if (cutOffset < 0) {
                return super.sendRaw(fd, buffer, bufferLen);
            }
            if (isPeerGone) {
                return -1;
            }
            if (isParkPending) {
                isParkPending = false;
                return 0;
            }
            final long limit = !isCutDone ? cutOffset : (disconnectOffset < 0 ? Long.MAX_VALUE : disconnectOffset);
            int len = bufferLen;
            if (sent + len > limit) {
                len = (int) (limit - sent);
                if (!isCutDone) {
                    isCutDone = true;
                    isParkPending = len > 0;
                } else {
                    isPeerGone = true;
                }
                if (len == 0) {
                    return isPeerGone ? -1 : 0;
                }
            }
            final int n = super.sendRaw(fd, buffer, len);
            if (n > 0) {
                sent += n;
            }
            return n;
        }
    }
}
