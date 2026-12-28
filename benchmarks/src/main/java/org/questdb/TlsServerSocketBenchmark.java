/*+*****************************************************************************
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

package org.questdb;

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.Socket;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.tls.JavaTlsServerSocket;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.concurrent.TimeUnit;

/**
 * The server side of a TLS connection: {@link JavaTlsServerSocket} against a JDK client.
 * <p>
 * The {@code recv*}, {@code send*} and {@code requestResponse} cases keep the network in memory and run the client
 * outside the measured time, so they show the cost of the socket alone, without system calls. The {@code loopback*}
 * cases use real sockets and a client on a thread of its own; a bulk transfer there runs as fast as the slower side.
 * {@link #connect} includes the client's half of the handshake, which has to run in between.
 * <p>
 * One operation is one TLS record in the {@code recv*} cases, 16 KiB of plaintext in the bulk {@code send*} and
 * {@code loopback*} cases, one request with its response, or one connection.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 3, jvmArgsAppend = {
        "-XX:+UseParallelGC", "-Xms1g", "-Xmx1g",
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--enable-native-access=ALL-UNNAMED"
})
public class TlsServerSocketBenchmark {
    private static final int BULK_RECORDS = 256;
    private static final int BULK_RECORD_BYTES = 16 * 1024;
    private static final int BULK_BYTES = BULK_RECORDS * BULK_RECORD_BYTES;
    private static final int MESSAGES = 1_000;
    private static final int MESSAGE_BYTES = 100;
    private static final int SMALL_RECORDS = 10_000;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(TlsServerSocketBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public long connect(ConnectState state) throws Exception {
        final var connection = state.connection;
        connection.open(state.contexts, state.protocol);
        connection.socket.close();
        return connection.network.sentBytes;
    }

    @Benchmark
    @OperationsPerInvocation(BULK_RECORDS)
    public long loopbackRecv(LoopbackRecvState state) {
        return state.recv(BULK_BYTES);
    }

    @Benchmark
    public long loopbackRequestResponse(LoopbackMessageState state) {
        final var received = state.recv(MESSAGE_BYTES);
        state.send(MESSAGE_BYTES);
        return received;
    }

    @Benchmark
    @OperationsPerInvocation(BULK_RECORDS)
    public long loopbackSend(LoopbackSendState state) {
        state.send(BULK_BYTES);
        return state.bufferPtr;
    }

    /**
     * Bulk data in full records, of which each recv() call finds as many as it asks for.
     */
    @Benchmark
    @OperationsPerInvocation(BULK_RECORDS)
    public long recvBulk(RecvBulkState state) {
        state.connection.network.arriveAll();
        return state.connection.recv(BULK_BYTES);
    }

    /**
     * Many small records behind one another, as a client that flushes every message sends them.
     */
    @Benchmark
    @OperationsPerInvocation(SMALL_RECORDS)
    public long recvSmallRecords(RecvSmallState state) {
        state.connection.network.arriveAll();
        return state.connection.recv((long) SMALL_RECORDS * MESSAGE_BYTES);
    }

    /**
     * Bulk data in full records that arrives one network segment per recv() call.
     */
    @Benchmark
    @OperationsPerInvocation(BULK_RECORDS)
    public long recvTrickle(RecvTrickleState state) {
        final var connection = state.connection;
        final var network = connection.network;
        long received = 0;
        while (received < BULK_BYTES) {
            if (!connection.socket.isMorePlaintextBuffered()) {
                network.arrive(state.segment);
            }
            received += connection.recvOnce();
        }
        return received;
    }

    @Benchmark
    @OperationsPerInvocation(MESSAGES)
    public long requestResponse(MessageState state) {
        final var connection = state.connection;
        final var network = connection.network;
        long received = 0;
        for (int i = 0; i < MESSAGES; i++) {
            network.arrive(state.requestLength);
            received += connection.recvOnce();
            if (connection.socket.send(connection.bufferPtr, MESSAGE_BYTES) != MESSAGE_BYTES) {
                throw new IllegalStateException("short send");
            }
        }
        return received;
    }

    /**
     * A large response. The socket takes {@code window} bytes of ciphertext before it asks the server to wait.
     */
    @Benchmark
    @OperationsPerInvocation(BULK_RECORDS)
    public long sendBulk(SendBulkState state) {
        final var connection = state.connection;
        final var socket = connection.socket;
        long sent = 0;
        while (sent < BULK_BYTES || socket.wantsTlsWrite()) {
            connection.network.window = state.window;
            if (socket.wantsTlsWrite() && socket.tlsIO(Socket.WRITE_FLAG) < 0) {
                throw new IllegalStateException("tlsIO() failed");
            }
            if (sent < BULK_BYTES) {
                final var n = socket.send(connection.bufferPtr + sent, (int) (BULK_BYTES - sent));
                if (n < 0) {
                    throw new IllegalStateException("send() failed");
                }
                sent += n;
            }
        }
        return sent;
    }

    @State(Scope.Benchmark)
    public static class Contexts {
        private static final char[] PASSWORD = "benchmark".toCharArray();
        SSLContext client;
        SSLContext server;

        @Setup
        public void setup() throws Exception {
            Os.init();
            final var dir = Files.createTempDirectory("tls-benchmark");
            final var file = dir.resolve("server.p12");
            try {
                final var process = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                        "-genkeypair", "-alias", "server", "-keyalg", "EC", "-groupname", "secp256r1",
                        "-dname", "CN=localhost", "-storetype", "PKCS12", "-storepass", new String(PASSWORD),
                        "-keystore", file.toString()
                ).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
                if (process.waitFor() != 0) {
                    throw new IllegalStateException("keytool failed");
                }
                final var keyStore = KeyStore.getInstance("PKCS12");
                try (var in = Files.newInputStream(file)) {
                    keyStore.load(in, PASSWORD);
                }
                final var keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                keyManagerFactory.init(keyStore, PASSWORD);
                server = SSLContext.getInstance("TLS");
                server.init(keyManagerFactory.getKeyManagers(), null, null);
                client = SSLContext.getInstance("TLS");
                client.init(null, new TrustManager[]{new TrustAll()}, null);
            } finally {
                Files.deleteIfExists(file);
                Files.deleteIfExists(dir);
            }
        }
    }

    @State(Scope.Thread)
    public static class ConnectState extends InMemoryState {
        @Override
        int getBufferSize() {
            return 64 * 1024;
        }
    }

    /**
     * A client engine and a server socket, connected through memory.
     */
    private static class InMemoryConnection {
        private static final Log LOG = LogFactory.getLog(TlsServerSocketBenchmark.class);
        private static final ByteBuffer NO_DATA = ByteBuffer.allocate(0);
        final long bufferPtr;
        final int bufferSize;
        final InMemoryNetwork network = new InMemoryNetwork();
        final JavaTlsServerSocket socket;
        private final ByteBuffer clientInput = ByteBuffer.allocate(64 * 1024);
        private final ByteBuffer clientOutput = ByteBuffer.allocateDirect(64 * 1024);
        private SSLEngine client;

        InMemoryConnection(SSLContext serverContext, int bufferSize) {
            this.bufferSize = bufferSize;
            this.bufferPtr = Unsafe.calloc(bufferSize, MemoryTag.NATIVE_DEFAULT);
            this.socket = new JavaTlsServerSocket(network, LOG, serverContext);
        }

        void close() {
            socket.close();
            network.free();
            Unsafe.free(bufferPtr, bufferSize, MemoryTag.NATIVE_DEFAULT);
        }

        /**
         * Encrypts one record on the client and leaves it on the wire, to arrive later.
         *
         * @return the length of the record
         */
        int clientSend(ByteBuffer plaintext) throws IOException {
            clientOutput.clear();
            final var result = client.wrap(plaintext, clientOutput);
            if (result.getStatus() != SSLEngineResult.Status.OK || result.bytesProduced() == 0) {
                throw new IOException("client could not encrypt: " + result);
            }
            clientOutput.flip();
            network.append(clientOutput);
            return result.bytesProduced();
        }

        void open(Contexts contexts, String protocol) throws Exception {
            network.reset();
            network.isCapturing = true;
            client = contexts.client.createSSLEngine();
            client.setUseClientMode(true);
            client.setEnabledProtocols(new String[]{protocol});
            client.beginHandshake();
            socket.of(1);
            var isStarted = false;
            while (!isStarted || socket.isHandshakeInProgress() || client.getHandshakeStatus() != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
                stepClient();
                network.arriveAll();
                if (!isStarted) {
                    socket.startTlsSession(null);
                    isStarted = true;
                } else if (socket.isHandshakeInProgress() && socket.recv(bufferPtr, bufferSize) < 0) {
                    throw new IOException("handshake failed");
                }
            }
            network.isCapturing = false;
        }

        long recv(long bytes) {
            long received = 0;
            while (received < bytes) {
                received += recvOnce();
            }
            return received;
        }

        int recvOnce() {
            final var n = socket.recv(bufferPtr, bufferSize);
            if (n < 0) {
                throw new IllegalStateException("recv() failed");
            }
            return n;
        }

        private void stepClient() throws IOException {
            for (; ; ) {
                switch (client.getHandshakeStatus()) {
                    case NEED_TASK -> {
                        Runnable task;
                        while ((task = client.getDelegatedTask()) != null) {
                            task.run();
                        }
                    }
                    case NEED_WRAP -> clientSend(NO_DATA);
                    case NEED_UNWRAP, NEED_UNWRAP_AGAIN -> {
                        network.captured.flip();
                        clientInput.clear();
                        final var result = client.unwrap(network.captured, clientInput);
                        network.captured.compact();
                        if (result.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                            return;
                        }
                    }
                    default -> {
                        return;
                    }
                }
            }
        }
    }

    /**
     * Holds the client's ciphertext until the server reads it, and takes the server's.
     */
    private static class InMemoryNetwork extends NetworkFacadeImpl {
        final ByteBuffer captured = ByteBuffer.allocate(64 * 1024);
        boolean isCapturing;
        long sentBytes;
        // how much more the socket takes before it blocks
        long window = Long.MAX_VALUE;
        private long arrived;
        private int capacity = 16 * 1024 * 1024;
        private long hi;
        private long lo;
        private long ptr = Unsafe.malloc(capacity, MemoryTag.NATIVE_DEFAULT);

        @Override
        public void close(long fd, Log logger) {
        }

        @Override
        public int recvRaw(long fd, long buffer, int bufferLen) {
            final var n = (int) Math.min(bufferLen, arrived - lo);
            if (n > 0) {
                Vect.memcpy(buffer, ptr + lo, n);
                lo += n;
            }
            return n;
        }

        @Override
        public int sendRaw(long fd, long buffer, int bufferLen) {
            final var n = (int) Math.min(bufferLen, window);
            if (isCapturing) {
                for (int i = 0; i < n; i++) {
                    captured.put(Unsafe.getUnsafe().getByte(buffer + i));
                }
            }
            window -= n;
            sentBytes += n;
            return n;
        }

        void append(ByteBuffer bytes) {
            final var n = bytes.remaining();
            if (hi + n > capacity) {
                throw new IllegalStateException("too much data on the wire");
            }
            for (int i = 0; i < n; i++) {
                Unsafe.getUnsafe().putByte(ptr + hi + i, bytes.get());
            }
            hi += n;
        }

        void arrive(int bytes) {
            arrived = Math.min(hi, arrived + bytes);
        }

        void arriveAll() {
            arrived = hi;
        }

        void free() {
            ptr = Unsafe.free(ptr, capacity, MemoryTag.NATIVE_DEFAULT);
            capacity = 0;
        }

        void reset() {
            rewind();
            captured.clear();
            sentBytes = 0;
            window = Long.MAX_VALUE;
        }

        void rewind() {
            if (lo != hi) {
                throw new IllegalStateException("the server left bytes on the wire");
            }
            lo = 0;
            hi = 0;
            arrived = 0;
        }
    }

    @State(Scope.Thread)
    public abstract static class InMemoryState {
        @Param("TLSv1.3")
        public String protocol;
        InMemoryConnection connection;
        Contexts contexts;

        @Setup
        public void setup(Contexts contexts) throws Exception {
            this.contexts = contexts;
            connection = new InMemoryConnection(contexts.server, getBufferSize());
            if (!(this instanceof ConnectState)) {
                connection.open(contexts, protocol);
            }
        }

        @TearDown
        public void tearDown() {
            connection.close();
        }

        abstract int getBufferSize();

        /**
         * Encrypts what the next invocation receives. TLS numbers its records, so none can be sent twice.
         *
         * @return the length of a record
         */
        int prepareRecords(int count, int plaintextBytes) throws IOException {
            connection.network.rewind();
            final var plaintext = ByteBuffer.allocate(plaintextBytes);
            var length = 0;
            for (int i = 0; i < count; i++) {
                plaintext.clear();
                while (plaintext.hasRemaining()) {
                    length = connection.clientSend(plaintext);
                }
            }
            return length;
        }
    }

    @State(Scope.Thread)
    public static class LoopbackMessageState extends LoopbackState {
        @Override
        int getBufferSize() {
            return 64 * 1024;
        }

        @Override
        void runClient(SSLSocket client) throws IOException {
            final var request = new byte[MESSAGE_BYTES];
            for (; ; ) {
                client.getOutputStream().write(request);
                if (client.getInputStream().readNBytes(MESSAGE_BYTES).length < MESSAGE_BYTES) {
                    throw new EOFException();
                }
            }
        }
    }

    @State(Scope.Thread)
    public static class LoopbackRecvState extends LoopbackState {
        @Param({"65536", "2097152"})
        public int buffer;

        @Override
        int getBufferSize() {
            return buffer;
        }

        @Override
        void runClient(SSLSocket client) throws IOException {
            final var data = new byte[BULK_RECORD_BYTES];
            for (; ; ) {
                client.getOutputStream().write(data);
            }
        }
    }

    @State(Scope.Thread)
    public static class LoopbackSendState extends LoopbackState {
        @Override
        int getBufferSize() {
            return BULK_BYTES;
        }

        @Override
        void runClient(SSLSocket client) throws IOException {
            final var data = new byte[64 * 1024];
            for (; ; ) {
                if (client.getInputStream().read(data) < 0) {
                    throw new EOFException();
                }
            }
        }
    }

    /**
     * A server socket on the benchmark thread, connected over loopback to a client on a thread of its own. The server
     * looks for data the way a dispatcher does: it calls recv() only once the kernel has some.
     */
    @State(Scope.Thread)
    public abstract static class LoopbackState {
        private static final Log LOG = LogFactory.getLog(TlsServerSocketBenchmark.class);
        private static final NetworkFacade NF = NetworkFacadeImpl.INSTANCE;
        @Param("TLSv1.3")
        public String protocol;
        long bufferPtr;
        private SSLSocket client;
        private Thread clientThread;
        private long fd;
        private JavaTlsServerSocket socket;

        @Setup
        public void setup(Contexts contexts) throws Exception {
            bufferPtr = Unsafe.calloc(getBufferSize(), MemoryTag.NATIVE_DEFAULT);
            final var listenFd = NF.socketTcp(true);
            if (!NF.bindTcp(listenFd, "127.0.0.1", 0)) {
                throw new IllegalStateException("could not bind");
            }
            NF.listen(listenFd, 1);
            client = (SSLSocket) contexts.client.getSocketFactory().createSocket("127.0.0.1", NF.resolvePort(listenFd));
            client.setEnabledProtocols(new String[]{protocol});
            client.setTcpNoDelay(true);
            fd = NF.accept(listenFd);
            NF.close(listenFd);
            NF.configureNonBlocking(fd);
            NF.setTcpNoDelay(fd, true);
            clientThread = new Thread(() -> {
                try {
                    client.startHandshake();
                    runClient(client);
                } catch (IOException e) {
                    // the server has closed the connection at the end of the trial
                }
            }, "tls-benchmark-client");
            clientThread.setDaemon(true);
            clientThread.start();
            socket = new JavaTlsServerSocket(NF, LOG, contexts.server);
            socket.of(fd);
            socket.startTlsSession(null);
            while (socket.isHandshakeInProgress()) {
                awaitInput();
                // room for no plaintext: the first request stays for the benchmark
                if (socket.recv(bufferPtr, 0) < 0) {
                    throw new IllegalStateException("handshake failed");
                }
            }
        }

        @TearDown
        public void tearDown() throws Exception {
            socket.close();
            clientThread.join();
            client.close();
            Unsafe.free(bufferPtr, getBufferSize(), MemoryTag.NATIVE_DEFAULT);
        }

        private void awaitInput() {
            while (!socket.isMorePlaintextBuffered() && NF.peekRaw(fd, bufferPtr, 1) == 0) {
                Thread.onSpinWait();
            }
        }

        abstract int getBufferSize();

        long recv(int bytes) {
            long received = 0;
            while (received < bytes) {
                awaitInput();
                final var n = socket.recv(bufferPtr, getBufferSize());
                if (n < 0) {
                    throw new IllegalStateException("recv() failed, errno=" + Os.errno());
                }
                received += n;
            }
            return received;
        }

        abstract void runClient(SSLSocket client) throws IOException;

        void send(int bytes) {
            var sent = 0;
            while (sent < bytes) {
                final var n = socket.send(bufferPtr + sent, bytes - sent);
                if (n < 0) {
                    throw new IllegalStateException("send() failed, errno=" + Os.errno());
                }
                sent += n;
            }
        }
    }

    @State(Scope.Thread)
    public static class MessageState extends InMemoryState {
        int requestLength;

        @Setup(Level.Invocation)
        public void prepare() throws IOException {
            requestLength = prepareRecords(MESSAGES, MESSAGE_BYTES);
        }

        @Override
        int getBufferSize() {
            return 64 * 1024;
        }
    }

    @State(Scope.Thread)
    public static class RecvBulkState extends InMemoryState {
        // less than a record, the receive buffer of the ILP/TCP listener, that of the HTTP listener
        @Param({"4096", "65536", "2097152"})
        public int buffer;

        @Setup(Level.Invocation)
        public void prepare() throws IOException {
            prepareRecords(BULK_RECORDS, BULK_RECORD_BYTES);
        }

        @Override
        int getBufferSize() {
            return buffer;
        }
    }

    @State(Scope.Thread)
    public static class RecvSmallState extends InMemoryState {
        @Param({"4096", "65536", "2097152"})
        public int buffer;

        @Setup(Level.Invocation)
        public void prepare() throws IOException {
            prepareRecords(SMALL_RECORDS, MESSAGE_BYTES);
        }

        @Override
        int getBufferSize() {
            return buffer;
        }
    }

    @State(Scope.Thread)
    public static class RecvTrickleState extends InMemoryState {
        // a segment on Ethernet, a segment on loopback
        @Param({"1448", "16332"})
        public int segment;

        @Setup(Level.Invocation)
        public void prepare() throws IOException {
            prepareRecords(BULK_RECORDS, BULK_RECORD_BYTES);
        }

        @Override
        int getBufferSize() {
            return 2 * 1024 * 1024;
        }
    }

    @State(Scope.Thread)
    public static class SendBulkState extends InMemoryState {
        @Param({"131072", "9223372036854775807"})
        public long window;

        @Override
        int getBufferSize() {
            return BULK_BYTES;
        }
    }

    private static class TrustAll implements X509TrustManager {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }
}
