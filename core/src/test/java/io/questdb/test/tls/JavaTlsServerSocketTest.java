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

package io.questdb.test.tls;

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.network.Socket;
import io.questdb.network.TlsSessionInitFailedException;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import io.questdb.tls.JavaTlsServerSocket;
import io.questdb.tls.JavaTlsServerSocketFactory;
import io.questdb.tls.PemReader;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.Timeout;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static org.junit.Assert.*;

public class JavaTlsServerSocketTest {
    @ClassRule
    public static final TemporaryFolder temp = new TemporaryFolder();
    private static final String BUFFER_SIZE_PROPERTY = "questdb.experimental.tls.buffersize";
    // What the JDK engine adds to the data of a TLS 1.3 record: header, content type, 16 bytes of padding, tag.
    private static final int JDK_RECORD_OVERHEAD = 5 + 1 + 16 + 16;
    // The answers to this many TLS 1.3 key updates are many times what the socket keeps for a peer that reads none.
    private static final int KEY_UPDATE_FLOOD = 10_000;
    // The answers the socket queues behind a full record of unsent data before it takes the peer for one that asks and
    // never reads.
    private static final int KEY_UPDATES_OF_SLOW_READER = 90;
    // A key update is a handshake message of 5 bytes: its header and one flag.
    private static final int KEY_UPDATE_SIZE = 5 + JDK_RECORD_OVERHEAD;
    // The socket ends a connection whose peer sends more than 32 records without data in a row.
    private static final int KEY_UPDATES_PER_DATA_RECORD = 16;
    private static final Log LOG = LogFactory.getLog(JavaTlsServerSocketTest.class);
    // What one call may use while it runs.
    private static final int MAX_MEMORY_IN_CALL = 128 * 1024;
    // The most bytes one read asks the socket for.
    private static final int MAX_READ = 64 * 1024;
    // The longest record the JDK engine takes, header included, which is also the room it wants for a wrap:
    // SSLRecord.maxRecordSize.
    private static final int MAX_RECORD = 16_709;
    // The most data the JDK engine puts into one TLS 1.3 record: 16 KiB less the content type and the padding.
    private static final int MAX_RECORD_PLAINTEXT = 16_367;
    private static final int MAX_UNSENT = 20 * 1024;
    // What a connection may hold in TLS buffers between two calls: a record received in part or its plaintext, a
    // record of unsent ciphertext with the answers to key updates behind it, and the plaintext of a short write.
    private static final int MEMORY_BOUND = MAX_RECORD + MAX_UNSENT + KEY_UPDATE_SIZE + 16_384;
    private static final int MEMORY_BUF_SIZE = 64 * 1024;
    // What the limit must leave for a call to take more than the least it works with, which is what the calls of a
    // connection take together when each takes its least: a record on its way in, the answer to a key update, and a
    // record of 2 KiB on its way out with the copy of its plaintext. A record adds up to 325 bytes to its plaintext.
    private static final int MEMORY_RESERVE = MAX_RECORD + 325 + 2 * 2_048 + 325;
    // A made-up fd: only a MemoryTransport ever sees it.
    private static final long MEMORY_FD = 1_000_000;
    // A close_notify alert record before any cipher change: warning level, description 0 (RFC 5246, 7.2).
    private static final byte[] PLAINTEXT_CLOSE_NOTIFY = {0x15, 0x03, 0x03, 0x00, 0x02, 0x01, 0x00};
    private static final long TIMEOUT_NANOS = 20_000_000_000L;
    private static final String TLS_12 = "TLSv1.2";
    private static final String TLS_13 = "TLSv1.3";
    private static int boundPort;
    private static String certPath;
    private static String keyPath;
    private static boolean opensslAvailable;
    // A spinning socket would otherwise hang the build instead of failing it.
    @Rule
    public final Timeout timeout = Timeout.seconds(120);

    @BeforeClass
    public static void setUp() throws Exception {
        opensslAvailable = isOpensslAvailable();
        if (opensslAvailable) {
            final var certFile = new File(temp.getRoot(), "server.crt");
            final var keyFile = new File(temp.getRoot(), "server.key");
            final var proc = new ProcessBuilder(
                    "openssl", "req", "-x509", "-newkey", "rsa:2048",
                    "-keyout", keyFile.getAbsolutePath(),
                    "-out", certFile.getAbsolutePath(),
                    "-days", "1", "-nodes",
                    "-subj", "/CN=localhost"
            ).redirectErrorStream(true).start();
            if (proc.waitFor() == 0) {
                certPath = certFile.getAbsolutePath();
                keyPath = keyFile.getAbsolutePath();
            } else {
                opensslAvailable = false;
            }
        }
    }

    @Test
    public void testAlertInsteadOfClientHelloFailsHandshake() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                final var clientFd = connectRaw();
                try {
                    final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                    tlsSocket.startTlsSession(null);
                    // a plaintext close_notify alert record where the ClientHello belongs
                    sendRaw(clientFd, new byte[]{0x15, 0x03, 0x03, 0x00, 0x02, 0x01, 0x00});
                    final var buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                    try {
                        assertEquals(-1, recvUntilNonZero(tlsSocket, buf, 64));
                    } finally {
                        Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                    }
                    tlsSocket.close();
                } finally {
                    Net.close(clientFd);
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testAppendSanitizedEscapesEverythingButPrintableAscii() {
        final var sink = new StringSink();
        JavaTlsServerSocket.appendSanitized(sink, "ok name=a\r\nFAKE é\\x");
        TestUtils.assertEquals("ok name=a\\u000d\\u000aFAKE \\u00e9\\u005cx", sink);
        sink.clear();
        JavaTlsServerSocket.appendSanitized(sink, null);
        TestUtils.assertEquals("null", sink);
        sink.clear();
        JavaTlsServerSocket.appendSanitized(sink, "y".repeat(300));
        TestUtils.assertEquals("y".repeat(256) + "...", sink);
    }

    @Test
    public void testBufferedPlaintextIsSignalledUntilDrained() throws Exception {
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, null, (client, server, buf) -> {
            final var plain = new byte[40_000];
            new SecureRandom().nextBytes(plain);
            client.writeRaw(client.encrypt(plain));
            // let every byte reach the server's kernel buffer, so one recv() pulls all of it into the socket
            Os.sleep(500);
            final var received = new ByteArrayOutputStream();
            var n = server.recv(buf, 1000);
            assertEquals(1000, n);
            appendBytes(received, buf, n);
            // A dispatcher calls recv() again without waiting for the socket only while this flag is set: if it
            // were cleared while data still sits in the socket's buffers, that data would be stranded.
            while (server.isMorePlaintextBuffered()) {
                n = server.recv(buf, 1000);
                assertTrue(n > 0);
                appendBytes(received, buf, n);
            }
            assertArrayEquals(plain, received.toByteArray());
            assertEquals(0, server.recv(buf, 1000));
        });
    }

    @Test
    public void testBytesBehindCloseNotifyAreDropped() throws Exception {
        // Nothing follows close_notify in a TLS stream. The connection keeps none of what the peer sends behind it,
        // while the data in front of it arrives.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var data = pattern(1_000, 0);
            client.write(data);
            client.engine.closeOutbound();
            client.pump();
            final var filler = new byte[40_000];
            transport.toServer.append(filler, 0, filler.length);
            assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(data, buf);
            assertEquals("one read took everything", 0, transport.toServer.available());
            assertEquals(0, transport.tlsMemory());
            assertFalse(server.isMorePlaintextBuffered());
            assertEquals("no more bytes, and no end of the stream yet", 0, server.recv(buf, MEMORY_BUF_SIZE));
            transport.toServer.append(filler, 0, 100);
            assertEquals("the stream has ended", -1, server.recv(buf, MEMORY_BUF_SIZE));
            assertEquals(0, transport.tlsMemory());
        });
    }

    @Test
    public void testClientCancelDuringTls12HandshakeFailsHandshake() throws Exception {
        // A TLS 1.2 client that gives up mid-handshake sends user_canceled and close_notify. The server must fail
        // the handshake at once rather than wait for a Finished that never comes, and close() answers with a
        // close_notify of its own, in plaintext, as the handshake never got as far as changing ciphers.
        TestUtils.assertMemoryLeak(() -> {
            final var transport = new MemoryTransport();
            final var server = new JavaTlsServerSocket(transport, LOG, TlsFuzzSupport.newServerContext());
            final var client = new MemoryClient(TlsFuzzSupport.newTrustAllContext(), transport, TLS_12);
            final var tlsMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS);
            final var buf = Unsafe.malloc(MEMORY_BUF_SIZE, MemoryTag.NATIVE_DEFAULT);
            final long sentBeforeClose;
            try {
                server.of(MEMORY_FD);
                server.startTlsSession(null);
                client.pump(); // the ClientHello
                assertEquals(0, server.recv(buf, MEMORY_BUF_SIZE));
                assertTrue("the server answers the ClientHello", transport.toClient.available() > 0);
                // the client cancels before it reads the server's flight
                client.cancel();
                sentBeforeClose = transport.toClient.totalWritten;
                assertEquals(-1, server.recv(buf, MEMORY_BUF_SIZE));
                // a failed handshake stays failed
                assertEquals(-1, server.recv(buf, MEMORY_BUF_SIZE));
                assertEquals(-1, server.send(buf, 1));
                assertEquals("the failed handshake sends nothing before close()", sentBeforeClose, transport.toClient.totalWritten);
            } finally {
                Unsafe.free(buf, MEMORY_BUF_SIZE, MemoryTag.NATIVE_DEFAULT);
                server.close();
            }
            final var wire = transport.toClient.takeAll();
            assertArrayEquals(PLAINTEXT_CLOSE_NOTIFY, Arrays.copyOfRange(wire, (int) sentBeforeClose, wire.length));
            assertEquals("close() must close the fd exactly once", 1, transport.closeCalls);
            assertEquals("close() must free every TLS buffer", tlsMemBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS));
        });
    }

    @Test
    public void testClientHelloLongerThanAnyRecordFailsHandshake() throws Exception {
        // A ClientHello may claim about 32 KiB, in the SSLv2 format or in that of a TLS record, and the engine would
        // wait for all of it. The socket stops at the length of the longest record and fails the handshake.
        final byte[][] headers = {
                {(byte) 0xff, (byte) 0xff, 1, 3, 1}, // SSLv2 format, 32,767 bytes, client_hello, TLS 1.0
                {0x16, 3, 1, 0x41, 0x41}, // TLS record, one byte longer than the longest
                {0x16, 3, 1, (byte) 0x81, 0x40}, // TLS record, the longest the engine takes at this point
        };
        for (var header : headers) {
            assertWithMemoryConnection(TlsFuzzSupport.newServerContext(), TLS_13, (client, server, transport, buf) -> {
                server.startTlsSession(null);
                final var hello = Arrays.copyOf(header, MAX_RECORD);
                transport.toServer.append(hello, 0, hello.length - 1);
                assertEquals("the engine waits for the rest", 0, server.recv(buf, MEMORY_BUF_SIZE));
                assertHeldForPartialRecord(hello.length - 1, transport.tlsMemory());
                transport.toServer.append(hello, hello.length - 1, 1);
                assertEquals(-1, server.recv(buf, MEMORY_BUF_SIZE));
                assertTrue(server.isHandshakeInProgress());
            });
        }
    }

    @Test
    public void testCloseDoesNotSpinOnEngineThatWrapsNothingToCloseWith() throws Exception {
        // close() wraps until the engine's outbound side is done. An engine that is never done, and wraps nothing,
        // would keep close() spinning: close() stops, and still closes the fd and frees every buffer.
        final var engine = new ScriptedEngine();
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.isOutboundNeverDone = true;
            engine.wrapStep = (delegate, src, dst) -> new SSLEngineResult(
                    SSLEngineResult.Status.CLOSED,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    0,
                    0
            );
            final var sentBefore = transport.toClient.totalWritten;
            server.close();
            assertTrue(server.isClosed());
            assertFalse(server.isTlsSessionStarted());
            assertEquals("nothing was wrapped, so nothing goes out", sentBefore, transport.toClient.totalWritten);
        });
    }

    @Test
    public void testCloseDuringHandshakeReleasesResources() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                final var clientFd = connectRaw();
                try {
                    final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                    tlsSocket.startTlsSession(null);
                    assertTrue(tlsSocket.isHandshakeInProgress());
                    final var start = System.nanoTime();
                    tlsSocket.close();
                    assertTrue("close() must not wait for the client", System.nanoTime() - start < TIMEOUT_NANOS);
                    assertFalse(tlsSocket.isTlsSessionStarted());
                    assertFalse(tlsSocket.isHandshakeInProgress());
                    // idempotent
                    tlsSocket.close();
                } finally {
                    Net.close(clientFd);
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testCloseNotifyDoesNotSpinOnEagain() throws Exception {
        final var isSocketFull = new AtomicBoolean();
        final var facade = new NetworkFacadeImpl() {
            @Override
            public int sendRaw(long fd, long buffer, int bufferLen) {
                return isSocketFull.get() ? 0 : super.sendRaw(fd, buffer, bufferLen);
            }
        };
        assertWithHandshake(facade, null, (client, server, buf) -> {
            // the socket takes nothing more: close() queues close_notify, tries once and gives up
            isSocketFull.set(true);
            final var start = System.nanoTime();
            server.close();
            assertTrue("close() must not wait for the socket", System.nanoTime() - start < 5_000_000_000L);
            assertFalse(server.isTlsSessionStarted());
        });
    }

    @Test
    public void testCloseNotifyQueuesUpBehindOwedAnswer() throws Exception {
        // The answer to a key update is still unsent when the server shuts down. close_notify goes out behind the
        // answer instead of being dropped, whatever size the buffers start at. When the socket takes nothing at that
        // moment, both are queued and both are lost: the write side is shut down.
        for (var bufferSize : new int[]{-1, 0, 1, packetBufferSize()}) {
            for (var isBlocked : new boolean[]{false, true}) {
                assertWithMemoryHandshake(bufferSize, TLS_13, (client, server, transport, buf) -> {
                    final var wireBefore = client.wireSize();
                    client.keyUpdate();
                    assertEquals("a key update carries no data", 0, server.recv(buf, MEMORY_BUF_SIZE));
                    assertTrue("the answer waits in the output buffer", server.wantsTlsWrite());
                    assertEquals("the connection holds the answer alone", KEY_UPDATE_SIZE, transport.tlsMemory());
                    transport.blockedSends = isBlocked ? 1 : 0;
                    assertEquals(0, server.shutdown(Net.SHUT_WR));
                    assertEquals(1, transport.shutdownWriteCalls);
                    assertEquals(isBlocked, server.wantsTlsWrite());
                    // an alert carries two bytes: its level and its description
                    assertEquals(isBlocked ? KEY_UPDATE_SIZE + 2 + JDK_RECORD_OVERHEAD : 0, transport.tlsMemory());
                    client.pump();
                    client.assertHealthy();
                    assertEquals("the answer, then close_notify", isBlocked ? 0 : 2, countRecords(client.wire(), wireBefore));
                    assertEquals(!isBlocked, client.isCloseNotifySeen);
                });
            }
        }
    }

    @Test
    public void testCloseQueuesLimitedOutputForPeerThatReadsNothing() throws Exception {
        // An engine may owe several answers when the connection closes. While the socket takes nothing, close() queues
        // them up to the limit and gives up on the rest; a socket that takes them gets them all.
        final var recordSize = 1_000;
        for (var isWritable : new boolean[]{false, true}) {
            final var engine = new ScriptedEngine();
            final var wraps = new int[1];
            assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
                transport.sendBudget = isWritable ? Long.MAX_VALUE : 0;
                engine.wrapStep = (delegate, src, dst) -> {
                    if (wraps[0] == 100) {
                        engine.wrapStep = null;
                        return delegate.wrap(src, dst);
                    }
                    wraps[0]++;
                    dst.put(new byte[recordSize]);
                    return new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NEED_WRAP, 0, recordSize);
                };
                server.close();
                engine.wrapStep = null;
                assertTrue(server.isClosed());
                assertEquals(isWritable ? 100 : MAX_UNSENT / recordSize + 1, wraps[0]);
            });
        }
    }

    @Test
    public void testCloseUnderMemoryLimitStillFreesEverything() throws Exception {
        // A record the socket did not take leaves no room for close_notify in a buffer configured to one packet,
        // and the RSS limit forbids growing it: close() must still close the fd and free every buffer.
        assertWithMemoryHandshake(packetBufferSize(), TLS_13, (client, server, transport, buf) -> {
            transport.sendBudget = 0;
            putBytes(buf, pattern(100, 0));
            assertEquals(0, server.send(buf, 100));
            assertTrue(server.wantsTlsWrite());
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
            try {
                server.close();
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertTrue(server.isClosed());
            assertFalse(server.isTlsSessionStarted());
            assertFalse(server.wantsTlsWrite());
            assertEquals(1, transport.closeCalls);
        });
    }

    @Test
    public void testCloseUnderMemoryLimitStillSendsPendingBytes() throws Exception {
        // The RSS limit forbids the room close_notify needs, but the record a short write left behind is there
        // already: close() still gives it its one try.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var data = pattern(100, 0);
            putBytes(buf, data);
            transport.sendBudget = 10;
            assertEquals(0, server.send(buf, data.length));
            transport.sendBudget = Long.MAX_VALUE;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
            try {
                server.close();
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertTrue(server.isClosed());
            client.pump();
            client.assertHealthy();
            assertArrayEquals(data, client.plaintext());
            assertFalse("there was no room to encrypt close_notify", client.isCloseNotifySeen);
        });
    }

    @Test
    public void testCorruptRecordFailsRecv() throws Exception {
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, null, (client, server, buf) -> {
            final var record = client.encrypt("tampered".getBytes(StandardCharsets.UTF_8));
            record[record.length - 1] ^= 1; // breaks the record's authentication tag
            client.writeRaw(record);
            assertEquals(-1, recvUntilNonZero(server, buf, 4096));
        });
    }

    @Test
    public void testEngineClosedOnHandshakeWrapSendsItsAlertAndFailsStart() throws Exception {
        // An engine that closes on a handshake wrap has wrapped a fatal alert: the socket sends the alert on a
        // best-effort basis and fails the handshake.
        final byte[] alert = {0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28}; // fatal handshake_failure
        final var engine = new ScriptedEngine();
        engine.wrapStep = (delegate, src, dst) -> {
            dst.put(alert);
            return new SSLEngineResult(SSLEngineResult.Status.CLOSED, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, alert.length);
        };
        assertWithMemoryConnection(engine.context(), TLS_13, (client, server, transport, buf) -> {
            // the ClientHello
            client.pump();
            try {
                server.startTlsSession(null);
                fail("the handshake must fail");
            } catch (TlsSessionInitFailedException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "TLS handshake failed: engine closed");
            }
            assertFalse(server.isTlsSessionStarted());
            client.pump();
            assertArrayEquals("the alert goes out", alert, client.wire());
            assertNotNull("the client reads the alert", client.failure);
            TestUtils.assertContains(client.failure.getMessage(), "handshake_failure");
        });
    }

    @Test
    public void testEngineResultsWithoutProgressFailRecv() throws Exception {
        // An engine that waits for handshake input after the handshake, or that neither consumes nor produces a
        // byte, would keep recv() spinning: recv() gives the connection up instead, as on a renegotiation attempt.
        final SSLEngineResult[] results = {
                new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NEED_UNWRAP, 0, 0),
                new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NEED_UNWRAP_AGAIN, 0, 0),
                new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0),
        };
        for (var result : results) {
            final var engine = new ScriptedEngine();
            assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
                engine.unwrapStep = (delegate, src, dst) -> result;
                client.write("data".getBytes(StandardCharsets.UTF_8));
                assertEquals(result.getHandshakeStatus().name(), -1, server.recv(buf, MEMORY_BUF_SIZE));
            });
        }
    }

    @Test
    public void testEngineThatAlwaysWantsMoreRoomFailsCall() throws Exception {
        // An engine that refuses every buffer as too small would make the socket double it without end. The socket
        // stops above the largest record there is and fails the connection.
        final var largestRoom = new int[1];
        final EngineStep overflow = (delegate, src, dst) -> {
            largestRoom[0] = Math.max(largestRoom[0], dst.remaining());
            return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
        };
        final var wrapEngine = new ScriptedEngine();
        assertWithMemoryHandshake(wrapEngine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            wrapEngine.wrapStep = overflow;
            putBytes(buf, pattern(100, 0));
            assertEquals(-1, server.send(buf, 100));
            wrapEngine.wrapStep = null;
            assertTrue("room for the largest record was offered: " + largestRoom[0], largestRoom[0] >= 2 * MAX_RECORD);
        });
        largestRoom[0] = 0;
        final var unwrapEngine = new ScriptedEngine();
        assertWithMemoryHandshake(unwrapEngine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            unwrapEngine.unwrapStep = overflow;
            client.write(pattern(100, 0));
            assertEquals(-1, server.recv(buf, 10));
            unwrapEngine.unwrapStep = null;
            assertTrue("room for the largest record was offered: " + largestRoom[0], largestRoom[0] >= 2 * MAX_RECORD);
        });
    }

    @Test
    public void testEngineThatWantsMoreThanWholeRecordFailsRecv() throws Exception {
        // An engine that asks for the rest of a record whose every byte is there would make recv() buffer whatever
        // the peer sends: recv() gives the connection up instead.
        final var engine = new ScriptedEngine();
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.unwrapStep = (delegate, src, dst) -> new SSLEngineResult(
                    SSLEngineResult.Status.BUFFER_UNDERFLOW,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    0,
                    0
            );
            client.write("whole".getBytes(StandardCharsets.UTF_8));
            final var bytes = new byte[2 * 1024 * 1024];
            transport.toServer.append(bytes, 0, bytes.length);
            assertEquals(-1, server.recv(buf, MEMORY_BUF_SIZE));
            assertTrue("recv() makes one read", transport.toServer.available() >= bytes.length - MAX_READ);
        });
    }

    @Test
    public void testEngineThatWantsMoreThanWholeRecordFailsRecvUnderMemoryLimit() throws Exception {
        // The limit leaves room for the record and for nothing behind it. An engine that asks for the rest of a record
        // whose every byte is there gets no larger buffer: recv() gives the connection up with nothing read behind
        // the record.
        final var engine = new ScriptedEngine();
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.unwrapStep = (delegate, src, dst) -> new SSLEngineResult(
                    SSLEngineResult.Status.BUFFER_UNDERFLOW,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    0,
                    0
            );
            final var record = client.encrypt("whole".getBytes(StandardCharsets.UTF_8));
            transport.toServer.append(record, 0, record.length);
            final var bytes = new byte[100_000];
            transport.toServer.append(bytes, 0, bytes.length);
            final int n;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + record.length);
            try {
                n = server.recv(buf, MEMORY_BUF_SIZE);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(-1, n);
            assertEquals("bytes left in the socket", bytes.length, transport.toServer.available());
            assertEquals(0, transport.tlsMemory());
        });
    }

    @Test
    public void testEngineUnderflowOnHandshakeWrapFailsStart() throws Exception {
        // A wrap has no input to run short of, so an engine that reports an underflow on a handshake wrap is broken:
        // the handshake fails, as on any other handshake error, instead of throwing an Error at the caller.
        final var engine = new ScriptedEngine();
        engine.wrapStep = (delegate, src, dst) -> new SSLEngineResult(
                SSLEngineResult.Status.BUFFER_UNDERFLOW,
                SSLEngineResult.HandshakeStatus.NEED_WRAP,
                0,
                0
        );
        assertWithMemoryConnection(engine.context(), TLS_13, (client, server, transport, buf) -> {
            // the ClientHello
            client.pump();
            try {
                server.startTlsSession(null);
                fail("the handshake must fail");
            } catch (TlsSessionInitFailedException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "Buffer underflow during TLS handshake wrap");
            }
            assertFalse(server.isTlsSessionStarted());
            assertFalse(server.isHandshakeInProgress());
            assertEquals("nothing goes out", 0, transport.toClient.totalWritten);
        });
    }

    @Test
    public void testEngineUnderflowOnSendWrapFailsSend() throws Exception {
        // A wrap of data has all the input it needs, so an engine that reports an underflow there is broken: send()
        // fails the connection, as on any other engine error, instead of throwing an Error at the caller.
        final var engine = new ScriptedEngine();
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.wrapStep = (delegate, src, dst) -> new SSLEngineResult(
                    SSLEngineResult.Status.BUFFER_UNDERFLOW,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    0,
                    0
            );
            final var sentBefore = transport.toClient.totalWritten;
            putBytes(buf, pattern(100, 0));
            assertEquals(-1, server.send(buf, 100));
            assertEquals("nothing goes out", sentBefore, transport.toClient.totalWritten);
            assertFalse(server.wantsTlsWrite());
        });
    }

    @Test
    public void testEofInsideRecordAfterDataDeliversDataFirst() throws Exception {
        // One recv() reads a whole record, half of the next and the end of the stream: it returns the data of the
        // whole record, and the next call reports the disconnect.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var whole = "delivered".getBytes(StandardCharsets.UTF_8);
            client.write(whole);
            final var cut = client.encrypt("cut short".getBytes(StandardCharsets.UTF_8));
            transport.toServer.append(cut, 0, cut.length / 2);
            transport.isPeerClosed = true;
            assertEquals(whole.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(whole, buf);
            // the transport's own disconnect code passes through
            assertEquals(Net.EOTHERDISCONNECT, server.recv(buf, MEMORY_BUF_SIZE));
        });
    }

    @Test
    public void testEofInsideRecordFailsRecv() throws Exception {
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, null, (client, server, buf) -> {
            final var record = client.encrypt("cut short".getBytes(StandardCharsets.UTF_8));
            client.writeRaw(Arrays.copyOf(record, record.length / 2));
            // half a record is never enough, however much of it has arrived
            assertEquals(0, server.recv(buf, 4096));
            client.closeChannel();
            // the socket's own disconnect code passes through, as for a plain socket
            assertTrue(recvUntilNonZero(server, buf, 4096) < 0);
        });
    }

    @Test
    public void testFactoryCreatesTlsSocket() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final Socket socket = new JavaTlsServerSocketFactory(sslContext).newInstance(NetworkFacadeImpl.INSTANCE, LOG);
            assertTrue(socket instanceof JavaTlsServerSocket);
            assertTrue(socket.supportsTls());
            assertFalse(socket.isTlsSessionStarted());
            socket.close();
        });
    }

    @Test
    public void testGarbageAfterStartFailsHandshakeOnRecv() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                final var clientFd = connectRaw();
                try {
                    final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                    tlsSocket.startTlsSession(null);
                    assertTrue(tlsSocket.isHandshakeInProgress());
                    sendRaw(clientFd, "GET / HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    final var buf = Unsafe.malloc(256, MemoryTag.NATIVE_DEFAULT);
                    try {
                        assertEquals(-1, recvUntilNonZero(tlsSocket, buf, 256));
                        // a failed handshake stays failed
                        assertEquals(-1, tlsSocket.recv(buf, 256));
                        assertEquals(-1, tlsSocket.send(buf, 16));
                        // the failed engine must not be advanced by the dispatcher either
                        assertEquals(0, tlsSocket.tlsIO(Socket.WRITE_FLAG | Socket.READ_FLAG));
                    } finally {
                        Unsafe.free(buf, 256, MemoryTag.NATIVE_DEFAULT);
                    }
                    tlsSocket.close();
                } finally {
                    Net.close(clientFd);
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testGarbageBeforeStartFailsStartTlsSession() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                // the bytes must be on the server side before startTlsSession(); retry with a fresh connection
                // until they were, rather than trusting a fixed sleep
                var isFailureSeen = false;
                for (var attempt = 0; attempt < 20 && !isFailureSeen; attempt++) {
                    final var clientFd = connectRaw();
                    try {
                        final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                        try {
                            sendRaw(clientFd, "GET / HTTP/1.1\r\nHost: x\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                            Os.sleep(10L * (attempt + 1));
                            try {
                                tlsSocket.startTlsSession(null);
                                continue;
                            } catch (TlsSessionInitFailedException e) {
                                isFailureSeen = true;
                                TestUtils.assertContains(e.getFlyweightMessage(), "TLS session creation failed [error=");
                            }
                            assertFalse(tlsSocket.isTlsSessionStarted());
                            assertFalse(tlsSocket.isHandshakeInProgress());
                            // A second attempt on the same socket reuses the buffers of the failed one; the client
                            // sends nothing more, so it waits for input.
                            tlsSocket.startTlsSession(null);
                            assertTrue(tlsSocket.isTlsSessionStarted());
                            assertTrue(tlsSocket.isHandshakeInProgress());
                        } finally {
                            tlsSocket.close();
                        }
                    } finally {
                        Net.close(clientFd);
                    }
                }
                assertTrue("the garbage never arrived before startTlsSession()", isFailureSeen);
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testEverythingPendingAtOnceStaysWithinBound() throws Exception {
        // Everything a connection can hold between two calls, at its largest: a record of data with the answers to key
        // updates behind it, the plaintext of that record, and the longest record there is, less its last byte.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            putBytes(buf, pattern(MAX_RECORD_PLAINTEXT, 0));
            transport.sendBudget = 0;
            assertEquals(0, server.send(buf, MAX_RECORD_PLAINTEXT));
            var unsent = MAX_RECORD_PLAINTEXT + JDK_RECORD_OVERHEAD;
            assertEquals(unsent + MAX_RECORD_PLAINTEXT, transport.tlsMemory());
            // the last answer the socket queues starts at or below the limit
            while (unsent <= MAX_UNSENT) {
                client.keyUpdate();
                client.write(new byte[]{1});
                assertEquals(1, server.recv(buf, MEMORY_BUF_SIZE));
                unsent += KEY_UPDATE_SIZE;
                assertEquals(unsent + MAX_RECORD_PLAINTEXT, transport.tlsMemory());
            }
            final var partial = forgedRecord(MAX_RECORD - 5);
            transport.toServer.append(partial, 0, partial.length - 1);
            assertEquals(0, server.recv(buf, MEMORY_BUF_SIZE));
            assertFalse(server.isMorePlaintextBuffered());
            final var held = transport.tlsMemory();
            assertHeldForPartialRecord(partial.length - 1, held - unsent - MAX_RECORD_PLAINTEXT);
            assertTrue("held=" + held, held <= MEMORY_BOUND && held > MEMORY_BOUND - 100);
        });
    }

    @Test
    public void testForgedRecordFailsRecvAndSendsAlert() throws Exception {
        // The longest record the engine takes does not authenticate; a longer one is refused by its header. A caller
        // buffer smaller than the record gets it through the staging buffer.
        for (var length : new int[]{100, MAX_RECORD - 5, MAX_RECORD - 4, 0xffff}) {
            for (var bufferLen : new int[]{50, MEMORY_BUF_SIZE}) {
                assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
                    final var record = forgedRecord(length);
                    transport.toServer.append(record, 0, record.length);
                    final var filler = new byte[256 * 1024];
                    transport.toServer.append(filler, 0, filler.length);
                    assertEquals(-1, server.recv(buf, bufferLen));
                    assertEquals("recv() must not read into a full input buffer", 0, transport.zeroLengthReads);
                    assertEquals("nobody will read the rest", 0, transport.tlsMemory());
                    server.close();
                    client.pump();
                    assertNotNull("the client must learn why the connection ended", client.failure);
                    TestUtils.assertContains(
                            client.failure.getMessage(),
                            length <= MAX_RECORD - 5 ? "Received fatal alert: bad_record_mac" : "Received fatal alert: unexpected_message"
                    );
                });
            }
        }
    }

    @Test
    public void testHandshakeAndEcho() throws Exception {
        assertEcho(NetworkFacadeImpl.INSTANCE, "hello over TLS".getBytes(StandardCharsets.UTF_8), 4096, false);
    }

    @Test
    public void testHandshakeAndEchoLargePayloadThroughSmallRecvBuffer() throws Exception {
        final var payload = new byte[1024 * 1024 + 17];
        new SecureRandom().nextBytes(payload);
        // a 1 KiB destination is smaller than one TLS record, so recv() leaves plaintext buffered
        assertEcho(NetworkFacadeImpl.INSTANCE, payload, 1024, true);
    }

    @Test
    public void testHandshakeBytesPartiallySentAreFlushedByTlsIO() throws Exception {
        final var wasThrottled = new AtomicBoolean();
        final var throttlingFacade = new NetworkFacadeImpl() {
            private int calls;

            @Override
            public int sendRaw(long fd, long buffer, int bufferLen) {
                // every other call accepts nothing, the rest accept at most 64 bytes
                if ((calls++ & 1) == 0) {
                    wasThrottled.set(true);
                    return 0;
                }
                return super.sendRaw(fd, buffer, Math.min(bufferLen, 64));
            }
        };
        assertEcho(throttlingFacade, "throttled".getBytes(StandardCharsets.UTF_8), 4096, false);
        assertTrue(wasThrottled.get());
    }

    @Test
    public void testHandshakeCompletedInsideSendReportsBufferedRecord() throws Exception {
        // send() completes the handshake with a read that also brings the client's first data. A dispatcher learns of
        // a whole record from isMorePlaintextBuffered() only, as the socket has nothing left to read. A record that
        // has arrived in part must not be reported: recv() could do nothing with it.
        for (var isWhole : new boolean[]{true, false}) {
            assertWithMemoryConnection(TlsFuzzSupport.newServerContext(), TLS_13, (client, server, transport, buf) -> {
                server.startTlsSession(null);
                stepUntilClientFinished(client, server, buf);
                final var data = "behind the Finished".getBytes(StandardCharsets.UTF_8);
                final var record = client.encrypt(data);
                final var arrived = isWhole ? record.length : record.length - 1;
                transport.toServer.append(record, 0, arrived);
                putBytes(buf, pattern(1, 0));
                assertEquals(1, server.send(buf, 1));
                assertFalse(server.isHandshakeInProgress());
                assertEquals(isWhole, server.isMorePlaintextBuffered());
                assertEquals("the client's record waits in the socket", arrived, transport.tlsMemory());
                transport.toServer.append(record, arrived, record.length - arrived);
                assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
                assertNativeBytes(data, buf);
                assertEquals(0, transport.tlsMemory());
            });
        }
    }

    @Test
    public void testHandshakeCompletesInsideSend() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try (var client = new EngineClient(boundPort, null)) {
                final var server = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                final var buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                try {
                    server.startTlsSession(null);
                    final var deadline = System.nanoTime() + TIMEOUT_NANOS;
                    // drive the handshake through recv() until the client has written its Finished, and stop
                    // before recv() could read that Finished
                    for (; ; ) {
                        assertTrue("handshake timed out", System.nanoTime() < deadline);
                        client.stepHandshake();
                        if (client.isHandshakeDone()) {
                            break;
                        }
                        assertEquals(0, server.recv(buf, 64));
                        // the read flag alone never makes the dispatcher hook do anything
                        assertEquals(0, server.tlsIO(Socket.READ_FLAG));
                    }
                    assertTrue("the client's Finished is still unread", server.isHandshakeInProgress());
                    final var plain = "sent first".getBytes(StandardCharsets.UTF_8);
                    for (var i = 0; i < plain.length; i++) {
                        Unsafe.getUnsafe().putByte(buf + i, plain[i]);
                    }
                    // send() reads the client's Finished, completes the handshake and sends the data; until the
                    // Finished arrives it returns 0
                    var n = 0;
                    while (n == 0) {
                        assertTrue("send() never completed the handshake", System.nanoTime() < deadline);
                        n = server.send(buf, plain.length);
                    }
                    assertEquals(plain.length, n);
                    assertFalse(server.isHandshakeInProgress());
                    assertArrayEquals(plain, client.readApplicationData(plain.length));
                } finally {
                    Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                    server.close();
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testHandshakeDoesNotWaitForSilentClient() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                final var clientFd = connectRaw();
                final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                try {
                    final var start = System.nanoTime();
                    tlsSocket.startTlsSession(null);
                    assertTrue(
                            "startTlsSession() must return without client bytes",
                            System.nanoTime() - start < 1_000_000_000L
                    );
                    assertTrue(tlsSocket.isTlsSessionStarted());
                    assertTrue(tlsSocket.isHandshakeInProgress());
                    assertFalse(tlsSocket.wantsTlsRead());
                    assertFalse(tlsSocket.wantsTlsWrite());
                    assertFalse(tlsSocket.isMorePlaintextBuffered());
                    final var buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                    try {
                        assertEquals(0, tlsSocket.recv(buf, 64));
                        assertEquals(0, tlsSocket.send(buf, 64));
                        assertEquals(0, tlsSocket.tlsIO(Socket.WRITE_FLAG));
                        assertTrue(tlsSocket.isHandshakeInProgress());
                        Net.close(clientFd);
                        assertEquals(-1, recvUntilNonZero(tlsSocket, buf, 64));
                    } finally {
                        Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    tlsSocket.close();
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testHandshakeEndSeenOnlyAtApplicationDataStillHandsOverData() throws Exception {
        // An engine that goes on asking for handshake input after the handshake has ended learns otherwise from the
        // next record: application data, which it cannot unwrap without room for plaintext. The socket takes that
        // for the end of the handshake, and the same recv() unwraps the record into the caller's buffer.
        final var engine = new ScriptedEngine();
        final var isEndHidden = new AtomicBoolean(true);
        engine.handshakeStatusMapper = status -> isEndHidden.get()
                && (status == SSLEngineResult.HandshakeStatus.FINISHED || status == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING)
                ? SSLEngineResult.HandshakeStatus.NEED_UNWRAP
                : status;
        engine.unwrapStep = (delegate, src, dst) -> {
            final var result = delegate.unwrap(src, dst);
            if (result.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                isEndHidden.set(false);
            }
            return result;
        };
        assertWithMemoryConnection(engine.context(), TLS_13, (client, server, transport, buf) -> {
            server.startTlsSession(null);
            stepUntilClientFinished(client, server, buf);
            assertEquals(0, server.recv(buf, MEMORY_BUF_SIZE));
            assertTrue("the engine still asks for handshake input", server.isHandshakeInProgress());
            client.pump();
            client.assertHealthy();
            final var data = "first data".getBytes(StandardCharsets.UTF_8);
            client.write(data);
            assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(data, buf);
            assertFalse(server.isHandshakeInProgress());
            assertFalse("the engine no longer hides the end of the handshake", isEndHidden.get());
        });
    }

    @Test
    public void testHandshakeEndSeenOnlyInEngineStateStillHandsOverBufferedData() throws Exception {
        // As in testTicketPartlySentStillHandsOverBufferedData, but no wrap result reports FINISHED: that the engine
        // no longer handshakes after it wrapped its last handshake output must complete the handshake just the same,
        // with that output partly unsent, so that recv() returns the data behind the client's Finished.
        final var engine = new ScriptedEngine();
        engine.handshakeStatusMapper = status -> status == SSLEngineResult.HandshakeStatus.FINISHED
                ? SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING
                : status;
        assertWithMemoryConnection(engine.context(), TLS_13, (client, server, transport, buf) -> {
            server.startTlsSession(null);
            stepUntilClientFinished(client, server, buf);
            final var data = "behind the Finished".getBytes(StandardCharsets.UTF_8);
            client.write(data);
            transport.sendBudget = 7;
            assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(data, buf);
            assertFalse(server.isHandshakeInProgress());
            assertTrue("the rest of the last handshake output waits in the output buffer", server.wantsTlsWrite());
            transport.sendBudget = Long.MAX_VALUE;
            assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
            assertFalse(server.wantsTlsWrite());
            client.pump();
            client.assertHealthy();
        });
    }

    @Test
    public void testHandshakeFailureClearsSslEngine() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                var isFailureSeen = false;
                for (var attempt = 0; attempt < 20 && !isFailureSeen; attempt++) {
                    final var clientFd = connectRaw();
                    // Close the client before the handshake starts, so the first read sees the disconnect
                    Net.close(clientFd);
                    final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                    try {
                        assertFalse("should not be started before handshake", tlsSocket.isTlsSessionStarted());
                        Os.sleep(10L * (attempt + 1));
                        try {
                            tlsSocket.startTlsSession(null);
                            continue; // the disconnect had not arrived yet
                        } catch (TlsSessionInitFailedException e) {
                            isFailureSeen = true;
                            TestUtils.assertContains(e.getFlyweightMessage(), "socket read error");
                        }
                        assertFalse(
                                "sslEngine must be null after failed handshake to prevent poisoned socket reuse",
                                tlsSocket.isTlsSessionStarted()
                        );
                    } finally {
                        tlsSocket.close();
                    }
                }
                assertTrue("the disconnect never arrived before startTlsSession()", isFailureSeen);
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testHandshakeHoldsOnlyBytesInFlight() throws Exception {
        // Between two calls a handshaking connection holds the part of the ClientHello that has arrived, or the part
        // of its own flight that the socket has not taken.
        for (var protocol : new String[]{TLS_12, TLS_13}) {
            assertWithMemoryConnection(TlsFuzzSupport.newServerContext(), protocol, (client, server, transport, buf) -> {
                client.pump();
                final var hello = transport.toServer.takeAll();
                assertEquals("nothing is held before the TLS session starts", 0, transport.tlsMemory());
                server.startTlsSession(null);
                assertEquals("a client that has sent nothing costs nothing", 0, transport.tlsMemory());
                var arrived = 0;
                for (var cut : new int[]{1, 4, 5, 6, hello.length / 2, hello.length - 1}) {
                    transport.toServer.append(hello, arrived, cut - arrived);
                    arrived = cut;
                    for (var i = 0; i < 2; i++) {
                        assertEquals(0, server.recv(buf, MEMORY_BUF_SIZE));
                        assertEquals("the part of the ClientHello that has arrived", arrived, transport.tlsMemory());
                    }
                }
                transport.sendBudget = 7;
                transport.toServer.append(hello, arrived, hello.length - arrived);
                assertEquals(0, server.recv(buf, MEMORY_BUF_SIZE));
                assertTrue(server.wantsTlsWrite());
                final var serverHello = transport.toClient.copyAll();
                assertEquals(7, serverHello.length);
                final var unsent = recordLength(serverHello, 0) - 7;
                assertEquals("the unsent rest of the first record", unsent, transport.tlsMemory());
                transport.sendBudget = 10;
                assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                assertEquals("a write takes its bytes off what is held", unsent - 10, transport.tlsMemory());
                transport.sendBudget = Long.MAX_VALUE;
                assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                assertFalse(server.wantsTlsWrite());
                assertEquals("the server waits for the client and holds nothing", 0, transport.tlsMemory());
                for (var steps = 0; !client.isHandshakeDone() || server.isHandshakeInProgress(); steps++) {
                    assertTrue("the handshake did not complete", steps < 1_000);
                    client.pump();
                    client.assertHealthy();
                    assertEquals(0, server.recv(buf, MEMORY_BUF_SIZE));
                    assertEquals(0, transport.tlsMemory());
                }
            });
        }
    }

    @Test
    public void testHandshakeWriteFailureInRecvFailsSocket() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var facade = new NetworkFacadeImpl() {
                @Override
                public int sendRaw(long fd, long buffer, int bufferLen) {
                    return -1;
                }
            };
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try (var client = new EngineClient(boundPort, null)) {
                final var tlsSocket = acceptTls(serverFd, facade, sslContext);
                final var buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                try {
                    tlsSocket.startTlsSession(null);
                    client.stepHandshake(); // ClientHello
                    // the server's first handshake record cannot be sent
                    assertEquals(-1, recvUntilNonZero(tlsSocket, buf, 64));
                } finally {
                    Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                    tlsSocket.close();
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testHandshakeWriteFailureInTlsIOFailsSocket() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sendCalls = new AtomicInteger();
            final var facade = new NetworkFacadeImpl() {
                @Override
                public int sendRaw(long fd, long buffer, int bufferLen) {
                    return switch (sendCalls.incrementAndGet()) {
                        case 1 -> super.sendRaw(fd, buffer, Math.min(bufferLen, 10)); // leaves bytes pending
                        case 2 -> super.sendRaw(fd, buffer, bufferLen); // flushes them
                        default -> -1; // the next handshake record hits a socket error
                    };
                }
            };
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try (var client = new EngineClient(boundPort, null)) {
                final var tlsSocket = acceptTls(serverFd, facade, sslContext);
                final var buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                try {
                    tlsSocket.startTlsSession(null);
                    client.stepHandshake(); // ClientHello
                    // recv() processes the ClientHello once it arrives and leaves the first record partly unsent
                    final var deadline = System.nanoTime() + TIMEOUT_NANOS;
                    while (!tlsSocket.wantsTlsWrite()) {
                        assertTrue("the server never produced its first handshake record", System.nanoTime() < deadline);
                        assertEquals(0, tlsSocket.recv(buf, 64));
                    }
                    assertEquals(-1, tlsSocket.tlsIO(Socket.WRITE_FLAG));
                    // a failure in tlsIO() fails the socket for good
                    assertEquals(-1, tlsSocket.recv(buf, 64));
                } finally {
                    Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                    tlsSocket.close();
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testIdleConnectionHoldsNoMemory() throws Exception {
        // assertWithMemoryHandshake() checks that nothing is held once the handshake is through
        for (var protocol : new String[]{TLS_12, TLS_13}) {
            assertWithMemoryHandshake(-1, protocol, (client, server, transport, buf) -> {
                for (var length : new int[]{1, 100, MAX_RECORD_PLAINTEXT, MEMORY_BUF_SIZE}) {
                    final var data = pattern(length, length);
                    client.write(data);
                    assertEquals(length, server.recv(buf, MEMORY_BUF_SIZE));
                    assertNativeBytes(data, buf);
                    assertEquals(0, transport.tlsMemory());
                    assertEquals(length, server.send(buf, length));
                    assertEquals(0, transport.tlsMemory());
                    assertEquals("nothing to read", 0, server.recv(buf, MEMORY_BUF_SIZE));
                    assertEquals(0, server.tlsIO(Socket.WRITE_FLAG | Socket.READ_FLAG));
                    assertEquals(0, transport.tlsMemory());
                }
            });
        }
    }

    @Test
    public void testIllegalServerNameIsEscapedInError() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                // a ClientHello whose server name carries CR/LF: written raw, the error would forge a log line
                final var clientHello = clientHelloWithServerName("a\r\nFAKE.".getBytes(StandardCharsets.US_ASCII));
                var isFailureSeen = false;
                for (var attempt = 0; attempt < 20 && !isFailureSeen; attempt++) {
                    final var clientFd = connectRaw();
                    try {
                        final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                        try {
                            sendRaw(clientFd, clientHello);
                            Os.sleep(10L * (attempt + 1));
                            try {
                                tlsSocket.startTlsSession(null);
                                continue; // the ClientHello had not arrived yet
                            } catch (TlsSessionInitFailedException e) {
                                isFailureSeen = true;
                                final var message = e.getFlyweightMessage().toString();
                                for (var i = 0; i < message.length(); i++) {
                                    final var c = message.charAt(i);
                                    assertTrue("non-printable character in: " + message, c >= 0x20 && c <= 0x7e);
                                }
                                if (message.contains("FAKE")) {
                                    TestUtils.assertContains(message, "a\\u000d\\u000aFAKE");
                                }
                            }
                        } finally {
                            tlsSocket.close();
                        }
                    } finally {
                        Net.close(clientFd);
                    }
                }
                assertTrue("the ClientHello never arrived before startTlsSession()", isFailureSeen);
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testKeyUpdateAfterTls13HandshakeKeepsWorking() throws Exception {
        // In TLS 1.3 a client-side beginHandshake() after the handshake sends a KeyUpdate, which the engine handles
        // without a delegated task: the connection must keep working in both directions.
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, "TLSv1.3", (client, server, buf) -> {
            client.startNewHandshake();
            final var plain = "after key update".getBytes(StandardCharsets.UTF_8);
            client.writeRaw(client.encrypt(plain));
            assertEquals(plain.length, recvUntilNonZero(server, buf, 4096));
            assertEquals(plain.length, server.send(buf, plain.length));
            assertArrayEquals(plain, client.readApplicationData(plain.length));
        });
    }

    @Test
    public void testKeyUpdateAnswerGetsTheRoomTheEngineAsksFor() throws Exception {
        // The JDK engine wraps the answer to a key update into any buffer with room for one packet. An engine that
        // asks for more gets it: recv() doubles the room and wraps the answer again.
        final var engine = new ScriptedEngine();
        final var rooms = new int[2];
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.wrapStep = (delegate, src, dst) -> {
                rooms[0] = dst.remaining();
                engine.wrapStep = (delegate2, src2, dst2) -> {
                    engine.wrapStep = null;
                    rooms[1] = dst2.remaining();
                    return delegate2.wrap(src2, dst2);
                };
                return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, delegate.getHandshakeStatus(), 0, 0);
            };
            final var wireBefore = client.wireSize();
            client.keyUpdate();
            assertEquals("a key update carries no data", 0, server.recv(buf, MEMORY_BUF_SIZE));
            assertEquals("the first room is one packet", packetBufferSize(), rooms[0]);
            assertEquals("the room doubles", 2 * rooms[0], rooms[1]);
            assertTrue("the answer waits in the output buffer", server.wantsTlsWrite());
            assertEquals("the room is given back", KEY_UPDATE_SIZE, transport.tlsMemory());
            assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
            assertFalse(server.wantsTlsWrite());
            assertEquals(0, transport.tlsMemory());
            client.pump();
            client.assertHealthy();
            assertEquals("one answer", 1, countRecords(client.wire(), wireBefore));
        });
    }

    @Test
    public void testKeyUpdateAnswerNotProducedDoesNotSpinRecv() throws Exception {
        // An engine that owes the answer to a key update, yet wraps nothing when asked for it, would keep recv()
        // asking. recv() goes on instead, and the answer goes out once the engine wraps it, behind the next record.
        final var engine = new ScriptedEngine();
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.wrapStep = (delegate, src, dst) -> {
                engine.wrapStep = null;
                return new SSLEngineResult(SSLEngineResult.Status.OK, SSLEngineResult.HandshakeStatus.NEED_WRAP, 0, 0);
            };
            final var wireBefore = client.wireSize();
            client.keyUpdate();
            assertEquals("a key update carries no data", 0, server.recv(buf, MEMORY_BUF_SIZE));
            assertFalse("the engine wrapped no answer", server.wantsTlsWrite());
            final var data = "next".getBytes(StandardCharsets.UTF_8);
            client.write(data);
            assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(data, buf);
            assertTrue("the answer waits in the output buffer", server.wantsTlsWrite());
            assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
            client.pump();
            client.assertHealthy();
            assertEquals("one answer", 1, countRecords(client.wire(), wireBefore));
        });
    }

    @Test
    public void testKeyUpdateAnswersWaitForSocket() throws Exception {
        // The socket takes nothing: the answers to a few key updates queue up, one behind the other, rather than
        // ending the connection, and go out once the socket drains.
        final var packetSize = packetBufferSize();
        final var updates = 10;
        assertWithMemoryHandshake(packetSize, TLS_13, (client, server, transport, buf) -> {
            transport.sendBudget = 0;
            final var wireBefore = client.wireSize();
            final var sentBefore = transport.toClient.totalWritten;
            final var data = client.floodKeyUpdates(updates);
            assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(data, buf);
            assertEquals("the connection holds the answers alone", updates * KEY_UPDATE_SIZE, transport.tlsMemory());
            assertTrue(server.wantsTlsWrite());
            assertEquals("a socket that takes nothing gets nothing", sentBefore, transport.toClient.totalWritten);
            transport.sendBudget = Long.MAX_VALUE;
            assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
            assertFalse(server.wantsTlsWrite());
            client.pump();
            client.assertHealthy();
            assertEquals("one answer per key update", updates, countRecords(client.wire(), wireBefore));
            // each answer changes the key the client reads with: data sent next decrypts only behind all of them
            final var next = "next".getBytes(StandardCharsets.UTF_8);
            putBytes(buf, next);
            assertEquals(next.length, server.send(buf, next.length));
            client.pump();
            client.assertHealthy();
            assertArrayEquals(next, client.plaintext());
        });
    }

    @Test
    public void testKeyUpdateFloodAnswersGoOutBeforeCloseNotify() throws Exception {
        // recv() gives up a key update flood while the peer reads none of the answers (see
        // testKeyUpdateFloodFailsRecvWhenAnswersAreNotRead). When the peer reads again by the time the server closes,
        // close() sends the answers, the one it still owes included, and close_notify last.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            transport.sendBudget = 0;
            final var wireBefore = client.wireSize();
            client.floodKeyUpdates(KEY_UPDATE_FLOOD);
            assertEquals(-1, server.recv(buf, MEMORY_BUF_SIZE));
            transport.sendBudget = Long.MAX_VALUE;
            server.close();
            client.pump();
            // Each answer changes the key the client reads with, so close_notify decrypts only behind every
            // answer the server produced.
            client.assertHealthy();
            assertTrue("close_notify must follow the answers", client.isCloseNotifySeen);
            final var answers = countRecords(client.wire(), wireBefore) - 1;
            assertTrue("answers: " + answers, answers > 0 && answers < KEY_UPDATE_FLOOD);
        });
    }

    @Test
    public void testKeyUpdateFloodFailsRecvWhenAnswersAreNotRead() throws Exception {
        // A peer that asks for key updates and reads none of the answers gets a limited number of them queued: then
        // recv() gives the connection up, and close() frees it without the answer and the close_notify it owes.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            transport.sendBudget = 0;
            final var sentBefore = transport.toClient.totalWritten;
            client.floodKeyUpdates(KEY_UPDATE_FLOOD);
            assertEquals(-1, server.recv(buf, MEMORY_BUF_SIZE));
            assertTrue("the queued answers take " + transport.tlsMemory() + " bytes", transport.tlsMemory() <= MEMORY_BOUND);
            assertEquals("a socket that takes nothing gets nothing", sentBefore, transport.toClient.totalWritten);
            assertTrue(server.wantsTlsWrite());
            // the socket still takes nothing when the harness closes the connection
        });
    }

    @Test
    public void testKeyUpdateFloodIsAnsweredWhilePeerReads() throws Exception {
        // A peer that reads its answers may ask for key updates as often as it likes: when enough answers have
        // queued up, recv() writes them to the socket itself instead of giving the connection up.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var wireBefore = client.wireSize();
            final var sentBefore = transport.toClient.totalWritten;
            final var data = client.floodKeyUpdates(KEY_UPDATE_FLOOD);
            assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(data, buf);
            assertTrue("recv() writes out the answers that queue up", transport.toClient.totalWritten > sentBefore);
            while (server.wantsTlsWrite()) {
                assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
            }
            client.pump();
            client.assertHealthy();
            assertEquals("one answer per key update", KEY_UPDATE_FLOOD, countRecords(client.wire(), wireBefore));
            final var after = "after".getBytes(StandardCharsets.UTF_8);
            putBytes(buf, after);
            assertEquals(after.length, server.send(buf, after.length));
            client.pump();
            client.assertHealthy();
            assertArrayEquals(after, client.plaintext());
        });
    }

    @Test
    public void testKeyUpdateOwedBySendGoesOutAheadOfData() throws Exception {
        // A TLS 1.3 engine that owes the peer a key update wraps it ahead of the data send() gives it, and consumes
        // none of the data on that wrap. send() goes on to the data. When the socket takes only part of the key
        // update, send() reports nothing sent, since none of the data is encrypted yet.
        final var engine = new ScriptedEngine();
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            final var wireBefore = client.wireSize();
            // on an established TLS 1.3 session the engine queues a key update
            engine.delegate.beginHandshake();
            final var data = pattern(100, 0);
            putBytes(buf, data);
            transport.sendBudget = 5;
            assertEquals("the socket took part of the key update and none of the data", 0, server.send(buf, data.length));
            assertTrue(server.wantsTlsWrite());
            transport.sendBudget = Long.MAX_VALUE;
            assertEquals(data.length, server.send(buf, data.length));
            assertFalse(server.wantsTlsWrite());
            client.pump();
            client.assertHealthy();
            assertArrayEquals(data, client.plaintext());
            assertEquals("the key update, then the data", 2, countRecords(client.wire(), wireBefore));
        });
    }

    @Test
    public void testKeyUpdatesOfSlowReaderAreAnsweredBehindUnsentRecord() throws Exception {
        // The peer has a full record of data to read and asks for key updates meanwhile, as a slow reader may. The
        // answers wait behind the record, and everything arrives once the peer reads on.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var updates = KEY_UPDATES_OF_SLOW_READER;
            final var wireBefore = client.wireSize();
            final var sent = pattern(MAX_RECORD_PLAINTEXT, 0);
            putBytes(buf, sent);
            transport.sendBudget = 10;
            assertEquals("the socket took a part of the record", 0, server.send(buf, sent.length));
            final var unsent = recordLength(transport.toClient.copyAll(), 0) - 10;
            assertEquals("the unsent ciphertext and its plaintext", unsent + sent.length, transport.tlsMemory());
            final var data = client.floodKeyUpdates(updates);
            assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(data, buf);
            assertEquals("the answers wait behind the record", unsent + sent.length + updates * KEY_UPDATE_SIZE, transport.tlsMemory());
            transport.sendBudget = Long.MAX_VALUE;
            assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
            assertFalse(server.wantsTlsWrite());
            assertEquals("send() has yet to report the plaintext", sent.length, transport.tlsMemory());
            client.pump();
            client.assertHealthy();
            assertArrayEquals(sent, client.plaintext());
            assertEquals("the record, then one answer per key update", 1 + updates, countRecords(client.wire(), wireBefore));
            putBytes(buf, sent);
            assertEquals("the head of what was sent", 100, server.send(buf, 100));
            assertEquals("the rest is still to be reported", sent.length, transport.tlsMemory());
            putBytes(buf, Arrays.copyOfRange(sent, 100, sent.length));
            assertEquals(sent.length - 100, server.send(buf, sent.length - 100));
            assertEquals(0, transport.tlsMemory());
        });
    }

    @Test
    public void testMemoryLimitFailsRecv() throws Exception {
        // Two buffers that recv() needs can be refused: the one it reads into, which has to hold a whole record, and
        // the room for the answer to a key update. The connection fails and closes clean.
        // The second case leaves one byte less than the record takes: the read stops short of the record's end.
        // Of the key update 10 bytes are there already, and the limit leaves room for the rest of it and nothing else:
        // with more, the answer finds room.
        final var headrooms = new int[]{0, MAX_RECORD_PLAINTEXT + JDK_RECORD_OVERHEAD - 1, KEY_UPDATE_SIZE - 10};
        for (var i = 0; i < headrooms.length; i++) {
            final var isKeyUpdate = i == 2;
            final var headroom = headrooms[i];
            assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
                if (isKeyUpdate) {
                    client.keyUpdate();
                    final var record = transport.toServer.takeAll();
                    assertEquals(KEY_UPDATE_SIZE, record.length);
                    transport.toServer.append(record, 0, 10);
                    assertEquals(0, server.recv(buf, 100));
                    transport.toServer.append(record, 10, record.length - 10);
                } else {
                    client.write(pattern(MAX_RECORD_PLAINTEXT, 0));
                }
                final var arrived = transport.toServer.available();
                final int n;
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + headroom);
                try {
                    n = server.recv(buf, 100);
                } finally {
                    Unsafe.setRssMemLimit(0);
                }
                assertEquals(-1, n);
                final var left = transport.toServer.available();
                if (isKeyUpdate) {
                    assertEquals("bytes left in the socket", 0, left);
                } else if (headroom == 0) {
                    assertEquals("bytes left in the socket", arrived, left);
                } else {
                    assertTrue("bytes left in the socket: " + left, left > 0 && left < arrived);
                }
                assertFalse(server.isMorePlaintextBuffered());
                assertEquals(0, transport.tlsMemory());
            });
        }
    }

    @Test
    public void testMemoryLimitDoesNotFailTrimming() throws Exception {
        // recv() may use what it reads into and not one byte more. What it leaves pending then has no room for a block
        // of its own and stays in the old one, which shrinks.
        // The limit left room for the largest read until recv() began to keep a reserve under it; it now leaves room
        // for the first record, which is what recv() reads into then.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var first = pattern(1_000, 0);
            final var second = pattern(8_000, 1);
            client.write(first);
            final var record = client.encrypt(second);
            transport.toServer.append(record, 0, 100);
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + first.length + JDK_RECORD_OVERHEAD);
            try {
                assertEquals(first.length, server.recv(buf, MAX_READ));
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertNativeBytes(first, buf);
            assertEquals(100, transport.tlsMemory());
            transport.toServer.append(record, 100, record.length - 100);
            assertEquals(second.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(second, buf);
            assertEquals(0, transport.tlsMemory());
        });
    }

    @Test
    public void testMemoryLimitFailsSend() throws Exception {
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            putBytes(buf, pattern(100, 0));
            final var sentBefore = transport.toClient.totalWritten;
            final int n;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
            try {
                n = server.send(buf, 100);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(-1, n);
            assertEquals("nothing goes out", sentBefore, transport.toClient.totalWritten);
            assertEquals(0, transport.tlsMemory());
        });
    }

    @Test
    public void testMemoryLimitInHandshakeFailsRecv() throws Exception {
        assertWithMemoryConnection(TlsFuzzSupport.newServerContext(), TLS_13, (client, server, transport, buf) -> {
            server.startTlsSession(null);
            client.pump(); // the ClientHello
            final int n;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
            try {
                n = server.recv(buf, MEMORY_BUF_SIZE);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(-1, n);
            assertEquals("a failed handshake stays failed", -1, server.recv(buf, MEMORY_BUF_SIZE));
            assertEquals(0, transport.tlsMemory());
        });
    }

    @Test
    public void testMemoryLimitInHandshakeFailsTlsIO() throws Exception {
        // tlsIO() flushes the first record of the server's flight and has no memory to encrypt the next one with
        assertWithMemoryConnection(TlsFuzzSupport.newServerContext(), TLS_13, (client, server, transport, buf) -> {
            server.startTlsSession(null);
            client.pump(); // the ClientHello
            transport.sendBudget = 7;
            assertEquals(0, server.recv(buf, MEMORY_BUF_SIZE));
            assertTrue(server.wantsTlsWrite());
            transport.sendBudget = Long.MAX_VALUE;
            final int n;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
            try {
                n = server.tlsIO(Socket.WRITE_FLAG);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(-1, n);
            assertEquals("a failed handshake stays failed", -1, server.recv(buf, MEMORY_BUF_SIZE));
            assertEquals(0, transport.tlsMemory());
        });
    }

    @Test
    public void testMemoryLimitInHandshakeFailsOrCompletes() throws Exception {
        // Whatever the limit leaves, a handshake either completes or fails for good.
        var completed = 0;
        for (var headroom = 0; headroom <= 20_000; headroom += 200) {
            final var limit = headroom;
            final var isCompleted = new AtomicBoolean();
            assertWithMemoryConnection(TlsFuzzSupport.newServerContext(), TLS_13, (client, server, transport, buf) -> {
                server.startTlsSession(null);
                var n = 0;
                for (var steps = 0; n == 0 && (!client.isHandshakeDone() || server.isHandshakeInProgress()); steps++) {
                    assertTrue("the handshake neither completed nor failed", steps < 1_000);
                    client.pump();
                    client.assertHealthy();
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + limit);
                    try {
                        n = server.recv(buf, MEMORY_BUF_SIZE);
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                }
                if (n == 0) {
                    assertEquals(0, transport.tlsMemory());
                    isCompleted.set(true);
                } else {
                    assertEquals(-1, n);
                    assertEquals("a failed handshake stays failed", -1, server.recv(buf, MEMORY_BUF_SIZE));
                }
            });
            if (isCompleted.get()) {
                completed++;
            } else {
                assertEquals("more memory must not fail a handshake that less memory completes", 0, completed);
            }
        }
        assertTrue("completed: " + completed, completed > 80 && completed < 101);
    }

    @Test
    public void testMemoryLimitLeavesRoomForLongerRoomOfEngine() throws Exception {
        // the engine gets the room it asks for when the limit refuses a full-size buffer, too
        final var engine = new ScriptedEngine();
        final var rooms = new int[2];
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.wrapStep = (delegate, src, dst) -> {
                rooms[0] = dst.remaining();
                engine.wrapStep = (delegate2, src2, dst2) -> {
                    engine.wrapStep = null;
                    rooms[1] = dst2.remaining();
                    return delegate2.wrap(src2, dst2);
                };
                return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            };
            final var data = pattern(100, 0);
            putBytes(buf, data);
            final int n;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 8 * 1024);
            try {
                n = server.send(buf, data.length);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(data.length, n);
            assertEquals(packetBufferSize(), rooms[0]);
            assertEquals(2 * rooms[0], rooms[1]);
            client.pump();
            client.assertHealthy();
            assertArrayEquals(data, client.plaintext());
        });
    }

    @Test
    public void testMemoryLimitLeavesRoomForLongRecords() throws Exception {
        // recv() cannot get the buffer it wants. It reads several records through a smaller one, and a record that is
        // longer than that one through a buffer of the record's length.
        final var recordSizes = new int[][]{{3_000, 3_000, 3_000}, {10_000}};
        final var headrooms = new int[]{8 * 1024, 10_000 + JDK_RECORD_OVERHEAD};
        for (var i = 0; i < headrooms.length; i++) {
            final var sizes = recordSizes[i];
            final var headroom = headrooms[i];
            assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
                var data = new byte[0];
                for (var size : sizes) {
                    final var plain = pattern(size, data.length);
                    client.write(plain);
                    data = concat(data, plain);
                }
                final int n;
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + headroom);
                try {
                    n = server.recv(buf, MEMORY_BUF_SIZE);
                } finally {
                    Unsafe.setRssMemLimit(0);
                }
                assertEquals(data.length, n);
                assertNativeBytes(data, buf);
                assertEquals(0, transport.tlsMemory());
            });
        }
    }

    @Test
    public void testMemoryLimitLeavesRoomForLongSend() throws Exception {
        // send() cannot get room for a full record: it sends records of 2 KiB. A short write among them is reported
        // and resumed like any other.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var wireBefore = client.wireSize();
            final var data = pattern(20_000, 0);
            putBytes(buf, data);
            final int first;
            final int second;
            transport.sendBudget = 5_000;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 8 * 1024);
            try {
                first = server.send(buf, data.length);
                transport.sendBudget = Long.MAX_VALUE;
                second = server.send(buf + first, data.length - first);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals("two whole records went out", 2 * 2_048, first);
            assertEquals(data.length - first, second);
            assertEquals(0, transport.tlsMemory());
            client.pump();
            client.assertHealthy();
            assertArrayEquals(data, client.plaintext());
            assertEquals(10, countRecords(client.wire(), wireBefore));
        });
    }

    @Test
    public void testMemoryLimitLeavesRoomForShortWrite() throws Exception {
        // The limit leaves room for one full-size buffer and a few bytes, which is less than a full record and the
        // copy of the caller's plaintext take together. send() takes the room for a short record and its copy, so the
        // copy that a short write keeps has its room.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var data = pattern(100, 0);
            putBytes(buf, data);
            transport.sendBudget = 10;
            final int n;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + MAX_RECORD + 10);
            try {
                n = server.send(buf, data.length);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(0, n);
            transport.sendBudget = Long.MAX_VALUE;
            assertEquals(data.length, server.send(buf, data.length));
            client.pump();
            client.assertHealthy();
            assertArrayEquals(data, client.plaintext());
        });
    }

    @Test
    public void testMemoryLimitLeavesRoomForSmallMessages() throws Exception {
        // An established connection keeps working with little room left under the limit: it receives, answers a key
        // update and sends with buffers smaller than the ones it asks for first.
        for (var protocol : new String[]{TLS_12, TLS_13}) {
            for (var headroom : new int[]{1_500, 8 * 1024, 20 * 1024, 40 * 1024, 70 * 1024}) {
                assertWithMemoryHandshake(-1, protocol, (client, server, transport, buf) -> {
                    final var message = protocol + ", headroom=" + headroom;
                    final var question = pattern(3, 0);
                    final var answer = pattern(3, 7);
                    if (protocol.equals(TLS_13)) {
                        client.keyUpdate();
                    }
                    client.write(question);
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + headroom);
                    try {
                        assertEquals(message, question.length, server.recv(buf, MEMORY_BUF_SIZE));
                        assertNativeBytes(question, buf);
                        putBytes(buf, answer);
                        assertEquals(message, answer.length, server.send(buf, answer.length));
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                    assertEquals(message, 0, transport.tlsMemory());
                    client.pump();
                    client.assertHealthy();
                    assertArrayEquals(message, answer, client.plaintext());
                });
            }
        }
    }

    @Test
    public void testMemoryLimitLeavesRoomForStaging() throws Exception {
        // The read takes 4 KiB of the 6 KiB there are. The caller has room for less than the record, whose plaintext
        // finds room, as the input buffer gives back what the record does not take.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var data = pattern(2_500, 0);
            client.write(data);
            final int n;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + 6 * 1024);
            try {
                n = server.recv(buf, 1_000);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(1_000, n);
            assertTrue(server.isMorePlaintextBuffered());
            assertEquals(1_500, server.recv(buf + 1_000, MEMORY_BUF_SIZE - 1_000));
            assertNativeBytes(data, buf);
        });
    }

    @Test
    public void testMemoryLimitOnStartFailsStart() throws Exception {
        // The start fails without a trace, so a second one on the same connection goes through.
        assertWithMemoryConnection(TlsFuzzSupport.newServerContext(), TLS_13, (client, server, transport, buf) -> {
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
            try {
                server.startTlsSession(null);
                fail("the start must fail");
            } catch (TlsSessionInitFailedException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "memory limit exceeded");
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertFalse(server.isTlsSessionStarted());
            assertEquals(0, transport.tlsMemory());
            server.startTlsSession(null);
            stepUntilClientFinished(client, server, buf);
            final var data = "second start".getBytes(StandardCharsets.UTF_8);
            client.write(data);
            assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
            assertNativeBytes(data, buf);
        });
    }

    @Test
    public void testMemoryLimitServesRecvWheneverLessMemoryDoes() throws Exception {
        // recv() needs room for the record it reads and for nothing else, whatever the caller's buffer and whatever
        // follows the record in the socket: it fails below the length of the longest record and works from there up.
        // The limit stays in place over all calls of a connection, as the server's does.
        // Each row: the protocol, the caller's buffer, the plaintext of the records the socket holds.
        final var rows = new Object[][]{
                {TLS_13, MEMORY_BUF_SIZE, new int[]{16_000}},
                {TLS_13, 900, new int[]{16_000}},
                {TLS_12, 900, new int[]{16_000}},
                {TLS_13, 900, new int[]{5_000, 5_000, 5_000, 5_000, 5_000, 5_000, 5_000, 5_000}},
                {TLS_13, MEMORY_BUF_SIZE, new int[]{5_000, 5_000, 5_000, 5_000, 5_000, 5_000, 5_000, 5_000}},
                {TLS_13, 900, new int[]{16_000, 16_000}},
                {TLS_13, 1, new int[]{300, 200}},
                // room for the plaintext of the first record, and less than the engine wants for it
                {TLS_13, 310, new int[]{300, 200}},
        };
        for (var row : rows) {
            final var protocol = (String) row[0];
            final var callerRoom = (int) row[1];
            final var sizes = (int[]) row[2];
            final var served = new StringBuilder();
            final var refused = new StringBuilder();
            final var longestRecord = new int[1];
            for (var step = -2; step <= 40; step++) {
                final var at = step;
                assertWithMemoryHandshake(-1, protocol, (client, server, transport, buf) -> {
                    var data = new byte[0];
                    for (var size : sizes) {
                        final var plain = pattern(size, data.length);
                        final var record = client.encrypt(plain);
                        assertEquals("one record", record.length, recordLength(record, 0));
                        longestRecord[0] = Math.max(longestRecord[0], record.length);
                        transport.toServer.append(record, 0, record.length);
                        data = concat(data, plain);
                    }
                    // the two steps before the sweep sit on either side of the least room that serves
                    final var headroom = at < 0 ? longestRecord[0] + at + 1 : at * 1_000;
                    var got = 0;
                    var n = 0;
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + headroom);
                    try {
                        for (var calls = 0; got < data.length; calls++) {
                            assertTrue("recv() makes no progress", calls < 100_000);
                            n = server.recv(buf + got, Math.min(callerRoom, MEMORY_BUF_SIZE - got));
                            if (n <= 0) {
                                break;
                            }
                            got += n;
                        }
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                    if (got == data.length) {
                        assertNativeBytes(data, buf);
                        served.append(headroom).append(' ');
                    } else {
                        assertEquals("the connection fails on its first record", 0, got);
                        assertEquals(-1, n);
                        assertFalse(server.isMorePlaintextBuffered());
                        refused.append(headroom).append(' ');
                    }
                    assertEquals(0, transport.tlsMemory());
                });
            }
            final var expectedServed = new StringBuilder();
            final var expectedRefused = new StringBuilder();
            for (var step = -2; step <= 40; step++) {
                final var headroom = step < 0 ? longestRecord[0] + step + 1 : step * 1_000;
                (headroom >= longestRecord[0] ? expectedServed : expectedRefused).append(headroom).append(' ');
            }
            final var message = protocol + ", caller's buffer of " + callerRoom + ", records of " + Arrays.toString(sizes);
            assertEquals("headrooms that serve: " + message, expectedServed.toString(), served.toString());
            assertEquals("headrooms that fail: " + message, expectedRefused.toString(), refused.toString());
        }
    }

    @Test
    public void testMemoryLimitServesSendWheneverLessMemoryDoes() throws Exception {
        // send() takes the room for a record and for the copy of its plaintext before it encrypts the record: for a
        // full record when the limit has room to spare for both, which is room for them and for the least that the
        // calls of a connection take together, and for a record of 2 KiB otherwise. It fails only below the room for
        // the short record, which is twice its plaintext and the overhead of a record, with nothing encrypted, and
        // works from there up, whatever the socket takes.
        // The limit stays in place over all calls of a connection, as the server's does.
        // Each row: the protocol, the bytes to send, the bytes the socket takes at first.
        final var rows = new Object[][]{
                {TLS_13, 16_000, 50L},
                {TLS_13, 16_000, 0L},
                {TLS_13, 16_000, Long.MAX_VALUE},
                {TLS_12, 16_000, 50L},
                {TLS_13, 100, 10L},
                {TLS_13, 2_048, 50L},
                {TLS_13, 40_000, 20_000L},
                {TLS_12, 40_000, Long.MAX_VALUE},
        };
        // what a record may add to its plaintext: the room of the longest record less 16 KiB
        final var recordOverhead = MAX_RECORD - 16_384;
        for (var row : rows) {
            final var protocol = (String) row[0];
            final var length = (int) row[1];
            final var budget = (long) row[2];
            final var shortRecord = Math.min(length, 2_048);
            final var leastRoom = 2 * shortRecord + recordOverhead;
            final var fullRecordRoom = Math.min(length, 16_384) + MAX_RECORD + MEMORY_RESERVE;
            final var headrooms = new IntList();
            for (var headroom = 0; headroom <= 60_000; headroom += 1_000) {
                headrooms.add(headroom);
            }
            headrooms.add(leastRoom - 1);
            headrooms.add(leastRoom);
            headrooms.add(fullRecordRoom - 1);
            headrooms.add(fullRecordRoom);
            for (int i = 0, k = headrooms.size(); i < k; i++) {
                final var headroom = headrooms.getQuick(i);
                final var message = protocol + ", " + length + " bytes, the socket takes " + budget + ", headroom=" + headroom;
                assertWithMemoryHandshake(-1, protocol, (client, server, transport, buf) -> {
                    final var wireBefore = client.wireSize();
                    final var sentBefore = transport.toClient.totalWritten;
                    final var data = pattern(length, 0);
                    putBytes(buf, data);
                    transport.sendBudget = budget;
                    var sent = 0;
                    var n = 0;
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + headroom);
                    try {
                        for (var calls = 0; sent < length; calls++) {
                            assertTrue(message, calls < 100);
                            n = server.send(buf + sent, length - sent);
                            if (n < 0) {
                                break;
                            }
                            sent += n;
                            transport.sendBudget = Long.MAX_VALUE;
                        }
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                    if (headroom < leastRoom) {
                        assertEquals(message, -1, n);
                        assertEquals(message, 0, sent);
                        assertEquals("nothing is encrypted: " + message, sentBefore, transport.toClient.totalWritten);
                        assertEquals(message, 0, transport.tlsMemory());
                        return;
                    }
                    assertEquals(message, length, sent);
                    assertEquals(message, 0, transport.tlsMemory());
                    client.pump();
                    client.assertHealthy();
                    assertArrayEquals(message, data, client.plaintext());
                    // each record is a full one when the limit has room to spare for it and its copy, and a short one
                    // otherwise
                    final var fullRecord = protocol.equals(TLS_13) ? MAX_RECORD_PLAINTEXT : 16_384;
                    var expectedRecords = 0;
                    for (var left = length; left > 0; expectedRecords++) {
                        left -= Math.min(left, Math.min(left, 16_384) + MAX_RECORD + MEMORY_RESERVE <= headroom ? fullRecord : 2_048);
                    }
                    assertEquals(message, expectedRecords, countRecords(client.wire(), wireBefore));
                });
            }
        }
    }

    @Test
    public void testMemoryLimitServesInterleavedCallsFromLeastRoom() throws Exception {
        // recv() and send() take turns in random order while records wait in the socket, which takes a random part of
        // what each send() writes. The limit stays in place over all calls and leaves room for the least the calls
        // take together, or a random amount more: the longest record that arrives, and a short record on its way out
        // with the copy of its plaintext. Every connection is served.
        final var rnd = TestUtils.generateRandom(LOG);
        final var recordOverhead = MAX_RECORD - 16_384;
        final var recvBufSize = 20_000;
        for (var i = 0; i < 300; i++) {
            final var iteration = i;
            final var protocol = rnd.nextBoolean() ? TLS_12 : TLS_13;
            assertWithMemoryHandshake(-1, protocol, (client, server, transport, buf) -> {
                var up = new byte[0];
                var longestRecord = 0;
                for (int r = 0, records = 1 + rnd.nextInt(8); r < records; r++) {
                    final var plain = pattern(Math.min(randomLength(rnd), protocol.equals(TLS_13) ? MAX_RECORD_PLAINTEXT : 16_384), r);
                    final var record = client.encrypt(plain);
                    assertEquals("one record", record.length, recordLength(record, 0));
                    longestRecord = Math.max(longestRecord, record.length);
                    transport.toServer.append(record, 0, record.length);
                    up = concat(up, plain);
                }
                final var down = pattern(randomLength(rnd) + (rnd.nextBoolean() ? 20_000 : 0), 9);
                putBytes(buf, down);
                final var leastRoom = longestRecord + 2 * Math.min(down.length, 2_048) + recordOverhead;
                final var headroom = leastRoom + switch (rnd.nextInt(4)) {
                    case 0 -> 0;
                    case 1 -> rnd.nextInt(400);
                    case 2 -> rnd.nextInt(20_000);
                    default -> rnd.nextInt(70_000);
                };
                final var maxCallerRoom = switch (rnd.nextInt(3)) {
                    case 0 -> 64;
                    case 1 -> 2_000;
                    default -> recvBufSize;
                };
                final var message = "iteration " + iteration + ", " + protocol + ", " + up.length + " bytes in, the longest record of "
                        + longestRecord + ", " + down.length + " bytes out, headroom=" + headroom + ", caller's buffer of up to " + maxCallerRoom;
                final var recvBuf = Unsafe.malloc(recvBufSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + headroom);
                try {
                    var got = 0;
                    var sent = 0;
                    for (var calls = 0; got < up.length || sent < down.length; calls++) {
                        assertTrue("no progress: " + message, calls < 1_000_000);
                        if (got < up.length && (sent == down.length || rnd.nextBoolean())) {
                            final var n = server.recv(recvBuf, 1 + rnd.nextInt(maxCallerRoom));
                            assertTrue("recv() returned " + n + " at " + got + ": " + message, n > 0 && got + n <= up.length);
                            assertNativeBytes(Arrays.copyOfRange(up, got, got + n), recvBuf);
                            got += n;
                        } else {
                            transport.sendBudget = switch (rnd.nextInt(4)) {
                                case 0 -> 0;
                                case 1 -> 50;
                                case 2 -> rnd.nextInt(20_000);
                                default -> Long.MAX_VALUE;
                            };
                            final var n = server.send(buf + sent, rnd.nextInt(4) == 0 ? 1 + rnd.nextInt(down.length - sent) : down.length - sent);
                            assertTrue("send() returned " + n + " at " + sent + ": " + message, n >= 0);
                            sent += n;
                        }
                    }
                    transport.sendBudget = Long.MAX_VALUE;
                    if (server.wantsTlsWrite()) {
                        assertEquals(message, 0, server.tlsIO(Socket.WRITE_FLAG));
                    }
                } finally {
                    Unsafe.setRssMemLimit(0);
                    Unsafe.free(recvBuf, recvBufSize, MemoryTag.NATIVE_DEFAULT);
                }
                assertEquals(message, 0, transport.tlsMemory());
                client.pump();
                client.assertHealthy();
                assertArrayEquals(message, down, client.plaintext());
            });
        }
    }

    @Test
    public void testMemoryLimitServesKeyUpdateAheadOfRecordsWheneverLessMemoryDoes() throws Exception {
        // One read may bring a key update together with as many records as the buffer takes. The answer to the key
        // update needs its room all the same, so the connection needs room for the answer and one record, and works
        // with any more than that. The steps are short: a buffer that the limit just allows leaves the answer no room.
        final var recordSize = 1_000;
        final var records = 60;
        final var data = pattern(records * recordSize, 3);
        assertServedFromLeastRoom("a key update ahead of " + records + " records", TLS_13, 34_000, 100,
                (client, server, transport, buf) -> {
                    client.keyUpdate();
                    var longestRecord = 0;
                    for (var i = 0; i < records; i++) {
                        final var record = client.encrypt(Arrays.copyOfRange(data, i * recordSize, (i + 1) * recordSize));
                        assertEquals("one record", record.length, recordLength(record, 0));
                        longestRecord = Math.max(longestRecord, record.length);
                        transport.toServer.append(record, 0, record.length);
                    }
                    // the answer is a key update, too, and waits for the socket while the records are read
                    return new int[]{longestRecord + KEY_UPDATE_SIZE, longestRecord + KEY_UPDATE_SIZE};
                },
                (client, server, transport, buf) -> {
                    if (!recvAll(server, buf, data.length, MEMORY_BUF_SIZE)) {
                        return false;
                    }
                    assertNativeBytes(data, buf);
                    assertTrue("the answer is due", server.wantsTlsWrite());
                    assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                    client.pump();
                    client.assertHealthy();
                    return true;
                });
    }

    @Test
    public void testMemoryLimitServesRecvBehindKeyUpdateWheneverLessMemoryDoes() throws Exception {
        // The socket holds a record, a key update and another record. The answer to the key update waits for the
        // socket while the second record is read, so the connection cannot work without room for that record and for
        // the answer, which is a key update, too. It works with room for a record and for what the socket sets aside
        // for an answer before it knows the answer's length, and with any more than that, whatever the caller's
        // buffer.
        // Each row: the caller's buffer, the plaintext of each record.
        final var rows = new int[][]{
                {900, 16_000},
                {16_000, 16_000},
                {MEMORY_BUF_SIZE, 16_000},
                {900, MAX_RECORD_PLAINTEXT},
                {16_000, MAX_RECORD_PLAINTEXT},
                {900, 2_048},
                {MEMORY_BUF_SIZE, 5_000},
        };
        for (var row : rows) {
            final var callerRoom = row[0];
            final var recordSize = row[1];
            final var data = pattern(2 * recordSize, 5);
            assertServedFromLeastRoom("caller's buffer of " + callerRoom + ", records of " + recordSize, TLS_13, 50_000, 250,
                    (client, server, transport, buf) -> {
                        var longestRecord = 0;
                        for (var i = 0; i < 2; i++) {
                            final var record = client.encrypt(Arrays.copyOfRange(data, i * recordSize, (i + 1) * recordSize));
                            assertEquals("one record", record.length, recordLength(record, 0));
                            longestRecord = Math.max(longestRecord, record.length);
                            transport.toServer.append(record, 0, record.length);
                            if (i == 0) {
                                client.keyUpdate();
                            }
                        }
                        return new int[]{longestRecord + KEY_UPDATE_SIZE, longestRecord + MAX_RECORD - 16_384};
                    },
                    (client, server, transport, buf) -> {
                        if (!recvAll(server, buf, data.length, callerRoom)) {
                            return false;
                        }
                        assertNativeBytes(data, buf);
                        assertTrue("the answer is due", server.wantsTlsWrite());
                        assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                        client.pump();
                        client.assertHealthy();
                        return true;
                    });
        }
    }

    @Test
    public void testMemoryLimitServesRecvBehindShortWriteWheneverLessMemoryDoes() throws Exception {
        // send() leaves a record that the socket took 50 bytes of, with the copy of its plaintext. A record arrives
        // and is read before the socket takes the rest. What send() leaves counts for recv(): the connection needs
        // room for a short record less those 50 bytes, for its copy and for the record that arrives, and works with
        // any more than that. A full record, which takes more, goes out only when the limit has room to spare.
        // Each row: the protocol, the bytes to send, the caller's buffer for recv(), the plaintext of the record that
        // arrives.
        final var rows = new Object[][]{
                {TLS_13, 16_000, MEMORY_BUF_SIZE, 16_000},
                {TLS_12, 16_000, MEMORY_BUF_SIZE, 16_000},
                {TLS_13, 16_000, 900, 16_000},
                {TLS_13, 40_000, 900, 16_000},
                {TLS_12, 40_000, MEMORY_BUF_SIZE, 16_000},
                {TLS_13, 100, 900, 16_000},
                {TLS_13, 2_048, MEMORY_BUF_SIZE, 16_000},
                {TLS_13, 16_000, 900, 100},
        };
        final var taken = 50;
        final var recordOverhead = MAX_RECORD - 16_384;
        for (var row : rows) {
            final var protocol = (String) row[0];
            final var length = (int) row[1];
            final var callerRoom = (int) row[2];
            final var down = pattern(length, 0);
            final var up = pattern((int) row[3], 9);
            final var message = protocol + ", " + length + " bytes to send, caller's buffer of " + callerRoom + ", a record of " + up.length;
            assertServedFromLeastRoom(message, protocol, 60_000, 500,
                    (client, server, transport, buf) -> {
                        final var record = client.encrypt(up);
                        assertEquals("one record", record.length, recordLength(record, 0));
                        transport.toServer.append(record, 0, record.length);
                        // both sides add the same to the plaintext of a record
                        final var shortRecord = Math.min(length, 2_048);
                        final var unsent = shortRecord + record.length - up.length - taken;
                        final var room = Math.max(2 * shortRecord + recordOverhead, unsent + shortRecord + record.length);
                        return new int[]{room, room};
                    },
                    (client, server, transport, buf) -> {
                        putBytes(buf, down);
                        transport.sendBudget = taken;
                        var sent = server.send(buf, length);
                        if (sent < 0) {
                            assertEquals("nothing is encrypted", taken, transport.sendBudget);
                            return false;
                        }
                        assertTrue("the record waits for the socket", server.wantsTlsWrite());
                        final var upBuf = buf + length;
                        if (!recvAll(server, upBuf, up.length, Math.min(callerRoom, MEMORY_BUF_SIZE - length))) {
                            return false;
                        }
                        assertNativeBytes(up, upBuf);
                        transport.sendBudget = Long.MAX_VALUE;
                        for (var calls = 0; sent < length; calls++) {
                            assertTrue("send() makes no progress", calls < 100);
                            final var n = server.send(buf + sent, length - sent);
                            assertTrue("send() fails with less held than before: " + n, n >= 0);
                            sent += n;
                        }
                        assertEquals(0, transport.tlsMemory());
                        client.pump();
                        client.assertHealthy();
                        assertArrayEquals(down, client.plaintext());
                        return true;
                    });
        }
    }

    @Test
    public void testMemoryLimitServesSendBehindBufferedRecordsWheneverLessMemoryDoes() throws Exception {
        // The caller reads 100 bytes of the many records in the socket and then sends. What recv() leaves counts for
        // send(): the connection needs room for the rest of the first record's plaintext and for a short record with
        // its copy, and works with any more than that. recv() reads further records ahead only when the limit has room
        // to spare.
        final var recordSize = 1_000;
        final var records = 30;
        final var callerRoom = 100;
        final var up = pattern(records * recordSize, 3);
        final var down = pattern(2_048, 4);
        final var recordOverhead = MAX_RECORD - 16_384;
        for (var protocol : new String[]{TLS_12, TLS_13}) {
            assertServedFromLeastRoom(protocol, protocol, 40_000, 250,
                    (client, server, transport, buf) -> {
                        for (var i = 0; i < records; i++) {
                            final var record = client.encrypt(Arrays.copyOfRange(up, i * recordSize, (i + 1) * recordSize));
                            assertEquals("one record", record.length, recordLength(record, 0));
                            transport.toServer.append(record, 0, record.length);
                        }
                        final var room = recordSize - callerRoom + 2 * down.length + recordOverhead;
                        return new int[]{room, room};
                    },
                    (client, server, transport, buf) -> {
                        final var first = server.recv(buf, callerRoom);
                        if (first < 0) {
                            return false;
                        }
                        assertEquals(callerRoom, first);
                        final var downBuf = buf + up.length;
                        putBytes(downBuf, down);
                        final var sent = server.send(downBuf, down.length);
                        if (sent < 0) {
                            return false;
                        }
                        assertEquals(down.length, sent);
                        assertTrue("recv() fails with less held than before", recvAll(server, buf + first, up.length - first, callerRoom));
                        assertNativeBytes(up, buf);
                        assertEquals(0, transport.tlsMemory());
                        client.pump();
                        client.assertHealthy();
                        assertArrayEquals(down, client.plaintext());
                        return true;
                    });
        }
    }

    @Test
    public void testMorePlaintextIsReportedForWholeRecordsOnly() throws Exception {
        // One read brings a record that fills the caller's buffer and the start of the next. Unreported, a whole
        // record would stay where it is, as the socket has nothing left to read; a part of one is nothing recv()
        // could act on, and the socket reports the rest of it.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var first = pattern(100, 0);
            final var second = pattern(50, 100);
            final var secondRecordLength = second.length + JDK_RECORD_OVERHEAD;
            for (var arrived : new int[]{0, 1, 4, 5, 6, secondRecordLength - 1, secondRecordLength}) {
                final var isWhole = arrived == secondRecordLength;
                client.write(first);
                final var record = client.encrypt(second);
                assertEquals(secondRecordLength, record.length);
                transport.toServer.append(record, 0, arrived);
                assertEquals(first.length, server.recv(buf, first.length));
                assertNativeBytes(first, buf);
                assertEquals("arrived=" + arrived, isWhole, server.isMorePlaintextBuffered());
                assertEquals(arrived, transport.tlsMemory());
                // a call without room for plaintext changes nothing
                assertEquals(0, server.recv(buf, 0));
                assertEquals(isWhole, server.isMorePlaintextBuffered());
                if (isWhole) {
                    final var callsBefore = transport.recvCalls;
                    assertEquals(second.length, server.recv(buf, second.length));
                    assertEquals("the record is there already", callsBefore, transport.recvCalls);
                } else {
                    assertEquals("the record is not complete", 0, server.recv(buf, MEMORY_BUF_SIZE));
                    assertFalse(server.isMorePlaintextBuffered());
                    transport.toServer.append(record, arrived, record.length - arrived);
                    assertEquals(second.length, server.recv(buf, MEMORY_BUF_SIZE));
                }
                assertNativeBytes(second, buf);
                assertFalse(server.isMorePlaintextBuffered());
                assertEquals(0, transport.tlsMemory());
            }
        });
    }

    @Test
    public void testPartialClientHelloWaitsForMore() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                final var clientFd = connectRaw();
                final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                try {
                    // the first 5 bytes of a TLS record header announcing a 512 byte ClientHello
                    sendRaw(clientFd, new byte[]{0x16, 0x03, 0x01, 0x02, 0x00});
                    tlsSocket.startTlsSession(null);
                    assertTrue(tlsSocket.isHandshakeInProgress());
                    final var buf = Unsafe.malloc(64, MemoryTag.NATIVE_DEFAULT);
                    try {
                        // however much of the partial record has arrived, recv() waits for the rest
                        assertEquals(0, tlsSocket.recv(buf, 64));
                        sendRaw(clientFd, new byte[]{0x01, 0x00});
                        assertEquals(0, tlsSocket.recv(buf, 64));
                        assertTrue(tlsSocket.isHandshakeInProgress());
                        Net.close(clientFd);
                        assertEquals(-1, recvUntilNonZero(tlsSocket, buf, 64));
                    } finally {
                        Unsafe.free(buf, 64, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    tlsSocket.close();
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testPartialRecordHoldsMemoryInProportionToItsBytes() throws Exception {
        // The memory follows the bytes that have arrived, not the length the record claims
        final var claimedMaximum = Arrays.copyOf(forgedRecord(MAX_RECORD - 5), MAX_RECORD - 1);
        for (var bufferLen : new int[]{1, 100, MEMORY_BUF_SIZE}) {
            for (var protocol : new String[]{TLS_12, TLS_13}) {
                assertWithMemoryHandshake(-1, protocol, (client, server, transport, buf) -> {
                    final var data = pattern(MAX_RECORD_PLAINTEXT, 0);
                    final var record = client.encrypt(data);
                    var arrived = 0;
                    for (var cut : new int[]{1, 4, 5, 6, 1_000, record.length - 1}) {
                        transport.toServer.append(record, arrived, cut - arrived);
                        arrived = cut;
                        for (var i = 0; i < 2; i++) {
                            assertEquals(0, server.recv(buf, bufferLen));
                            assertFalse(server.isMorePlaintextBuffered());
                            assertHeldForPartialRecord(arrived, transport.tlsMemory());
                        }
                    }
                    transport.toServer.append(record, arrived, record.length - arrived);
                    final var received = new ByteArrayOutputStream();
                    do {
                        final var n = server.recv(buf, bufferLen);
                        assertTrue(n > 0);
                        appendBytes(received, buf, n);
                    } while (server.isMorePlaintextBuffered());
                    assertArrayEquals(data, received.toByteArray());
                    assertEquals(0, transport.tlsMemory());

                    // the longest record the engine takes, which never completes
                    arrived = 0;
                    for (var cut : new int[]{5, 10_000, claimedMaximum.length}) {
                        transport.toServer.append(claimedMaximum, arrived, cut - arrived);
                        arrived = cut;
                        assertEquals(0, server.recv(buf, bufferLen));
                        assertFalse(server.isMorePlaintextBuffered());
                        assertHeldForPartialRecord(arrived, transport.tlsMemory());
                    }
                });
            }
        }
    }

    @Test
    public void testPartialRecordWaitsForRest() throws Exception {
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, null, (client, server, buf) -> {
            final var plain = "split across two writes".getBytes(StandardCharsets.UTF_8);
            final var record = client.encrypt(plain);
            client.writeRaw(Arrays.copyOf(record, 7));
            assertEquals(0, server.recv(buf, 4096));
            assertFalse(server.isMorePlaintextBuffered());
            client.writeRaw(Arrays.copyOfRange(record, 7, record.length));
            final var n = recvUntilNonZero(server, buf, 4096);
            assertEquals(plain.length, n);
            for (var i = 0; i < n; i++) {
                assertEquals(plain[i], Unsafe.getUnsafe().getByte(buf + i));
            }
        });
    }

    @Test
    public void testPlaintextRecvBeforeHandshake() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                final var clientFd = connectRaw();
                try {
                    final var tlsSocket = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                    assertTrue("supportsTls should be true", tlsSocket.supportsTls());
                    assertFalse("session not started yet", tlsSocket.isTlsSessionStarted());
                    // Send plaintext from client before TLS handshake (this is what PGWire does with SSLRequest)
                    final var msg = new byte[]{0x00, 0x00, 0x00, 0x08, 0x04, (byte) 0xd2, 0x16, 0x2f};
                    sendRaw(clientFd, msg);
                    final var recvBuf = Unsafe.malloc(256, MemoryTag.NATIVE_DEFAULT);
                    try {
                        var received = 0;
                        final var deadline = System.nanoTime() + TIMEOUT_NANOS;
                        while (received < msg.length) {
                            assertTrue("timed out waiting for the plaintext", System.nanoTime() < deadline);
                            final var n = tlsSocket.recv(recvBuf + received, 256 - received);
                            assertTrue(n >= 0);
                            received += n;
                        }
                        assertEquals(msg.length, received);
                        for (var i = 0; i < msg.length; i++) {
                            assertEquals(msg[i], Unsafe.getUnsafe().getByte(recvBuf + i));
                        }
                        // plaintext send works too, and the dispatcher hooks are inert
                        assertEquals(1, tlsSocket.send(recvBuf, 1));
                        assertEquals(0, tlsSocket.tlsIO(Socket.WRITE_FLAG | Socket.READ_FLAG));
                        assertFalse(tlsSocket.wantsTlsWrite());
                        assertEquals(0, tlsSocket.shutdown(Net.SHUT_WR));
                    } finally {
                        Unsafe.free(recvBuf, 256, MemoryTag.NATIVE_DEFAULT);
                    }
                    tlsSocket.close();
                } finally {
                    Net.close(clientFd);
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testRecordHeaderTheEngineRefusesFailsRecvAtOnce() throws Exception {
        // Five bytes are enough to refuse a record longer than any the engine takes, or one of a version below
        // SSL 3.0: recv() does not wait for the rest.
        final byte[][] headers = {
                {0x17, 0x03, 0x03, 0x41, 0x41}, // one byte longer than the longest record
                {0x17, 0x03, 0x03, (byte) 0xff, (byte) 0xff},
                {0x17, 0x02, 0x03, 0x00, 0x20},
        };
        for (var header : headers) {
            for (var bufferLen : new int[]{1, MEMORY_BUF_SIZE}) {
                assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
                    transport.toServer.append(header, 0, header.length);
                    assertEquals(-1, server.recv(buf, bufferLen));
                });
            }
        }
    }

    @Test
    public void testRecvDecryptsEveryBufferedRecordWithoutFurtherReads() throws Exception {
        for (var protocol : new String[]{TLS_12, TLS_13}) {
            assertWithMemoryHandshake(-1, protocol, (client, server, transport, buf) -> {
                for (var records : new int[]{1, 2, 100, 1_000}) {
                    final var expected = new ByteArrayOutputStream();
                    for (var i = 0; i < records; i++) {
                        final var data = pattern(1 + i % 30, i);
                        client.write(data);
                        expected.writeBytes(data);
                    }
                    // after the short reads before it, a read asks for one record's worth; when that much is there,
                    // the next one asks for more
                    final var expectedReads = transport.toServer.available() < MAX_RECORD ? 1 : 2;
                    final var callsBefore = transport.recvCalls;
                    assertEquals(expected.size(), server.recv(buf, MEMORY_BUF_SIZE));
                    assertNativeBytes(expected.toByteArray(), buf);
                    assertEquals("reads for " + records + " records", expectedReads, transport.recvCalls - callsBefore);
                    assertFalse(server.isMorePlaintextBuffered());
                }
            });
        }
    }

    @Test
    public void testRecvDoesNotMoveBufferedRecords() throws Exception {
        // Where the engine finds each record tells what recv() moved: a record that starts where the one before it
        // ended was left in place. Ahead of a read only the part of a record at the end moves. A caller whose buffer
        // fills up leaves at most one record's worth of whole records, which move once, when the call returns.
        for (var isRoomForAll : new boolean[]{true, false}) {
            final var engine = new ScriptedEngine();
            assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
                final var state = new int[2]; // where the last record ended, and the bytes behind it
                final var moved = new long[1];
                engine.unwrapStep = (delegate, src, dst) -> {
                    if (src.position() != state[0]) {
                        assertEquals("bytes move to the front of the buffer only", 0, src.position());
                        moved[0] += state[1];
                    }
                    final var result = delegate.unwrap(src, dst);
                    state[0] = src.position();
                    state[1] = src.remaining();
                    return result;
                };
                final var expected = new ByteArrayOutputStream();
                for (var i = 0; i < 10_000; i++) {
                    final var data = pattern(1 + i % 200, i);
                    client.write(data);
                    expected.writeBytes(data);
                }
                final var bigBufLen = isRoomForAll ? transport.toServer.available() : MEMORY_BUF_SIZE;
                final var bigBuf = Unsafe.malloc(bigBufLen, MemoryTag.NATIVE_DEFAULT);
                try {
                    final var readsBefore = transport.recvCalls;
                    final var received = new ByteArrayOutputStream();
                    var calls = 0;
                    while (transport.toServer.available() > 0 || server.isMorePlaintextBuffered()) {
                        final var n = server.recv(bigBuf, bigBufLen);
                        assertTrue(n > 0);
                        appendBytes(received, bigBuf, n);
                        calls++;
                    }
                    assertArrayEquals(expected.toByteArray(), received.toByteArray());
                    final var reads = transport.recvCalls - readsBefore;
                    final var longestRecord = 200 + JDK_RECORD_OVERHEAD;
                    final var limit = (long) reads * longestRecord + (isRoomForAll ? 0 : (long) calls * MAX_RECORD);
                    assertTrue("moved " + moved[0] + " bytes, limit " + limit, moved[0] < limit);
                } finally {
                    Unsafe.free(bigBuf, bigBufLen, MemoryTag.NATIVE_DEFAULT);
                }
            });
        }
    }

    @Test
    public void testRecvKeepsBufferWhileRecordArrivesInPieces() throws Exception {
        // A full record in network segments: once a quarter of the buffer is taken, the pieces find it in place.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var segment = 1_448;
            final var data = pattern(MAX_RECORD_PLAINTEXT, 0);
            for (var round = 0; round < 3; round++) {
                final var record = client.encrypt(data);
                for (var lo = 0; lo + segment < record.length; lo += segment) {
                    transport.toServer.append(record, lo, segment);
                    assertEquals(0, server.recv(buf, MEMORY_BUF_SIZE));
                    final var arrived = lo + segment;
                    assertEquals("arrived=" + arrived, arrived > MAX_RECORD / 4 ? MAX_RECORD : arrived, transport.tlsMemory());
                }
                final var rest = record.length % segment;
                transport.toServer.append(record, record.length - rest, rest);
                assertEquals(data.length, server.recv(buf, MEMORY_BUF_SIZE));
                assertNativeBytes(data, buf);
                assertEquals(0, transport.tlsMemory());
            }
        });
    }

    @Test
    public void testRecvReadSizeFollowsTraffic() throws Exception {
        // Small messages get a buffer of one record. When bulk data follows, the reads grow to the full size at once.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            for (var round = 0; round < 3; round++) {
                for (var i = 0; i < 3; i++) {
                    client.write(new byte[]{1});
                    assertEquals(1, server.recv(buf, MEMORY_BUF_SIZE));
                }
                client.write(new byte[]{1});
                transport.maxTlsMemory = 0;
                assertEquals(1, server.recv(buf, MEMORY_BUF_SIZE));
                assertEquals(MAX_RECORD, transport.maxTlsMemory);

                final var data = pattern(16 * MAX_RECORD_PLAINTEXT, 0);
                client.write(data);
                final var wireSize = transport.toServer.available();
                final var bigBuf = Unsafe.malloc(wireSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    final var callsBefore = transport.recvCalls;
                    assertEquals(data.length, server.recv(bigBuf, wireSize));
                    assertNativeBytes(data, bigBuf);
                    assertEquals(MAX_READ, transport.maxTlsMemory);
                    final var reads = transport.recvCalls - callsBefore;
                    assertTrue("reads=" + reads, reads <= 3 + wireSize / (MAX_READ - MAX_RECORD));
                } finally {
                    Unsafe.free(bigBuf, wireSize, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testRecvReadsManyRecordsPerCallFromFullSocket() throws Exception {
        // A bulk stream of full records, and a caller with room for all of it: every read takes as much as the
        // input buffer may hold, until the room that is left limits it.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var records = 256;
            final var data = pattern(records * MAX_RECORD_PLAINTEXT, 0);
            client.write(data);
            final var wireSize = transport.toServer.available();
            final var bigBuf = Unsafe.malloc(wireSize, MemoryTag.NATIVE_DEFAULT);
            try {
                final var callsBefore = transport.recvCalls;
                assertEquals(data.length, server.recv(bigBuf, wireSize));
                assertNativeBytes(data, bigBuf);
                final var reads = transport.recvCalls - callsBefore;
                assertTrue("reads=" + reads, reads <= 1 + wireSize / (MAX_READ - MAX_RECORD));
            } finally {
                Unsafe.free(bigBuf, wireSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testRenegotiationAfterTls12HandshakeFailsInsteadOfSpinning() throws Exception {
        // A ClientHello after the handshake leaves the engine waiting for a delegated task; recv() and send() used
        // to spin forever on such a connection. Anyone who can complete a handshake could trigger it.
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, "TLSv1.2", (client, server, buf) -> {
            client.startNewHandshake();
            client.writeRaw(client.encrypt("after renegotiation".getBytes(StandardCharsets.UTF_8)));
            assertEquals(-1, recvUntilNonZero(server, buf, 4096));
            assertEquals(-1, server.send(buf, 16));
        });
    }

    @Test
    public void testResumedTls12HandshakeCompletesOnClientFinished() throws Exception {
        // In an abbreviated (resumed) TLS 1.2 handshake the client's Finished is the last message: the server
        // completes the handshake when it unwraps it, with nothing left to send.
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var clientContext = trustAllContext();
            final var serverFd = listen();
            byte[] firstSessionId = null;
            try {
                for (var connection = 0; connection < 2; connection++) {
                    try (var client = new EngineClient(boundPort, "TLSv1.2", clientContext)) {
                        final var server = acceptTls(serverFd, NetworkFacadeImpl.INSTANCE, sslContext);
                        final var buf = Unsafe.malloc(4096, MemoryTag.NATIVE_DEFAULT);
                        try {
                            server.startTlsSession(null);
                            final var deadline = System.nanoTime() + TIMEOUT_NANOS;
                            while (!client.isHandshakeDone() || server.isHandshakeInProgress()) {
                                assertTrue("handshake timed out", System.nanoTime() < deadline);
                                client.stepHandshake();
                                assertEquals(0, server.recv(buf, 4096));
                                if (server.wantsTlsWrite()) {
                                    assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                                }
                            }
                            if (connection == 0) {
                                firstSessionId = client.sessionId();
                            } else {
                                assertArrayEquals("the second connection must resume the session", firstSessionId, client.sessionId());
                            }
                            final var plain = ("connection " + connection).getBytes(StandardCharsets.UTF_8);
                            client.writeRaw(client.encrypt(plain));
                            assertEquals(plain.length, recvUntilNonZero(server, buf, 4096));
                        } finally {
                            Unsafe.free(buf, 4096, MemoryTag.NATIVE_DEFAULT);
                            server.close();
                        }
                    }
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testReusedSocketStartsClean() throws Exception {
        // A connection closes with bytes in every buffer: plaintext its caller had no room for, part of a record,
        // ciphertext the socket did not take, and the plaintext of the short write. The next connection of the same
        // socket object sees none of it.
        TestUtils.assertMemoryLeak(() -> {
            final var serverContext = TlsFuzzSupport.newServerContext();
            final var transport = new MemoryTransport();
            final var server = new JavaTlsServerSocket(transport, LOG, serverContext);
            final var buf = Unsafe.malloc(MEMORY_BUF_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                for (var connection = 0; connection < 3; connection++) {
                    transport.reset();
                    final var client = new MemoryClient(TlsFuzzSupport.newTrustAllContext(), transport, TLS_13);
                    server.of(MEMORY_FD);
                    assertFalse(server.isMorePlaintextBuffered());
                    assertFalse(server.wantsTlsWrite());
                    server.startTlsSession(null);
                    stepUntilClientFinished(client, server, buf);
                    final var data = pattern(1_000, connection);
                    client.write(data);
                    assertEquals(10, server.recv(buf, 10));
                    assertNativeBytes(Arrays.copyOf(data, 10), buf);
                    client.pump();
                    client.assertHealthy();
                    final var partial = client.encrypt(data);
                    transport.toServer.append(partial, 0, 500);
                    assertEquals(data.length - 10, server.recv(buf, MEMORY_BUF_SIZE));
                    transport.toServer.append(partial, 500, partial.length - 500);
                    assertEquals(20, server.recv(buf, 20));
                    assertTrue(server.isMorePlaintextBuffered());
                    transport.sendBudget = 10;
                    putBytes(buf, data);
                    assertEquals(0, server.send(buf, data.length));
                    assertTrue(server.wantsTlsWrite());
                    assertTrue(transport.tlsMemory() > 0);
                    server.close();
                    assertEquals(0, transport.tlsMemory());
                    assertFalse(server.isMorePlaintextBuffered());
                    assertFalse(server.wantsTlsWrite());
                }
            } finally {
                Unsafe.free(buf, MEMORY_BUF_SIZE, MemoryTag.NATIVE_DEFAULT);
                server.close();
            }
            assertEquals(3, transport.closeCalls);
        });
    }

    @Test
    public void testSendAfterFailedRecordSendsAlert() throws Exception {
        // A record that fails authentication leaves the engine closed with a fatal alert to send. send() wraps the
        // alert instead of the caller's data and reports the closed engine, and close() delivers the alert, so the
        // client learns why the connection ended.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var record = client.encrypt("tampered".getBytes(StandardCharsets.UTF_8));
            record[record.length - 1] ^= 1; // breaks the record's authentication tag
            transport.toServer.append(record, 0, record.length);
            assertEquals(-1, server.recv(buf, MEMORY_BUF_SIZE));
            putBytes(buf, pattern(16, 0));
            assertEquals(-1, server.send(buf, 16));
            server.close();
            client.pump();
            assertNotNull("the client must learn why the connection ended", client.failure);
            TestUtils.assertContains(client.failure.getMessage(), "Received fatal alert: bad_record_mac");
            assertEquals("the caller's data never reaches the client", 0, client.plaintext().length);
        });
    }

    @Test
    public void testSendAfterPeerCloseNotifyFails() throws Exception {
        // TLS 1.2 closes the outbound side when the peer's close_notify arrives
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, "TLSv1.2", (client, server, buf) -> {
            client.writeRaw(client.closeNotify());
            assertEquals(-1, recvUntilNonZero(server, buf, 4096));
            assertEquals(-1, server.send(buf, 16));
        });
    }

    @Test
    public void testSendAfterShortWriteFailsWhenPeerLeftBeforeFlush() throws Exception {
        // The peer leaves while part of the record is still queued: it can never decrypt these bytes, so no
        // later send() may report them, however often the caller presents them again.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var data = pattern(100, 0);
            putBytes(buf, data);
            transport.sendBudget = 10;
            assertEquals(0, server.send(buf, data.length));
            assertTrue(server.wantsTlsWrite());

            transport.sendErrorCode = Net.EPEERDISCONNECT;
            assertEquals(Net.EPEERDISCONNECT, server.send(buf, data.length));
            assertEquals(Net.EPEERDISCONNECT, server.send(buf, 40));
            client.pump();
            client.assertHealthy();
            assertEquals("the peer cannot read a record it has in part", 0, client.plaintext().length);
        });
    }

    @Test
    public void testSendAfterShortWriteMustPresentTheSameBytes() throws Exception {
        // After a short write the record is encrypted and partly on the wire: the caller must present the same
        // bytes again. Different bytes would land behind what the peer already has, so send() fails instead.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var first = pattern(100, 0);
            putBytes(buf, first);
            transport.sendBudget = 10;
            assertEquals("a record the socket took in part reports no plaintext", 0, server.send(buf, first.length));
            assertTrue(server.wantsTlsWrite());
            transport.sendBudget = Long.MAX_VALUE;
            final var other = first.clone();
            other[other.length - 1] ^= 1;
            putBytes(buf, other);
            assertEquals(-1, server.send(buf, other.length));
            client.pump();
            client.assertHealthy();
            assertArrayEquals("the peer gets the bytes that were encrypted", first, client.plaintext());
        });
    }

    @Test
    public void testSendAfterShortWriteReportsBytesSentBeforePeerLeft() throws Exception {
        // A short write encrypts a record without reporting its plaintext, and tlsIO() then sends the rest of the
        // record. The caller learns of these bytes when it presents them again. By then they are on the wire,
        // whatever became of the peer since: send() reports them without touching the transport, as a plain
        // socket reports what the kernel took ahead of a reset. The first write of new bytes is the one that fails.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var first = pattern(100, 0);
            putBytes(buf, first);
            transport.sendBudget = 10;
            assertEquals("a record the socket took in part reports no plaintext", 0, server.send(buf, first.length));
            assertTrue(server.wantsTlsWrite());
            transport.sendBudget = Long.MAX_VALUE;
            assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
            assertFalse(server.wantsTlsWrite());
            client.pump();
            client.assertHealthy();
            assertArrayEquals("the peer has the bytes before send() reports them", first, client.plaintext());
            final var wireSize = transport.toClient.totalWritten;

            // the peer leaves: every write fails from here on
            transport.sendErrorCode = Net.EPEERDISCONNECT;
            assertEquals("the head of the record that was sent", 40, server.send(buf, 40));
            putBytes(buf, Arrays.copyOfRange(first, 40, first.length));
            assertEquals("the tail of the record that was sent", 60, server.send(buf, 60));
            assertFalse(server.wantsTlsWrite());

            putBytes(buf, pattern(16, 100));
            assertEquals("new bytes reach the transport, which fails", Net.EPEERDISCONNECT, server.send(buf, 16));
            assertEquals("nothing went out after the peer left", wireSize, transport.toClient.totalWritten);
        });
    }

    @Test
    public void testSendAfterShortWriteWithTheSameBytesSendsThemOnce() throws Exception {
        // The caller presents the bytes of a short write again, alone or followed by new ones: send() reports them
        // once the socket has their whole record, and encrypts only the new ones.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var wireBefore = client.wireSize();
            final var first = pattern(100, 0);
            final var second = pattern(50, 100);
            final var third = pattern(30, 150);
            putBytes(buf, first);
            transport.sendBudget = 10;
            assertEquals(0, server.send(buf, first.length));
            transport.sendBudget = Long.MAX_VALUE;
            final var firstAndSecond = concat(first, second);
            putBytes(buf, firstAndSecond);
            assertEquals(firstAndSecond.length, server.send(buf, firstAndSecond.length));
            putBytes(buf, third);
            transport.sendBudget = 1;
            assertEquals(0, server.send(buf, third.length));
            transport.sendBudget = Long.MAX_VALUE;
            assertEquals(third.length, server.send(buf, third.length));
            assertFalse(server.wantsTlsWrite());
            client.pump();
            client.assertHealthy();
            assertArrayEquals(concat(firstAndSecond, third), client.plaintext());
            assertEquals("one record per send() that encrypted", 3, countRecords(client.wire(), wireBefore));
        });
    }

    @Test
    public void testSendFailsWhenEngineTakesMoreThanTheSocketOffered() throws Exception {
        // The copy that a short write keeps has the room that send() set aside for it before the record was
        // encrypted. An engine that reports more plaintext taken than it was offered fails the connection.
        final var engine = new ScriptedEngine();
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.wrapStep = (delegate, src, dst) -> {
                final var result = delegate.wrap(src, dst);
                return new SSLEngineResult(result.getStatus(), result.getHandshakeStatus(), result.bytesConsumed() + 1, result.bytesProduced());
            };
            putBytes(buf, pattern(100, 0));
            transport.sendBudget = 10;
            assertEquals(-1, server.send(buf, 100));
        });
    }

    @Test
    public void testSendGivesEngineTheRoomItAsksFor() throws Exception {
        // The JDK engine wraps every record into a buffer with room for one packet. An engine that asks for more
        // when send() wraps data gets it: send() doubles the room and wraps again.
        final var engine = new ScriptedEngine();
        final var rooms = new int[2];
        assertWithMemoryHandshake(engine.context(), -1, TLS_13, (client, server, transport, buf) -> {
            engine.wrapStep = (delegate, src, dst) -> {
                rooms[0] = dst.remaining();
                engine.wrapStep = (delegate2, src2, dst2) -> {
                    engine.wrapStep = null;
                    rooms[1] = dst2.remaining();
                    return delegate2.wrap(src2, dst2);
                };
                return new SSLEngineResult(SSLEngineResult.Status.BUFFER_OVERFLOW, SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, 0, 0);
            };
            final var data = pattern(100, 0);
            putBytes(buf, data);
            assertEquals(data.length, server.send(buf, data.length));
            assertEquals("the first room is one packet", packetBufferSize(), rooms[0]);
            assertEquals("the room doubles", 2 * rooms[0], rooms[1]);
            assertFalse(server.wantsTlsWrite());
            assertEquals("the room is given back", 0, transport.tlsMemory());
            client.pump();
            client.assertHealthy();
            assertArrayEquals(data, client.plaintext());
        });
    }

    @Test
    public void testSendSocketErrorAfterHandshake() throws Exception {
        final var isSendFailing = new AtomicBoolean();
        final var facade = new NetworkFacadeImpl() {
            @Override
            public int sendRaw(long fd, long buffer, int bufferLen) {
                return isSendFailing.get() ? -1 : super.sendRaw(fd, buffer, bufferLen);
            }
        };
        assertWithHandshake(facade, null, (client, server, buf) -> {
            isSendFailing.set(true);
            Unsafe.getUnsafe().setMemory(buf, 16, (byte) 'x');
            assertEquals(-1, server.send(buf, 16));
        });
    }

    @Test
    public void testSendUnderMemoryLimitKeepsShortWriteOfShortRecord() throws Exception {
        // After a short write send() keeps a copy of the plaintext it encrypted. The RSS limit leaves room for a full
        // record and not for its copy as well: send() encrypts a record of 2 KiB, for which it has both, and the
        // connection goes on.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var data = pattern(MAX_RECORD_PLAINTEXT, 0);
            putBytes(buf, data);
            transport.sendBudget = 10;
            final var sentBefore = transport.toClient.totalWritten;
            final int first;
            final int second;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + MAX_RECORD + 1_000);
            try {
                first = server.send(buf, data.length);
                assertEquals("a part of the first record went out", 10, transport.toClient.totalWritten - sentBefore);
                final var unsent = recordLength(transport.toClient.copyAll(), 0) - 10;
                assertEquals("the unsent ciphertext and its plaintext", unsent + 2_048, transport.tlsMemory());
                transport.sendBudget = Long.MAX_VALUE;
                second = server.send(buf, data.length);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(0, first);
            assertEquals(data.length, second);
            assertEquals(0, transport.tlsMemory());
            client.pump();
            client.assertHealthy();
            assertArrayEquals(data, client.plaintext());
        });
    }

    @Test
    public void testShutdownSendsQueuedBytesAndCloseNotifyBeforeFin() throws Exception {
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, null, (client, server, buf) -> {
            final var plain = "last words".getBytes(StandardCharsets.UTF_8);
            for (var i = 0; i < plain.length; i++) {
                Unsafe.getUnsafe().putByte(buf + i, plain[i]);
            }
            assertEquals(plain.length, server.send(buf, plain.length));
            assertEquals(0, server.shutdown(Net.SHUT_WR));
            // the client reads the data, then a close_notify, then EOF
            assertArrayEquals(plain, client.readApplicationData(plain.length));
            assertTrue("expected the server's close_notify", client.readUntilClosed());
            // after the shutdown nothing more can be sent
            assertEquals(-1, server.send(buf, plain.length));
        });
    }

    @Test
    public void testShutdownUnderMemoryLimitStillShutsDown() throws Exception {
        // A record the socket did not take leaves no room for close_notify in a buffer configured to one packet,
        // and the RSS limit forbids growing it: shutdown() still shuts the socket down.
        assertWithMemoryHandshake(packetBufferSize(), TLS_13, (client, server, transport, buf) -> {
            transport.sendBudget = 0;
            putBytes(buf, pattern(100, 0));
            assertEquals(0, server.send(buf, 100));
            final var tlsMem = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS);
            final int result;
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed());
            try {
                result = server.shutdown(Net.SHUT_WR);
            } finally {
                Unsafe.setRssMemLimit(0);
            }
            assertEquals(0, result);
            assertEquals("shutdown() must shut the socket down without close_notify", 1, transport.shutdownWriteCalls);
            assertEquals("no buffer grew", tlsMem, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS));
            assertTrue("the record the socket did not take stays queued", server.wantsTlsWrite());
        });
    }

    @Test
    public void testShutdownWithFailingTransportStillShutsDown() throws Exception {
        // The socket fails to write close_notify: shutdown() still shuts it down, and a later send() reports the
        // transport's own error.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            transport.sendErrorCode = Net.EOTHERDISCONNECT;
            assertEquals(0, server.shutdown(Net.SHUT_WR));
            assertEquals(1, transport.shutdownWriteCalls);
            assertTrue("close_notify stays queued", server.wantsTlsWrite());
            putBytes(buf, pattern(1, 0));
            assertEquals(Net.EOTHERDISCONNECT, server.send(buf, 1));
        });
    }

    @Test
    public void testShutdownWithFullSocketStillShutsDown() throws Exception {
        final var isSocketFull = new AtomicBoolean();
        final var facade = new NetworkFacadeImpl() {
            @Override
            public int sendRaw(long fd, long buffer, int bufferLen) {
                return isSocketFull.get() ? 0 : super.sendRaw(fd, buffer, bufferLen);
            }
        };
        assertWithHandshake(facade, null, (client, server, buf) -> {
            // shutting down the read side leaves the TLS session alone
            assertEquals(0, server.shutdown(0));
            final var plain = "still open".getBytes(StandardCharsets.UTF_8);
            for (var i = 0; i < plain.length; i++) {
                Unsafe.getUnsafe().putByte(buf + i, plain[i]);
            }
            assertEquals(plain.length, server.send(buf, plain.length));
            assertArrayEquals(plain, client.readApplicationData(plain.length));
            // with the socket full, close_notify stays queued; shutdown() does not wait for it
            isSocketFull.set(true);
            assertEquals(0, server.shutdown(Net.SHUT_WR));
            assertTrue(server.wantsTlsWrite());
        });
    }

    @Test
    public void testSmallBuffersGrowDuringHandshake() throws Exception {
        // 2 KiB holds the ClientHello but not the server's certificate flight, so the handshake wrap overflows
        // and the output buffer grows
        System.setProperty(BUFFER_SIZE_PROPERTY, "2048");
        try {
            assertEcho(NetworkFacadeImpl.INSTANCE, "small buffers".getBytes(StandardCharsets.UTF_8), 4096, false);
        } finally {
            System.clearProperty(BUFFER_SIZE_PROPERTY);
        }
    }

    @Test
    public void testSmallCallerBufferDrainsRecordsInBoundedMemory() throws Exception {
        // What the caller has no room for waits in the socket: never more than one record's worth, and less as the
        // caller drains it.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var data = pattern(2 * MAX_RECORD_PLAINTEXT, 0);
            client.write(data);
            final var recordSize = transport.toServer.available() / 2;
            final var readAhead = MAX_RECORD - recordSize;
            final var received = new ByteArrayOutputStream();
            while (received.size() < data.length) {
                assertTrue(received.size() == 0 || server.isMorePlaintextBuffered());
                assertEquals(Math.min(1_000, data.length - received.size()), server.recv(buf, 1_000));
                appendBytes(received, buf, Math.min(1_000, data.length - received.size()));
                final var staged = (data.length - received.size()) % MAX_RECORD_PLAINTEXT;
                final var limit = readAhead + Math.min(2L * staged, recordSize);
                assertTrue(
                        "received=" + received.size() + ", held=" + transport.tlsMemory() + ", limit=" + limit,
                        transport.tlsMemory() <= limit
                );
            }
            assertArrayEquals(data, received.toByteArray());
            assertFalse(server.isMorePlaintextBuffered());
            assertEquals(0, transport.tlsMemory());

            // many tiny records
            final var records = 5_000;
            for (var i = 0; i < records; i++) {
                client.write(new byte[]{(byte) i});
            }
            final var wireSize = transport.toServer.available();
            final var callsBefore = transport.recvCalls;
            for (var i = 0; i < records; i++) {
                assertEquals(1, server.recv(buf, 1));
                assertEquals((byte) i, Unsafe.getUnsafe().getByte(buf));
                assertTrue("held=" + transport.tlsMemory(), transport.tlsMemory() <= MAX_RECORD);
            }
            assertEquals(0, transport.tlsMemory());
            final var reads = transport.recvCalls - callsBefore;
            assertTrue("reads=" + reads, reads <= 2 + wireSize / (MAX_RECORD - JDK_RECORD_OVERHEAD));
        });
    }

    @Test
    public void testStagedRecordAndBufferedRecordShareOneRecordOfMemory() throws Exception {
        // One read brings two records of half the maximum each, and the caller has room for a few bytes: one waits as
        // plaintext, the other as ciphertext. Together they take no more than what the read brought.
        assertWithMemoryHandshake(-1, TLS_13, (client, server, transport, buf) -> {
            final var first = pattern(8_000, 0);
            final var second = pattern(MAX_RECORD - 8_000 - 2 * JDK_RECORD_OVERHEAD, 1);
            client.write(first);
            client.write(second);
            assertEquals(MAX_RECORD, transport.toServer.available());
            final var received = new ByteArrayOutputStream();
            final var callsBefore = transport.recvCalls;
            while (received.size() < first.length + second.length) {
                final var n = server.recv(buf, 100);
                assertTrue(n > 0);
                appendBytes(received, buf, n);
                assertTrue("held=" + transport.tlsMemory(), transport.tlsMemory() <= MAX_RECORD);
            }
            assertEquals("one read brings both, and the last call, with room left, makes another", 2, transport.recvCalls - callsBefore);
            assertArrayEquals(first, Arrays.copyOf(received.toByteArray(), first.length));
            assertArrayEquals(second, Arrays.copyOfRange(received.toByteArray(), first.length, received.size()));
            assertEquals(0, transport.tlsMemory());
        });
    }

    @Test
    public void testTicketPartlySentStillHandsOverBufferedData() throws Exception {
        // The client sends data right behind its Finished. If the server's last handshake output (the TLS 1.3
        // session ticket) leaves bytes unsent, the handshake must still complete inside recv(), so the data
        // already pulled from the socket is returned: a dispatcher would not call recv() again, because the
        // socket has nothing left to read.
        final var isThrottling = new AtomicBoolean();
        final var wasThrottled = new AtomicBoolean();
        final var facade = new NetworkFacadeImpl() {
            @Override
            public int sendRaw(long fd, long buffer, int bufferLen) {
                if (isThrottling.get()) {
                    wasThrottled.set(true);
                    return super.sendRaw(fd, buffer, Math.min(bufferLen, 7));
                }
                return super.sendRaw(fd, buffer, bufferLen);
            }
        };
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try (var client = new EngineClient(boundPort, "TLSv1.3")) {
                final var server = acceptTls(serverFd, facade, sslContext);
                final var buf = Unsafe.malloc(4096, MemoryTag.NATIVE_DEFAULT);
                try {
                    server.startTlsSession(null);
                    final var deadline = System.nanoTime() + TIMEOUT_NANOS;
                    for (; ; ) {
                        assertTrue("handshake timed out", System.nanoTime() < deadline);
                        client.stepHandshake();
                        if (client.isHandshakeDone()) {
                            break;
                        }
                        assertEquals(0, server.recv(buf, 4096));
                        if (server.wantsTlsWrite()) {
                            assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                        }
                    }
                    final var plain = "behind the Finished".getBytes(StandardCharsets.UTF_8);
                    client.writeRaw(client.encrypt(plain));
                    isThrottling.set(true);
                    var n = 0;
                    while (n == 0) {
                        assertTrue("the data never arrived", System.nanoTime() < deadline);
                        n = server.recv(buf, 4096);
                        // with the ticket partly unsent, recv() must not stop at the handshake
                        assertFalse(
                                "recv() returned with the handshake waiting only for output",
                                n == 0 && server.isHandshakeInProgress() && server.wantsTlsWrite()
                        );
                    }
                    assertEquals(plain.length, n);
                    assertTrue("the session ticket was never throttled", wasThrottled.get());
                    isThrottling.set(false);
                    while (server.wantsTlsWrite()) {
                        assertTrue("the ticket was never flushed", System.nanoTime() < deadline);
                        assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                    }
                } finally {
                    Unsafe.free(buf, 4096, MemoryTag.NATIVE_DEFAULT);
                    server.close();
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    @Test
    public void testTinyBuffersGrowForHandshakeAndRecords() throws Exception {
        // 64 bytes fits neither the ClientHello, the server flight nor a full record: every buffer grows on demand
        System.setProperty(BUFFER_SIZE_PROPERTY, "64");
        try {
            final var payload = new byte[300_000];
            new SecureRandom().nextBytes(payload);
            // a 1000 byte destination leaves whole records in the input buffer between calls
            assertEcho(NetworkFacadeImpl.INSTANCE, payload, 1000, true);
        } finally {
            System.clearProperty(BUFFER_SIZE_PROPERTY);
        }
    }

    @Test
    public void testTls12HandshakeAndEcho() throws Exception {
        assertWithHandshake(NetworkFacadeImpl.INSTANCE, "TLSv1.2", (client, server, buf) -> {
            final var plain = "tls 1.2".getBytes(StandardCharsets.UTF_8);
            client.writeRaw(client.encrypt(plain));
            assertEquals(plain.length, recvUntilNonZero(server, buf, 4096));
            assertEquals(plain.length, server.send(buf, plain.length));
            assertArrayEquals(plain, client.readApplicationData(plain.length));
        });
    }

    private static JavaTlsServerSocket acceptTls(long serverFd, NetworkFacade nf, SSLContext sslContext) {
        final var acceptedFd = Net.accept(serverFd);
        assertTrue(acceptedFd > 0);
        Net.configureNonBlocking(acceptedFd);
        final var tlsSocket = new JavaTlsServerSocket(nf, LOG, sslContext);
        tlsSocket.of(acceptedFd);
        return tlsSocket;
    }

    private static void appendBytes(ByteArrayOutputStream out, long buf, int n) {
        for (var i = 0; i < n; i++) {
            out.write(Unsafe.getUnsafe().getByte(buf + i));
        }
    }

    private static void assertEcho(NetworkFacade nf, byte[] payload, int recvBufferSize, boolean expectBufferedPlaintext) throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try {
                final var clientError = new AtomicReference<Throwable>();
                final var echoed = new AtomicReference<byte[]>();
                final var port = boundPort;
                final var client = new Thread(() -> {
                    try (var socket = (SSLSocket) trustAllContext().getSocketFactory().createSocket("127.0.0.1", port)) {
                        socket.setSoTimeout((int) (TIMEOUT_NANOS / 1_000_000));
                        socket.startHandshake();
                        final OutputStream out = socket.getOutputStream();
                        out.write(payload);
                        out.flush();
                        final InputStream in = socket.getInputStream();
                        echoed.set(in.readNBytes(payload.length));
                    } catch (Throwable th) {
                        clientError.set(th);
                    }
                });
                client.start();
                final var tlsSocket = acceptTls(serverFd, nf, sslContext);
                final var buf = Unsafe.malloc(recvBufferSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    tlsSocket.startTlsSession(null);
                    final var received = new byte[payload.length];
                    var receivedLen = 0;
                    var sawBufferedPlaintext = false;
                    final var deadline = System.nanoTime() + TIMEOUT_NANOS;
                    while (receivedLen < payload.length) {
                        assertTrue("timed out waiting for the payload", System.nanoTime() < deadline);
                        if (tlsSocket.wantsTlsWrite()) {
                            assertEquals(0, tlsSocket.tlsIO(Socket.WRITE_FLAG));
                        }
                        final var n = tlsSocket.recv(buf, Math.min(recvBufferSize, payload.length - receivedLen));
                        assertTrue("recv failed: " + n + ", client error: " + clientError.get(), n >= 0);
                        for (var i = 0; i < n; i++) {
                            received[receivedLen + i] = Unsafe.getUnsafe().getByte(buf + i);
                        }
                        receivedLen += n;
                        sawBufferedPlaintext |= tlsSocket.isMorePlaintextBuffered();
                        if (n == 0 && !tlsSocket.isMorePlaintextBuffered()) {
                            Os.pause();
                        }
                    }
                    assertFalse(tlsSocket.isHandshakeInProgress());
                    assertTrue(tlsSocket.isTlsSessionStarted());
                    assertArrayEquals(payload, received);
                    if (expectBufferedPlaintext) {
                        assertTrue("expected recv() to leave plaintext buffered", sawBufferedPlaintext);
                    }
                    // echo back
                    var sentLen = 0;
                    while (sentLen < payload.length || tlsSocket.wantsTlsWrite()) {
                        assertTrue("timed out sending the echo", System.nanoTime() < deadline);
                        if (sentLen < payload.length) {
                            final var chunk = Math.min(recvBufferSize, payload.length - sentLen);
                            for (var i = 0; i < chunk; i++) {
                                Unsafe.getUnsafe().putByte(buf + i, payload[sentLen + i]);
                            }
                            final var n = tlsSocket.send(buf, chunk);
                            assertTrue(n >= 0);
                            sentLen += n;
                        } else {
                            assertEquals(0, tlsSocket.tlsIO(Socket.WRITE_FLAG));
                        }
                    }
                    // the JDK client waits for our close_notify when it closes, so close before joining it
                    tlsSocket.close();
                    client.join(TIMEOUT_NANOS / 1_000_000);
                    assertFalse("client did not finish", client.isAlive());
                    assertNull("client failed", clientError.get());
                    assertArrayEquals(payload, echoed.get());
                } finally {
                    Unsafe.free(buf, recvBufferSize, MemoryTag.NATIVE_DEFAULT);
                    tlsSocket.close();
                    client.join(TIMEOUT_NANOS / 1_000_000);
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    /**
     * The buffer of a record that has arrived in part takes up to four times its bytes, but no more than a record.
     */
    private static void assertHeldForPartialRecord(int arrived, long held) {
        assertTrue("arrived=" + arrived + ", held=" + held, held >= arrived && held <= Math.min(4L * arrived, MAX_RECORD));
    }

    private static void assertNativeBytes(byte[] expected, long address) {
        for (var i = 0; i < expected.length; i++) {
            assertEquals("byte " + i, expected[i], Unsafe.getUnsafe().getByte(address + i));
        }
    }

    /**
     * Runs a connection at one headroom after another, each time with the limit in place over all of its calls, as
     * the server's is. The connection must fail below the least room, be served from the most room up, and once a
     * headroom serves it, every larger one must.
     *
     * @param prepare puts the client's bytes in place and returns two numbers: the room below which the connection
     *                cannot work, and the room from which it must; the same number twice when the rules of the socket
     *                tell the room to the byte
     * @param run     drives the server under the limit; false when a call failed the connection
     */
    private static void assertServedFromLeastRoom(
            String message,
            String protocol,
            int maxHeadroom,
            int step,
            MemoryPreparation prepare,
            LimitedScenario run
    ) throws Exception {
        final var rooms = new int[2];
        final var served = new StringBuilder();
        final var expectedServed = new StringBuilder();
        final var firstServed = new int[]{-1};
        // the two last runs sit on either side of the rooms that the rules tell
        for (var headroom = 0; headroom <= maxHeadroom + 2 * step; headroom += step) {
            final var sweepHeadroom = headroom;
            assertWithMemoryHandshake(-1, protocol, (client, server, transport, buf) -> {
                final var prepared = prepare.run(client, server, transport, buf);
                rooms[0] = prepared[0];
                rooms[1] = prepared[1];
                final var room = sweepHeadroom <= maxHeadroom ? sweepHeadroom
                        : sweepHeadroom == maxHeadroom + step ? rooms[0] - 1 : rooms[1];
                final boolean isServed;
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + room);
                try {
                    isServed = run.run(client, server, transport, buf);
                } finally {
                    Unsafe.setRssMemLimit(0);
                }
                if (isServed && firstServed[0] < 0) {
                    firstServed[0] = room;
                }
                // between the two rooms the socket decides, and what it serves once it serves from there up
                final var isExpected = room >= rooms[1] || (room >= rooms[0] && firstServed[0] >= 0 && room >= firstServed[0]);
                if (isServed) {
                    served.append(room).append(' ');
                }
                if (isExpected) {
                    expectedServed.append(room).append(' ');
                }
            });
        }
        assertTrue("the rooms are within the sweep: " + Arrays.toString(rooms), rooms[0] > 0 && rooms[0] <= rooms[1] && rooms[1] < maxHeadroom);
        assertEquals("headrooms that serve, of " + Arrays.toString(rooms) + ": " + message, expectedServed.toString(), served.toString());
    }

    private static void assertWithHandshake(NetworkFacade nf, String clientProtocol, HandshakeScenario scenario) throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        TestUtils.assertMemoryLeak(() -> {
            final var sslContext = PemReader.createServerSslContext(certPath, keyPath);
            final var serverFd = listen();
            try (var client = new EngineClient(boundPort, clientProtocol)) {
                final var server = acceptTls(serverFd, nf, sslContext);
                final var buf = Unsafe.malloc(4096, MemoryTag.NATIVE_DEFAULT);
                try {
                    server.startTlsSession(null);
                    final var deadline = System.nanoTime() + TIMEOUT_NANOS;
                    while (!client.isHandshakeDone() || server.isHandshakeInProgress()) {
                        assertTrue("handshake timed out", System.nanoTime() < deadline);
                        client.stepHandshake();
                        assertEquals("no application data during the handshake", 0, server.recv(buf, 4096));
                        if (server.wantsTlsWrite()) {
                            assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                        }
                    }
                    scenario.run(client, server, buf);
                } finally {
                    Unsafe.free(buf, 4096, MemoryTag.NATIVE_DEFAULT);
                    server.close();
                }
            } finally {
                Net.close(serverFd);
            }
        });
    }

    /**
     * Runs {@code scenario} on a connection that lives in the test: the socket reads and writes through a
     * {@link MemoryTransport}, and a JDK {@link SSLEngine} client sits on its other end, so every byte that moves is
     * the test's decision and nothing depends on timing. The TLS session has not started when the scenario starts.
     * The connection is closed after it, and close() must close the fd once and free every TLS buffer.
     */
    private static void assertWithMemoryConnection(SSLContext serverContext, String clientProtocol, MemoryScenario scenario) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final var transport = new MemoryTransport();
            final var server = new JavaTlsServerSocket(transport, LOG, serverContext);
            final var client = new MemoryClient(TlsFuzzSupport.newTrustAllContext(), transport, clientProtocol);
            final var tlsMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS);
            final var buf = Unsafe.malloc(MEMORY_BUF_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                server.of(MEMORY_FD);
                scenario.run(client, server, transport, buf);
                assertTrue("the connection holds " + transport.tlsMemory() + " bytes", transport.tlsMemory() <= MEMORY_BOUND);
                assertTrue("a call used " + transport.maxTlsMemory + " bytes", transport.maxTlsMemory <= MAX_MEMORY_IN_CALL);
            } finally {
                Unsafe.free(buf, MEMORY_BUF_SIZE, MemoryTag.NATIVE_DEFAULT);
                server.close();
            }
            assertEquals("close() must close the fd exactly once", 1, transport.closeCalls);
            assertEquals("close() must free every TLS buffer", tlsMemBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS));
        });
    }

    private static void assertWithMemoryHandshake(int bufferSize, String clientProtocol, MemoryScenario scenario) throws Exception {
        assertWithMemoryHandshake(TlsFuzzSupport.newServerContext(), bufferSize, clientProtocol, scenario);
    }

    /**
     * Runs {@code scenario} as {@link #assertWithMemoryConnection} does, with the handshake complete when the
     * scenario starts.
     *
     * @param bufferSize the size the socket starts its buffers at, or -1 for the default
     */
    private static void assertWithMemoryHandshake(SSLContext serverContext, int bufferSize, String clientProtocol, MemoryScenario scenario) throws Exception {
        assertWithMemoryConnection(serverContext, clientProtocol, (client, server, transport, buf) -> {
            startTls(server, bufferSize);
            for (var steps = 0; !client.isHandshakeDone() || server.isHandshakeInProgress(); steps++) {
                assertTrue("the handshake did not complete", steps < 1_000);
                client.pump();
                client.assertHealthy();
                assertEquals("no application data during the handshake", 0, server.recv(buf, MEMORY_BUF_SIZE));
                if (server.wantsTlsWrite()) {
                    assertEquals(0, server.tlsIO(Socket.WRITE_FLAG));
                }
            }
            // the client takes what the server sends when its side of the handshake ends: the TLS 1.3 session ticket
            client.pump();
            client.assertHealthy();
            assertEquals("a connection with nothing in flight holds nothing", 0, transport.tlsMemory());
            scenario.run(client, server, transport, buf);
        });
    }

    /**
     * Builds a ClientHello record with only a server_name extension. SunJSSE rejects the name if it is not a
     * valid host name and puts it, verbatim, into the error message.
     */
    private static byte[] clientHelloWithServerName(byte[] serverName) {
        final var body = new ByteArrayOutputStream();
        body.write(0x03);
        body.write(0x03); // TLS 1.2
        body.writeBytes(new byte[32]); // random
        body.write(0); // empty session id
        body.writeBytes(new byte[]{0x00, 0x04, 0x13, 0x01, 0x00, 0x2f}); // TLS_AES_128_GCM_SHA256, TLS_RSA_WITH_AES_128_CBC_SHA
        body.writeBytes(new byte[]{0x01, 0x00}); // null compression
        final var nameLength = serverName.length;
        final var listLength = nameLength + 3;
        final var extensionLength = listLength + 2;
        final var extensionsLength = extensionLength + 4;
        body.write(extensionsLength >> 8);
        body.write(extensionsLength);
        body.writeBytes(new byte[]{0x00, 0x00}); // server_name
        body.write(extensionLength >> 8);
        body.write(extensionLength);
        body.write(listLength >> 8);
        body.write(listLength);
        body.write(0); // host_name
        body.write(nameLength >> 8);
        body.write(nameLength);
        body.writeBytes(serverName);
        final var handshake = body.toByteArray();
        final var record = new ByteArrayOutputStream();
        record.writeBytes(new byte[]{0x16, 0x03, 0x01});
        final var handshakeLength = handshake.length + 4;
        record.write(handshakeLength >> 8);
        record.write(handshakeLength);
        record.write(0x01); // client_hello
        record.write(handshake.length >> 16);
        record.write(handshake.length >> 8);
        record.write(handshake.length);
        record.writeBytes(handshake);
        return record.toByteArray();
    }

    private static byte[] concat(byte[] head, byte[] tail) {
        final var joined = Arrays.copyOf(head, head.length + tail.length);
        System.arraycopy(tail, 0, joined, head.length, tail.length);
        return joined;
    }

    private static long connectRaw() {
        final var clientFd = Net.socketTcp(true);
        assertTrue(clientFd > 0);
        final var addr = Net.sockaddr("127.0.0.1", boundPort);
        try {
            assertEquals(0, Net.connect(clientFd, addr));
        } finally {
            Net.freeSockAddr(addr);
        }
        return clientFd;
    }

    /**
     * @return the number of TLS records in {@code wire} from {@code offset} on, which must be a run of whole records
     */
    private static int countRecords(byte[] wire, int offset) {
        var count = 0;
        for (var at = offset; at < wire.length; count++) {
            assertTrue("a record cut short on the wire", at + 5 <= wire.length);
            at += recordLength(wire, at);
            assertTrue("a record cut short on the wire", at <= wire.length);
        }
        return count;
    }

    private static boolean isOpensslAvailable() {
        try {
            final var proc = new ProcessBuilder("openssl", "version")
                    .redirectErrorStream(true).start();
            return proc.waitFor() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Opens a listening socket on a random free loopback port and remembers it in {@link #boundPort}.
     */
    private static long listen() {
        final var serverFd = Net.socketTcp(true);
        assertTrue(serverFd > 0);
        Net.setReuseAddress(serverFd);
        for (var attempt = 0; attempt < 100; attempt++) {
            final int port;
            try (var probe = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
                port = probe.getLocalPort();
            } catch (java.io.IOException e) {
                continue;
            }
            // bind the loopback address itself: a wildcard bind would succeed next to another process's
            // loopback listener, and the client below would then reach that process instead
            if (Net.bindTcp(serverFd, "127.0.0.1", port)) {
                Net.listen(serverFd, 4);
                boundPort = port;
                return serverFd;
            }
        }
        Net.close(serverFd);
        throw new AssertionError("could not find a free port");
    }

    /**
     * @return an application data record with {@code length} bytes of noise as its ciphertext, which fails
     * authentication
     */
    private static byte[] forgedRecord(int length) {
        final var record = new byte[5 + length];
        record[0] = 0x17; // application_data
        record[1] = 0x03;
        record[2] = 0x03; // the version every TLS 1.2 and 1.3 record carries
        record[3] = (byte) (length >> 8);
        record[4] = (byte) length;
        for (var i = 5; i < record.length; i++) {
            record[i] = (byte) (i * 31);
        }
        return record;
    }

    /**
     * @return the room SSLEngine wants free in the output buffer before it wraps a record, for a session that has
     * received nothing larger than TLS allows
     */
    private static int packetBufferSize() throws Exception {
        return TlsFuzzSupport.newTrustAllContext().createSSLEngine().getSession().getPacketBufferSize();
    }

    private static byte[] pattern(int length, int seed) {
        final var bytes = new byte[length];
        for (var i = 0; i < length; i++) {
            bytes[i] = (byte) ('a' + (seed + i) % 26);
        }
        return bytes;
    }

    private static void putBytes(long address, byte[] bytes) {
        for (var i = 0; i < bytes.length; i++) {
            Unsafe.getUnsafe().putByte(address + i, bytes[i]);
        }
    }

    /**
     * @return the length of the TLS record at {@code offset} of {@code wire}, header included, as its header tells it
     */
    /**
     * @return a length of up to 40,000 bytes that is as likely tiny as it is close to a full record
     */
    private static int randomLength(Rnd rnd) {
        return switch (rnd.nextInt(6)) {
            case 0 -> 1 + rnd.nextInt(50);
            case 1 -> 1 + rnd.nextInt(2_100);
            case 2 -> 16_300 + rnd.nextInt(200);
            case 3 -> 1 + rnd.nextInt(16_384);
            case 4 -> 16_384;
            default -> 1 + rnd.nextInt(40_000);
        };
    }

    private static int recordLength(byte[] wire, int offset) {
        return 5 + (((wire[offset + 3] & 0xff) << 8) | (wire[offset + 4] & 0xff));
    }

    /**
     * Reads {@code length} bytes, at most {@code callerRoom} per call.
     *
     * @return false when recv() failed the connection
     */
    private static boolean recvAll(JavaTlsServerSocket server, long buf, int length, int callerRoom) {
        var got = 0;
        for (var calls = 0; got < length; calls++) {
            assertTrue("recv() makes no progress", calls < 100_000);
            final var n = server.recv(buf + got, Math.min(callerRoom, length - got));
            if (n < 0) {
                assertEquals(-1, n);
                assertFalse(server.isMorePlaintextBuffered());
                return false;
            }
            got += n;
        }
        return true;
    }

    private static int recvUntilNonZero(JavaTlsServerSocket socket, long buf, int len) {
        final var deadline = System.nanoTime() + TIMEOUT_NANOS;
        while (System.nanoTime() < deadline) {
            final var n = socket.recv(buf, len);
            if (n != 0) {
                return n;
            }
            Os.sleep(5);
        }
        throw new AssertionError("recv() kept returning 0");
    }

    private static void sendRaw(long fd, byte[] bytes) {
        final var buf = Unsafe.malloc(bytes.length, MemoryTag.NATIVE_DEFAULT);
        try {
            for (var i = 0; i < bytes.length; i++) {
                Unsafe.getUnsafe().putByte(buf + i, bytes[i]);
            }
            assertEquals(bytes.length, Net.send(fd, buf, bytes.length));
        } finally {
            Unsafe.free(buf, bytes.length, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Starts TLS with the socket's buffers at {@code bufferSize}, or at the default size when it is -1. The size is
     * a JVM-wide property the socket reads when the session starts, so it is set for this call only.
     */
    private static void startTls(JavaTlsServerSocket server, int bufferSize) throws TlsSessionInitFailedException {
        if (bufferSize < 0) {
            server.startTlsSession(null);
            return;
        }
        System.setProperty(BUFFER_SIZE_PROPERTY, Integer.toString(bufferSize));
        try {
            server.startTlsSession(null);
        } finally {
            System.clearProperty(BUFFER_SIZE_PROPERTY);
        }
    }

    /**
     * Steps the handshake until the client has sent its Finished, which the server has not read yet.
     */
    private static void stepUntilClientFinished(MemoryClient client, JavaTlsServerSocket server, long buf) {
        for (var steps = 0; ; steps++) {
            assertTrue("the client's side of the handshake did not complete", steps < 1_000);
            client.pump();
            client.assertHealthy();
            if (client.isHandshakeDone()) {
                return;
            }
            assertEquals("no application data during the handshake", 0, server.recv(buf, MEMORY_BUF_SIZE));
        }
    }

    private static SSLContext trustAllContext() throws Exception {
        final var context = SSLContext.getInstance("TLS");
        context.init(null, new TrustManager[]{new X509TrustManager() {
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
        }}, new SecureRandom());
        return context;
    }

    @FunctionalInterface
    private interface EngineStep {
        SSLEngineResult apply(SSLEngine engine, ByteBuffer src, ByteBuffer dst) throws SSLException;
    }

    @FunctionalInterface
    private interface HandshakeScenario {
        void run(EngineClient client, JavaTlsServerSocket server, long buf) throws Exception;
    }

    @FunctionalInterface
    private interface LimitedScenario {
        boolean run(MemoryClient client, JavaTlsServerSocket server, MemoryTransport transport, long buf) throws Exception;
    }

    @FunctionalInterface
    private interface MemoryPreparation {
        int[] run(MemoryClient client, JavaTlsServerSocket server, MemoryTransport transport, long buf) throws Exception;
    }

    @FunctionalInterface
    private interface MemoryScenario {
        void run(MemoryClient client, JavaTlsServerSocket server, MemoryTransport transport, long buf) throws Exception;
    }

    /**
     * Bytes in flight in one direction of a {@link MemoryTransport}.
     */
    private static final class ByteQueue {
        long totalWritten;
        private byte[] bytes = new byte[4096];
        private int readPos;
        private int writePos;

        void append(byte[] source, int offset, int length) {
            ensureRoom(length);
            System.arraycopy(source, offset, bytes, writePos, length);
            writePos += length;
            totalWritten += length;
        }

        void appendFromNative(long address, int length) {
            ensureRoom(length);
            Unsafe.copyMemory(null, address, bytes, Unsafe.BYTE_OFFSET + writePos, length);
            writePos += length;
            totalWritten += length;
        }

        int available() {
            return writePos - readPos;
        }

        byte[] copyAll() {
            return Arrays.copyOfRange(bytes, readPos, writePos);
        }

        void readToNative(long address, int length) {
            Unsafe.copyMemory(bytes, Unsafe.BYTE_OFFSET + readPos, null, address, length);
            readPos += length;
        }

        byte[] takeAll() {
            final var taken = Arrays.copyOfRange(bytes, readPos, writePos);
            readPos = writePos;
            return taken;
        }

        private void ensureRoom(int length) {
            if (writePos + length > bytes.length) {
                final var live = writePos - readPos;
                final var grown = new byte[Math.max(2 * bytes.length, live + length)];
                System.arraycopy(bytes, readPos, grown, 0, live);
                bytes = grown;
                readPos = 0;
                writePos = live;
            }
        }
    }

    /**
     * A TLS client on a non-blocking channel, driven step by step from the test thread, so a test can interleave it
     * with the server socket and send arbitrary, partial or corrupt records.
     */
    private static final class EngineClient implements AutoCloseable {
        private final SocketChannel channel;
        private final SSLEngine engine;
        private final ByteBuffer netIn = ByteBuffer.allocate(256 * 1024);

        EngineClient(int port, String protocol) throws Exception {
            this(port, protocol, trustAllContext());
        }

        EngineClient(int port, String protocol, SSLContext context) throws Exception {
            channel = SocketChannel.open(new InetSocketAddress("127.0.0.1", port));
            channel.configureBlocking(false);
            engine = context.createSSLEngine("localhost", port);
            engine.setUseClientMode(true);
            if (protocol != null) {
                engine.setEnabledProtocols(new String[]{protocol});
            }
            engine.beginHandshake();
        }

        @Override
        public void close() throws Exception {
            channel.close();
        }

        byte[] closeNotify() throws Exception {
            engine.closeOutbound();
            final var out = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
            engine.wrap(ByteBuffer.allocate(0), out);
            out.flip();
            final var bytes = new byte[out.remaining()];
            out.get(bytes);
            return bytes;
        }

        void closeChannel() throws Exception {
            channel.close();
        }

        byte[] sessionId() {
            return engine.getSession().getId();
        }

        byte[] encrypt(byte[] plain) throws Exception {
            final var src = ByteBuffer.wrap(plain);
            final var out = ByteBuffer.allocate(plain.length + 4 * engine.getSession().getPacketBufferSize());
            while (src.hasRemaining()) {
                assertEquals(SSLEngineResult.Status.OK, engine.wrap(src, out).getStatus());
            }
            out.flip();
            final var bytes = new byte[out.remaining()];
            out.get(bytes);
            return bytes;
        }

        boolean isHandshakeDone() {
            final var status = engine.getHandshakeStatus();
            return status == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING || status == SSLEngineResult.HandshakeStatus.FINISHED;
        }

        byte[] readApplicationData(int expected) throws Exception {
            final var app = ByteBuffer.allocate(Math.max(expected, engine.getSession().getApplicationBufferSize()) * 2);
            final var deadline = System.nanoTime() + TIMEOUT_NANOS;
            while (app.position() < expected) {
                assertTrue("timed out reading application data", System.nanoTime() < deadline);
                // unwrap whatever is already buffered (a session ticket may precede the data) before reading more
                netIn.flip();
                final var result = netIn.hasRemaining() ? engine.unwrap(netIn, app) : null;
                netIn.compact();
                if (result != null && result.getStatus() == SSLEngineResult.Status.OK && result.bytesConsumed() > 0) {
                    continue;
                }
                if (channel.read(netIn) < 0) {
                    throw new AssertionError("server closed the connection");
                }
            }
            app.flip();
            final var bytes = new byte[app.remaining()];
            app.get(bytes);
            return bytes;
        }

        /**
         * Reads until the server's close_notify and the end of the stream.
         *
         * @return true when a close_notify arrived before the end of the stream
         */
        boolean readUntilClosed() throws Exception {
            final var app = ByteBuffer.allocate(engine.getSession().getApplicationBufferSize());
            final var deadline = System.nanoTime() + TIMEOUT_NANOS;
            var isCloseNotifySeen = false;
            for (; ; ) {
                assertTrue("timed out waiting for the server to close", System.nanoTime() < deadline);
                final var n = channel.read(netIn);
                netIn.flip();
                while (netIn.hasRemaining()) {
                    final var result = engine.unwrap(netIn, app);
                    app.clear();
                    if (result.getStatus() == SSLEngineResult.Status.CLOSED) {
                        isCloseNotifySeen = true;
                    }
                    if (result.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW || result.bytesConsumed() == 0) {
                        break;
                    }
                }
                netIn.compact();
                if (n < 0) {
                    return isCloseNotifySeen;
                }
                if (n == 0) {
                    Os.sleep(5);
                }
            }
        }

        /**
         * Starts a new handshake on an established connection: a renegotiation in TLS 1.2, a KeyUpdate in TLS 1.3.
         */
        void startNewHandshake() throws Exception {
            engine.beginHandshake();
            final var out = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
            engine.wrap(ByteBuffer.allocate(0), out);
            out.flip();
            while (out.hasRemaining()) {
                channel.write(out);
            }
        }

        void stepHandshake() throws Exception {
            switch (engine.getHandshakeStatus()) {
                case NEED_TASK -> {
                    Runnable task;
                    while ((task = engine.getDelegatedTask()) != null) {
                        task.run();
                    }
                }
                case NEED_WRAP -> {
                    final var out = ByteBuffer.allocate(engine.getSession().getPacketBufferSize());
                    engine.wrap(ByteBuffer.allocate(0), out);
                    out.flip();
                    while (out.hasRemaining()) {
                        channel.write(out);
                    }
                }
                case NEED_UNWRAP, NEED_UNWRAP_AGAIN -> {
                    if (channel.read(netIn) < 0) {
                        throw new AssertionError("server closed the connection during the handshake");
                    }
                    netIn.flip();
                    engine.unwrap(netIn, ByteBuffer.allocate(engine.getSession().getApplicationBufferSize()));
                    netIn.compact();
                }
                default -> {
                }
            }
        }

        void writeRaw(byte[] bytes) throws Exception {
            final var buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
        }
    }

    /**
     * A JDK TLS client on the far end of a {@link MemoryTransport}, stepped from the test thread. It keeps every
     * byte the server sent, so a test can count the records on the wire, and every byte of plaintext it decrypted.
     */
    private static final class MemoryClient {
        private static final ByteBuffer NOTHING = ByteBuffer.allocate(0);
        final SSLEngine engine;
        SSLException failure;
        boolean isCloseNotifySeen;
        private final ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
        private final ByteArrayOutputStream plaintext = new ByteArrayOutputStream();
        private final MemoryTransport transport;
        private final ByteArrayOutputStream wire = new ByteArrayOutputStream();
        private ByteBuffer appIn = ByteBuffer.allocate(64 * 1024);
        private boolean isHandshakeDone;
        private ByteBuffer netIn = ByteBuffer.allocate(64 * 1024);

        MemoryClient(SSLContext context, MemoryTransport transport, String protocol) throws SSLException {
            this.transport = transport;
            // host and port only name the entry in the context's session cache
            engine = context.createSSLEngine("localhost", 1);
            engine.setUseClientMode(true);
            engine.setEnabledProtocols(new String[]{protocol});
            engine.beginHandshake();
        }

        void assertHealthy() {
            if (failure != null) {
                throw new AssertionError("the client engine failed: " + failure, failure);
            }
        }

        /**
         * Gives the handshake up: closing the outbound side of an unfinished handshake sends user_canceled and
         * close_notify.
         */
        void cancel() throws SSLException {
            engine.closeOutbound();
            //noinspection StatementWithEmptyBody
            while (wrapControl() > 0) {
                // until the engine has wrapped everything it closes with
            }
        }

        byte[] encrypt(byte[] plain) throws SSLException {
            final var out = new ByteArrayOutputStream();
            final var src = ByteBuffer.wrap(plain);
            while (src.hasRemaining()) {
                netOut.clear();
                assertEquals(SSLEngineResult.Status.OK, engine.wrap(src, netOut).getStatus());
                netOut.flip();
                out.write(netOut.array(), 0, netOut.limit());
            }
            return out.toByteArray();
        }

        /**
         * Asks for {@code updates} key updates, each of which obliges the server to answer, with a data record of
         * one byte behind every {@value #KEY_UPDATES_PER_DATA_RECORD} of them and behind the last.
         *
         * @return the data sent along
         */
        byte[] floodKeyUpdates(int updates) throws SSLException {
            final var data = new ByteArrayOutputStream();
            for (var i = 1; i <= updates; i++) {
                keyUpdate();
                if (i % KEY_UPDATES_PER_DATA_RECORD == 0 || i == updates) {
                    final var b = (byte) ('a' + data.size() % 26);
                    write(new byte[]{b});
                    data.write(b);
                }
            }
            return data.toByteArray();
        }

        boolean isHandshakeDone() {
            return isHandshakeDone;
        }

        /**
         * Asks for a TLS 1.3 key update, which obliges the server to answer with one of its own.
         */
        void keyUpdate() throws SSLException {
            engine.beginHandshake();
            assertTrue("a key update takes a record", wrapControl() > 0);
        }

        byte[] plaintext() {
            return plaintext.toByteArray();
        }

        /**
         * Feeds the engine everything the server has written and does all the work that needs no more bytes from
         * the server.
         */
        void pump() {
            final var bytes = transport.toClient.takeAll();
            wire.writeBytes(bytes);
            if (netIn.remaining() < bytes.length) {
                final var bigger = ByteBuffer.allocate(Math.max(2 * netIn.capacity(), netIn.position() + bytes.length));
                netIn.flip();
                bigger.put(netIn);
                netIn = bigger;
            }
            netIn.put(bytes);
            if (failure != null) {
                // a failed engine reads nothing more
                return;
            }
            try {
                for (var steps = 0; ; steps++) {
                    assertTrue("the client engine spins", steps < 10_000_000);
                    switch (engine.getHandshakeStatus()) {
                        case NEED_TASK -> {
                            Runnable task;
                            while ((task = engine.getDelegatedTask()) != null) {
                                task.run();
                            }
                        }
                        case NEED_WRAP -> {
                            if (wrapControl() == 0) {
                                return;
                            }
                        }
                        default -> {
                            if (!unwrapRecord()) {
                                return;
                            }
                        }
                    }
                }
            } catch (SSLException e) {
                failure = e;
            }
        }

        byte[] wire() {
            return wire.toByteArray();
        }

        int wireSize() {
            return wire.size();
        }

        void write(byte[] plain) throws SSLException {
            final var bytes = encrypt(plain);
            transport.toServer.append(bytes, 0, bytes.length);
        }

        /**
         * @return false when the engine needs more bytes from the server to go on
         */
        private boolean unwrapRecord() throws SSLException {
            netIn.flip();
            try {
                if (!netIn.hasRemaining()) {
                    return false;
                }
                appIn.clear();
                final var result = engine.unwrap(netIn, appIn);
                if (result.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.FINISHED) {
                    isHandshakeDone = true;
                }
                plaintext.write(appIn.array(), 0, appIn.position());
                return switch (result.getStatus()) {
                    case BUFFER_OVERFLOW -> {
                        appIn = ByteBuffer.allocate(2 * appIn.capacity());
                        yield true;
                    }
                    case BUFFER_UNDERFLOW -> false;
                    case CLOSED -> {
                        // the server's close_notify; whatever follows it stays unread
                        isCloseNotifySeen |= result.bytesConsumed() > 0;
                        yield false;
                    }
                    default -> result.bytesConsumed() > 0
                            || engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_TASK
                            || engine.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.NEED_WRAP;
                };
            } finally {
                netIn.compact();
            }
        }

        /**
         * Wraps one record of handshake, alert or key update output and puts it on the wire.
         *
         * @return the bytes wrapped
         */
        private int wrapControl() throws SSLException {
            netOut.clear();
            final var result = engine.wrap(NOTHING, netOut);
            if (result.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.FINISHED) {
                isHandshakeDone = true;
            }
            netOut.flip();
            transport.toServer.append(netOut.array(), 0, netOut.limit());
            return netOut.limit();
        }
    }

    /**
     * A transport that lives in the test. The plain socket under the TLS socket reaches the network only through
     * these methods, keyed by a made-up fd, so its bytes go to two queues, and the test decides how many bytes each
     * write takes and when the peer hangs up.
     */
    private static final class MemoryTransport extends NetworkFacadeImpl {
        final ByteQueue toClient = new ByteQueue();
        final ByteQueue toServer = new ByteQueue();
        // the next writes take nothing, as when the peer's window is full
        int blockedSends;
        int closeCalls;
        // once the bytes for the server run out, reads report the end of the stream
        boolean isPeerClosed;
        // the most TLS buffer memory in use during any read or write
        long maxTlsMemory;
        int recvCalls;
        // what writes return instead of taking bytes, such as a disconnect code; 0 lets them through
        int sendErrorCode;
        // how many bytes the writes take in all before they take nothing
        long sendBudget = Long.MAX_VALUE;
        int shutdownWriteCalls;
        // reads that asked for no bytes: recv(2) returns 0 for them, which the socket would take for a disconnect
        int zeroLengthReads;
        private final long tlsMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS);

        @Override
        public int close(long fd) {
            closeCalls++;
            return 0;
        }

        @Override
        public void close(long fd, Log logger) {
            closeCalls++;
        }

        @Override
        public int recvRaw(long fd, long buffer, int bufferLen) {
            recvCalls++;
            maxTlsMemory = Math.max(maxTlsMemory, tlsMemory());
            if (bufferLen <= 0) {
                zeroLengthReads++;
                return Net.EOTHERDISCONNECT;
            }
            final var available = toServer.available();
            if (available == 0) {
                return isPeerClosed ? Net.EOTHERDISCONNECT : 0;
            }
            final var n = Math.min(bufferLen, available);
            toServer.readToNative(buffer, n);
            return n;
        }

        @Override
        public int sendRaw(long fd, long buffer, int bufferLen) {
            maxTlsMemory = Math.max(maxTlsMemory, tlsMemory());
            if (sendErrorCode != 0) {
                return sendErrorCode;
            }
            if (shutdownWriteCalls > 0) {
                // as on a kernel socket, nothing goes out after shutdown(SHUT_WR)
                return Net.EPEERDISCONNECT;
            }
            if (blockedSends > 0) {
                blockedSends--;
                return 0;
            }
            final var n = (int) Math.min(bufferLen, sendBudget);
            sendBudget -= n;
            toClient.appendFromNative(buffer, n);
            return n;
        }

        @Override
        public int shutdown(long fd, int how) {
            if (how == Net.SHUT_WR) {
                shutdownWriteCalls++;
            }
            return 0;
        }

        /**
         * Makes the transport that of a new connection; closeCalls goes on counting.
         */
        void reset() {
            toClient.takeAll();
            toServer.takeAll();
            sendBudget = Long.MAX_VALUE;
            shutdownWriteCalls = 0;
        }

        /**
         * @return the bytes of TLS buffers in use since this transport was made: those of its connection
         */
        long tlsMemory() {
            return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS) - tlsMemBefore;
        }
    }

    /**
     * A server engine that passes every call to a JDK engine, except where a test scripts it: a step decides the
     * result of a wrap or unwrap, and a mapper changes the handshake status the engine reports. The JDK engine never
     * gives the socket such results; the steps stand in for an engine that does.
     */
    private static final class ScriptedEngine extends SSLEngine {
        final SSLEngine delegate;
        // maps the handshake status the engine reports, in results and from getHandshakeStatus(); null keeps it
        UnaryOperator<SSLEngineResult.HandshakeStatus> handshakeStatusMapper;
        // makes isOutboundDone() report false, whatever the engine's state
        boolean isOutboundNeverDone;
        // decides the results of unwrap(src, dst) in place of the engine; null passes the calls on
        EngineStep unwrapStep;
        // decides the results of wrap(src, dst) in place of the engine; null passes the calls on
        EngineStep wrapStep;

        ScriptedEngine() throws Exception {
            delegate = TlsFuzzSupport.newServerContext().createSSLEngine();
        }

        @Override
        public void beginHandshake() throws SSLException {
            delegate.beginHandshake();
        }

        @Override
        public void closeInbound() throws SSLException {
            delegate.closeInbound();
        }

        @Override
        public void closeOutbound() {
            delegate.closeOutbound();
        }

        @Override
        public Runnable getDelegatedTask() {
            return delegate.getDelegatedTask();
        }

        @Override
        public boolean getEnableSessionCreation() {
            return delegate.getEnableSessionCreation();
        }

        @Override
        public String[] getEnabledCipherSuites() {
            return delegate.getEnabledCipherSuites();
        }

        @Override
        public String[] getEnabledProtocols() {
            return delegate.getEnabledProtocols();
        }

        @Override
        public SSLEngineResult.HandshakeStatus getHandshakeStatus() {
            return map(delegate.getHandshakeStatus());
        }

        @Override
        public boolean getNeedClientAuth() {
            return delegate.getNeedClientAuth();
        }

        @Override
        public SSLSession getSession() {
            return delegate.getSession();
        }

        @Override
        public String[] getSupportedCipherSuites() {
            return delegate.getSupportedCipherSuites();
        }

        @Override
        public String[] getSupportedProtocols() {
            return delegate.getSupportedProtocols();
        }

        @Override
        public boolean getUseClientMode() {
            return delegate.getUseClientMode();
        }

        @Override
        public boolean getWantClientAuth() {
            return delegate.getWantClientAuth();
        }

        @Override
        public boolean isInboundDone() {
            return delegate.isInboundDone();
        }

        @Override
        public boolean isOutboundDone() {
            return !isOutboundNeverDone && delegate.isOutboundDone();
        }

        @Override
        public void setEnableSessionCreation(boolean flag) {
            delegate.setEnableSessionCreation(flag);
        }

        @Override
        public void setEnabledCipherSuites(String[] suites) {
            delegate.setEnabledCipherSuites(suites);
        }

        @Override
        public void setEnabledProtocols(String[] protocols) {
            delegate.setEnabledProtocols(protocols);
        }

        @Override
        public void setNeedClientAuth(boolean need) {
            delegate.setNeedClientAuth(need);
        }

        @Override
        public void setUseClientMode(boolean mode) {
            delegate.setUseClientMode(mode);
        }

        @Override
        public void setWantClientAuth(boolean want) {
            delegate.setWantClientAuth(want);
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer dst) throws SSLException {
            return map(unwrapStep != null ? unwrapStep.apply(delegate, src, dst) : delegate.unwrap(src, dst));
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) throws SSLException {
            return delegate.unwrap(src, dsts, offset, length);
        }

        @Override
        public SSLEngineResult wrap(ByteBuffer src, ByteBuffer dst) throws SSLException {
            return map(wrapStep != null ? wrapStep.apply(delegate, src, dst) : delegate.wrap(src, dst));
        }

        @Override
        public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) throws SSLException {
            return delegate.wrap(srcs, offset, length, dst);
        }

        /**
         * @return a context that hands out this engine: the socket asks for one engine per TLS session
         */
        SSLContext context() {
            final var engine = this;
            return new SSLContext(new SSLContextSpi() {
                @Override
                protected SSLEngine engineCreateSSLEngine() {
                    return engine;
                }

                @Override
                protected SSLEngine engineCreateSSLEngine(String host, int port) {
                    return engine;
                }

                @Override
                protected SSLSessionContext engineGetClientSessionContext() {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected SSLSessionContext engineGetServerSessionContext() {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected SSLServerSocketFactory engineGetServerSocketFactory() {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected SSLSocketFactory engineGetSocketFactory() {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected void engineInit(KeyManager[] keyManagers, TrustManager[] trustManagers, SecureRandom random) {
                }
            }, null, "TLS") {
            };
        }

        private SSLEngineResult.HandshakeStatus map(SSLEngineResult.HandshakeStatus status) {
            return handshakeStatusMapper != null ? handshakeStatusMapper.apply(status) : status;
        }

        private SSLEngineResult map(SSLEngineResult result) {
            return handshakeStatusMapper != null
                    ? new SSLEngineResult(result.getStatus(), map(result.getHandshakeStatus()), result.bytesConsumed(), result.bytesProduced())
                    : result;
        }
    }
}
