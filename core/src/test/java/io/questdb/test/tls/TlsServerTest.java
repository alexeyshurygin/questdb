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

import io.questdb.Bootstrap;
import io.questdb.PropertyKey;
import io.questdb.client.Sender;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import io.questdb.tls.TlsBootstrapConfiguration;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;

/**
 * Starts a real server through {@link TlsBootstrapConfiguration}, the way {@code TlsServerMain} does, and talks to
 * it over every TLS listener with real clients.
 */
public class TlsServerTest extends AbstractBootstrapTest {
    private static final long AWAIT_NANOS = 30_000_000_000L;
    private static final String CROSS_ORIGIN_REJECTED = "cross-origin browser request rejected: Origin does not match Host and is not listed in http.browser.allowed.origins";
    private static final String QWP_CROSS_ORIGIN_REJECTED = "Origin is not same-origin with Host on QWP WebSocket";
    private static String certPath;
    private static int httpMinPort;
    private static int httpPort;
    private static int ilpPort;
    private static String keyPath;
    private static boolean opensslAvailable;
    private static int pgPort;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractBootstrapTest.setUpStatic();
        final var certDir = temp.newFolder("tls-certs");
        certPath = new File(certDir, "server.crt").getAbsolutePath();
        keyPath = new File(certDir, "server.key").getAbsolutePath();
        opensslAvailable = generateCertificate("localhost", certPath, "-newkey", "rsa:2048", "-keyout", keyPath);
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // OS-assigned free ports, not the base class's fixed range: a fixed port can collide with another
        // listener on the host (a tunnel to a real server, for one) and the test would talk to that instead
        final int[] ports = freePorts(4);
        httpPort = ports[0];
        httpMinPort = ports[1];
        pgPort = ports[2];
        ilpPort = ports[3];
        writeConfiguration(
                "tls.enabled=true",
                "tls.cert.path=" + certPath,
                "tls.private.key.path=" + keyPath,
                // plaintext health endpoint, as deployments use it
                "http.min.tls.enabled=false",
                // one network worker: a client that holds it shows up as latency for every other client
                "shared.network.worker.count=1",
                "cairo.wal.enabled.default=true"
        );
        dbPath.parent().$();
    }

    @Test
    public void testEachListenerServesItsOwnCertificate() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        // a certificate and a key for each listener, and no global ones
        final var certDir = temp.newFolder("tls-listener-certs");
        final var settings = new ArrayList<String>();
        settings.add("tls.enabled=true");
        settings.add("shared.network.worker.count=1");
        for (String listener : new String[]{"http", "http.min", "line.tcp", "pg"}) {
            final var listenerCertPath = new File(certDir, listener + ".crt").getAbsolutePath();
            final var listenerKeyPath = new File(certDir, listener + ".key").getAbsolutePath();
            Assert.assertTrue(generateCertificate(listener + ".test", listenerCertPath, "-newkey", "rsa:2048", "-keyout", listenerKeyPath));
            settings.add(listener + ".tls.cert.path=" + listenerCertPath);
            settings.add(listener + ".tls.private.key.path=" + listenerKeyPath);
        }
        writeConfiguration(settings.toArray(new String[0]));
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                Assert.assertEquals(readCertificate(new File(certDir, "http.crt").getAbsolutePath()), servedCertificate(httpPort));
                Assert.assertEquals(readCertificate(new File(certDir, "http.min.crt").getAbsolutePath()), servedCertificate(httpMinPort));
                Assert.assertEquals(readCertificate(new File(certDir, "line.tcp.crt").getAbsolutePath()), servedCertificate(ilpPort));
                Assert.assertEquals(readCertificate(new File(certDir, "pg.crt").getAbsolutePath()), servedCertificate(pgPort));
                // the listeners serve real clients too
                try (Sender sender = Sender.fromConfig("tcps::addr=127.0.0.1:" + ilpPort + ";tls_verify=unsafe_off;")) {
                    writeRows(sender, "own_certs");
                }
                awaitCount("own_certs", 10);
                TestUtils.assertContains(httpsGet("/exec?query=SELECT%20count()%20FROM%20own_certs"), "\"dataset\":[[10]]");
            }
        });
    }

    @Test
    public void testHttpsHostNameCheck() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        final var rejected = "host name rejected: without authentication, the server serves only IP addresses, "
                + "single-label names, special-use domains such as localhost, and the names listed in http.allowed.hosts";
        assertMemoryLeak(() -> {
            // TLS does not exempt a request from the host name check: without HTTP authentication, the DNS
            // name of the certificate is refused until http.allowed.hosts lists it
            try (TestServerMain ignored = startTlsServer()) {
                final var response = httpsGetWithHost("questdb.example.com:" + httpPort, "/exec?query=SELECT%2042");
                TestUtils.assertContains(response, "HTTP/1.1 403 ");
                TestUtils.assertContains(response, rejected);
                Assert.assertFalse(response, response.contains("dataset"));
                // names an attacker cannot point at the server in public DNS need no setting
                for (String host : new String[]{"127.0.0.1:" + httpPort, "localhost", "questdb", "questdb.internal"}) {
                    final var served = httpsGetWithHost(host, "/exec?query=SELECT%2042");
                    TestUtils.assertContains(served, "HTTP/1.1 200 ");
                    TestUtils.assertContains(served, "\"dataset\":[[42]]");
                }
            }
            writeConfiguration(
                    "tls.enabled=true",
                    "tls.cert.path=" + certPath,
                    "tls.private.key.path=" + keyPath,
                    "shared.network.worker.count=1",
                    PropertyKey.HTTP_ALLOWED_HOSTS.getPropertyPath() + "=questdb.example.com,.corp.example.com"
            );
            try (TestServerMain ignored = startTlsServer()) {
                for (String host : new String[]{"questdb.example.com:" + httpPort, "QuestDB.Example.com", "db1.corp.example.com"}) {
                    final var served = httpsGetWithHost(host, "/exec?query=SELECT%2042");
                    TestUtils.assertContains(served, "HTTP/1.1 200 ");
                    TestUtils.assertContains(served, "\"dataset\":[[42]]");
                }
                // a name that is not listed stays refused
                for (String host : new String[]{"other.example.com", "questdb.example.com.evil.org"}) {
                    final var response = httpsGetWithHost(host, "/exec?query=SELECT%2042");
                    TestUtils.assertContains(response, "HTTP/1.1 403 ");
                    TestUtils.assertContains(response, rejected);
                    Assert.assertFalse(response, response.contains("dataset"));
                }
            }
        });
    }

    @Test
    public void testHttpsQuery() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                TestUtils.assertContains(httpsGet("/exec?query=SELECT%2042%20AS%20val"), "\"dataset\":[[42]]");
            }
        });
    }

    @Test
    public void testIlpOverHttps() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                try (Sender sender = Sender.fromConfig("https::addr=127.0.0.1:" + httpPort + ";tls_verify=unsafe_off;")) {
                    writeRows(sender, "ilp_https");
                }
                awaitCount("ilp_https", 10);
            }
        });
    }

    @Test
    public void testIlpOverTcpTls() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                try (Sender sender = Sender.fromConfig("tcps::addr=127.0.0.1:" + ilpPort + ";tls_verify=unsafe_off;")) {
                    writeRows(sender, "ilp_tcps");
                }
                awaitCount("ilp_tcps", 10);
            }
        });
    }

    @Test
    public void testListenerThatIsOffNeedsNoCertificate() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        // TLS for every listener, certificates for the two that are on, and no global ones
        writeConfiguration(
                "tls.enabled=true",
                "http.tls.cert.path=" + certPath,
                "http.tls.private.key.path=" + keyPath,
                "http.min.enabled=false",
                "line.tcp.enabled=false",
                "pg.tls.cert.path=" + certPath,
                "pg.tls.private.key.path=" + keyPath,
                "shared.network.worker.count=1"
        );
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                TestUtils.assertContains(httpsGet("/exec?query=SELECT%2042"), "\"dataset\":[[42]]");
                Assert.assertEquals(readCertificate(certPath), servedCertificate(pgPort));
                // the listeners that are off have no port, neither a TLS one nor a plaintext one
                for (int port : new int[]{httpMinPort, ilpPort}) {
                    Assert.assertThrows(java.net.ConnectException.class, () -> new java.net.Socket("127.0.0.1", port).close());
                }
            }
        });
    }

    @Test
    public void testOwnCertificateWithInheritedKey() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        // PGWire has a certificate of its own, issued for the global key; the other listeners use the global pair
        final var pgCertPath = new File(temp.newFolder("tls-inherited-key"), "pg.crt").getAbsolutePath();
        Assert.assertTrue(generateCertificate("pg.test", pgCertPath, "-new", "-key", keyPath));
        writeConfiguration(
                "tls.enabled=true",
                "tls.cert.path=" + certPath,
                "tls.private.key.path=" + keyPath,
                "pg.tls.cert.path=" + pgCertPath,
                "shared.network.worker.count=1"
        );
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                Assert.assertEquals(readCertificate(pgCertPath), servedCertificate(pgPort));
                Assert.assertEquals(readCertificate(certPath), servedCertificate(httpPort));
            }
        });
    }

    @Test
    public void testPgOverTlsAndPlaintextRefused() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                try (Connection connection = tlsPgConnection();
                     Statement statement = connection.createStatement();
                     ResultSet rs = statement.executeQuery("SELECT 7 AS seven")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(7, rs.getInt(1));
                }
                try (Connection ignored2 = DriverManager.getConnection(
                        "jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb?sslmode=disable", "admin", "quest"
                )) {
                    Assert.fail("plaintext PGWire must be refused on a TLS listener");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "request SSL message expected");
                }
            }
        });
    }

    @Test
    public void testBrowserOriginOverNativeTlsIsSecure() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        final var https = "https://localhost:" + httpPort;
        final var http = "http://localhost:" + httpPort;
        assertMemoryLeak(() -> {
            // The server decides whether a browser's Origin is the origin of Host by the scheme the
            // connection has: https over TLS, http otherwise. A connection that the server's own TLS
            // socket encrypts counts as secure, without browser.tls.termination.enabled.
            try (TestServerMain ignored = startTlsServer()) {
                var response = browserRequest(true, "/exec?query=SELECT%2042", https, false);
                TestUtils.assertContains(response, "HTTP/1.1 200 ");
                TestUtils.assertContains(response, "\"dataset\":[[42]]");
                // the http origin of the same host is another origin for a TLS connection
                response = browserRequest(true, "/exec?query=SELECT%2042", http, false);
                TestUtils.assertContains(response, "HTTP/1.1 403 ");
                TestUtils.assertContains(response, CROSS_ORIGIN_REJECTED);
                Assert.assertFalse(response, response.contains("dataset"));
                // QWP ingress and egress, the WebSocket endpoints
                for (String path : new String[]{"/write/v4", "/read/v1"}) {
                    TestUtils.assertContains(browserRequest(true, path, https, true), "HTTP/1.1 101 Switching Protocols");
                    response = browserRequest(true, path, http, true);
                    TestUtils.assertContains(response, "HTTP/1.1 400 ");
                    TestUtils.assertContains(response, QWP_CROSS_ORIGIN_REJECTED);
                }
            }
        });
    }

    @Test
    public void testBrowserOriginOverPlaintextIsNotSecure() throws Exception {
        final var https = "https://localhost:" + httpPort;
        final var http = "http://localhost:" + httpPort;
        // the same server without TLS on its listeners
        writeConfiguration("tls.enabled=false", "shared.network.worker.count=1");
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                var response = browserRequest(false, "/exec?query=SELECT%2042", http, false);
                TestUtils.assertContains(response, "HTTP/1.1 200 ");
                TestUtils.assertContains(response, "\"dataset\":[[42]]");
                // an https page cannot have come over this connection, unless a proxy terminates TLS
                response = browserRequest(false, "/exec?query=SELECT%2042", https, false);
                TestUtils.assertContains(response, "HTTP/1.1 403 ");
                TestUtils.assertContains(
                        response,
                        "cross-origin browser request rejected: Origin is the https origin of Host, but the connection is "
                                + "plaintext; behind a TLS-terminating proxy, set browser.tls.termination.enabled=true"
                );
                Assert.assertFalse(response, response.contains("dataset"));
                for (String path : new String[]{"/write/v4", "/read/v1"}) {
                    TestUtils.assertContains(browserRequest(false, path, http, true), "HTTP/1.1 101 Switching Protocols");
                    response = browserRequest(false, path, https, true);
                    TestUtils.assertContains(response, "HTTP/1.1 400 ");
                    TestUtils.assertContains(response, QWP_CROSS_ORIGIN_REJECTED);
                }
            }
        });
    }

    @Test
    public void testPlaintextListenerOfTlsServerIsNotSecure() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        // TLS on PGWire and ILP only: the HTTP listener of this server stays plaintext, and the TLS
        // of the other listeners does not make its connections secure
        writeConfiguration(
                "tls.enabled=true",
                "tls.cert.path=" + certPath,
                "tls.private.key.path=" + keyPath,
                "http.tls.enabled=false",
                "http.min.tls.enabled=false",
                "shared.network.worker.count=1"
        );
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                TestUtils.assertContains(
                        browserRequest(false, "/exec?query=SELECT%2042", "http://localhost:" + httpPort, false),
                        "\"dataset\":[[42]]"
                );
                final var response = browserRequest(false, "/exec?query=SELECT%2042", "https://localhost:" + httpPort, false);
                TestUtils.assertContains(response, "HTTP/1.1 403 ");
                Assert.assertFalse(response, response.contains("dataset"));
                TestUtils.assertContains(
                        browserRequest(false, "/write/v4", "https://localhost:" + httpPort, true),
                        QWP_CROSS_ORIGIN_REJECTED
                );
                // PGWire of the same server does speak TLS
                try (Connection connection = tlsPgConnection(); Statement statement = connection.createStatement();
                     ResultSet rs = statement.executeQuery("SELECT 42")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(42, rs.getInt(1));
                }
            }
        });
    }

    @Test
    public void testQwpBrowserOriginOverNativeTls() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                // native TLS makes the connection secure, so the server's own https origin is same-origin
                TestUtils.assertContains(
                        qwpUpgradeStatusLine("https://localhost:" + httpPort),
                        "101 Switching Protocols"
                );
                // an http origin does not match a TLS connection: a browser upgrade from it is cross-origin
                final var refused = qwpUpgradeStatusLine("http://localhost:" + httpPort);
                Assert.assertFalse("cross-scheme origin must be refused: " + refused, refused.contains("101"));
            }
        });
    }

    @Test
    public void testQwpOverTls() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                try (Sender sender = Sender.fromConfig("wss::addr=127.0.0.1:" + httpPort + ";tls_verify=unsafe_off;")) {
                    writeRows(sender, "qwp_wss");
                }
                awaitCount("qwp_wss", 10);
            }
        });
    }

    @Test
    public void testReadOnlyInstanceNeedsNoCertificateForIlp() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        // ILP/TCP has TLS and no certificate, and is not switched off: a read-only instance does not open it
        writeConfiguration(
                "readonly=true",
                "tls.enabled=true",
                "http.tls.cert.path=" + certPath,
                "http.tls.private.key.path=" + keyPath,
                "http.min.tls.cert.path=" + certPath,
                "http.min.tls.private.key.path=" + keyPath,
                "pg.tls.cert.path=" + certPath,
                "pg.tls.private.key.path=" + keyPath,
                "shared.network.worker.count=1"
        );
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                TestUtils.assertContains(httpsGet("/exec?query=SELECT%2042"), "\"dataset\":[[42]]");
                Assert.assertEquals(readCertificate(certPath), servedCertificate(pgPort));
                Assert.assertThrows(java.net.ConnectException.class, () -> new java.net.Socket("127.0.0.1", ilpPort).close());
            }
        });
    }

    @Test
    public void testStalledHandshakesDoNotBlockOtherClients() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        assertMemoryLeak(() -> {
            try (TestServerMain ignored = startTlsServer()) {
                final var stalled = new ArrayList<java.net.Socket>();
                try {
                    // PGWire clients that ask for TLS and then never send a ClientHello
                    for (var i = 0; i < 3; i++) {
                        final var socket = new java.net.Socket("127.0.0.1", pgPort);
                        stalled.add(socket);
                        final OutputStream out = socket.getOutputStream();
                        out.write(new byte[]{0, 0, 0, 8, 0x04, (byte) 0xd2, 0x16, 0x2f});
                        out.flush();
                        final InputStream in = socket.getInputStream();
                        Assert.assertEquals('S', in.read());
                    }
                    // HTTPS clients that send the first byte of a TLS record and stop
                    for (var i = 0; i < 3; i++) {
                        final var socket = new java.net.Socket("127.0.0.1", httpPort);
                        stalled.add(socket);
                        socket.getOutputStream().write(0x16);
                        socket.getOutputStream().flush();
                    }
                    // Before the handshake became non-blocking, each stalled client held the single network worker
                    // for the whole handshake spin (seconds per client), and these calls queued behind them.
                    final var start = System.nanoTime();
                    try (Connection connection = tlsPgConnection();
                         Statement statement = connection.createStatement();
                         ResultSet rs = statement.executeQuery("SELECT 1")) {
                        Assert.assertTrue(rs.next());
                    }
                    TestUtils.assertContains(httpsGet("/exec?query=SELECT%201"), "\"dataset\":[[1]]");
                    final var elapsedMillis = (System.nanoTime() - start) / 1_000_000;
                    Assert.assertTrue(
                            "stalled TLS handshakes delayed other clients by " + elapsedMillis + "ms",
                            elapsedMillis < 5_000
                    );
                } finally {
                    for (var socket : stalled) {
                        socket.close();
                    }
                }
                // the server keeps serving after the stalled clients leave
                TestUtils.assertContains(httpsGet("/exec?query=SELECT%202"), "\"dataset\":[[2]]");
            }
        });
    }

    @Test
    public void testTlsConfiguredThroughEnvironment() throws Exception {
        Assume.assumeTrue("openssl not available", opensslAvailable);
        assertMemoryLeak(() -> {
            // server.conf without TLS settings: the environment enables TLS for the HTTP listener only
            writeConfiguration("shared.network.worker.count=1");
            final var env = new java.util.HashMap<String, String>();
            env.put("QDB_HTTP_TLS_ENABLED", "true");
            env.put("QDB_HTTP_TLS_CERT_PATH", certPath);
            env.put("QDB_HTTP_TLS_PRIVATE_KEY_PATH", keyPath);
            final var bootstrapConfiguration = new TlsBootstrapConfiguration() {
                @Override
                public java.util.Map<String, String> getEnv() {
                    return env;
                }
            };
            try (TestServerMain serverMain = new TestServerMain(new Bootstrap(bootstrapConfiguration, getServerMainArgs()))) {
                serverMain.start();
                TestUtils.assertContains(httpsGet("/exec?query=SELECT%203"), "\"dataset\":[[3]]");
                // PGWire stays plaintext
                try (Connection connection = DriverManager.getConnection(
                        "jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb?sslmode=disable", "admin", "quest");
                     Statement statement = connection.createStatement();
                     ResultSet rs = statement.executeQuery("SELECT 4")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(4, rs.getInt(1));
                }
            }
        });
    }

    private static void awaitCount(String table, long expected) throws Exception {
        final var deadline = System.nanoTime() + AWAIT_NANOS;
        long count = -1;
        while (System.nanoTime() < deadline) {
            try (Connection connection = tlsPgConnection();
                 Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery("SELECT count() FROM '" + table + "'")) {
                Assert.assertTrue(rs.next());
                count = rs.getLong(1);
                if (count == expected) {
                    return;
                }
            } catch (SQLException e) {
                // the table does not exist yet
            }
            Thread.sleep(50);
        }
        Assert.fail("expected " + expected + " rows in " + table + ", got " + count);
    }

    /**
     * Sends one request the way a browser page of {@code origin} does, with Host set to the server's
     * own localhost name, over TLS or in plaintext, and returns the response: its head, and its body
     * unless the server switched protocols.
     */
    private static String browserRequest(boolean isTls, String pathAndQuery, String origin, boolean isUpgrade) throws Exception {
        try (var socket = isTls
                ? trustAllContext().getSocketFactory().createSocket("127.0.0.1", httpPort)
                : new java.net.Socket("127.0.0.1", httpPort)) {
            socket.setSoTimeout(10_000);
            final var request = "GET " + pathAndQuery + " HTTP/1.1\r\n"
                    + "Host: localhost:" + httpPort + "\r\n"
                    + (isUpgrade
                    ? "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: x3JJHMbDL1EzLkh9GBhXDw==\r\n"
                    : "Connection: close\r\n")
                    + "Origin: " + origin + "\r\n"
                    + "\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            final var response = new java.io.ByteArrayOutputStream();
            final InputStream in = socket.getInputStream();
            try {
                for (int b = in.read(); b >= 0; b = in.read()) {
                    response.write(b);
                    final var text = response.toString(StandardCharsets.UTF_8);
                    final int headEnd = text.indexOf("\r\n\r\n");
                    if (headEnd < 0) {
                        continue;
                    }
                    if (text.startsWith("HTTP/1.1 101 ")) {
                        break;
                    }
                    final var head = text.substring(0, headEnd).toLowerCase();
                    final int lengthAt = head.indexOf("content-length:");
                    if (lengthAt >= 0) {
                        final int lineEnd = head.indexOf("\r\n", lengthAt);
                        final int length = Integer.parseInt(head.substring(lengthAt + 15, lineEnd < 0 ? head.length() : lineEnd).trim());
                        if (text.getBytes(StandardCharsets.UTF_8).length >= headEnd + 4 + length) {
                            break;
                        }
                    } else if (text.endsWith("\r\n0\r\n\r\n")) {
                        // the last chunk
                        break;
                    }
                }
            } catch (javax.net.ssl.SSLException | java.net.SocketException e) {
                // the server closed the connection without a TLS close_notify: the response is complete
            }
            return response.toString(StandardCharsets.UTF_8);
        }
    }

    // Different free ports. Each probe stays open until every port is picked: once it is closed, the system may
    // hand its port out again, which it does on Linux in about one of 1,200 sets of four.
    private static int[] freePorts(int count) {
        final ObjList<java.net.ServerSocket> probes = new ObjList<>();
        try {
            final int[] ports = new int[count];
            for (int i = 0; i < count; i++) {
                final var probe = new java.net.ServerSocket(0, 0, java.net.InetAddress.getLoopbackAddress());
                probes.add(probe);
                ports[i] = probe.getLocalPort();
            }
            return ports;
        } catch (java.io.IOException e) {
            throw new AssertionError("could not obtain free ports", e);
        } finally {
            Misc.freeObjListIfCloseable(probes);
        }
    }

    /**
     * Writes a self-signed certificate for the given common name. The arguments say which key it is for: a new
     * one, written to a file, or an existing one.
     */
    private static boolean generateCertificate(String commonName, String certPath, String... keyArgs) {
        final var command = new ArrayList<>(List.of("openssl", "req", "-x509"));
        command.addAll(List.of(keyArgs));
        command.addAll(List.of("-out", certPath, "-days", "1", "-nodes", "-subj", "/CN=" + commonName));
        try {
            return new ProcessBuilder(command).redirectErrorStream(true).start().waitFor() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    private static String httpsGet(String pathAndQuery) throws Exception {
        final var connection = (HttpsURLConnection) URI.create("https://127.0.0.1:" + httpPort + pathAndQuery).toURL().openConnection();
        try {
            connection.setSSLSocketFactory(trustAllContext().getSocketFactory());
            connection.setHostnameVerifier((hostname, session) -> true);
            connection.setConnectTimeout(10_000);
            connection.setReadTimeout(10_000);
            try (InputStream in = connection.getInputStream()) {
                return new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
        } finally {
            connection.disconnect();
        }
    }

    /**
     * Sends one GET with the given Host header over TLS and returns the response, headers included.
     */
    private static String httpsGetWithHost(String host, String pathAndQuery) throws Exception {
        try (var socket = (javax.net.ssl.SSLSocket) trustAllContext().getSocketFactory().createSocket("127.0.0.1", httpPort)) {
            socket.setSoTimeout(10_000);
            final var request = "GET " + pathAndQuery + " HTTP/1.1\r\n"
                    + "Host: " + host + "\r\n"
                    + "Connection: close\r\n"
                    + "\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            final var response = new java.io.ByteArrayOutputStream();
            final InputStream in = socket.getInputStream();
            final var buf = new byte[4096];
            try {
                for (int n = in.read(buf); n >= 0; n = in.read(buf)) {
                    response.write(buf, 0, n);
                    // the last chunk ends the response of a server that keeps the connection open
                    if (response.toString(StandardCharsets.UTF_8).endsWith("\r\n0\r\n\r\n")) {
                        break;
                    }
                }
            } catch (javax.net.ssl.SSLException | java.net.SocketException e) {
                // the server closed the connection without a TLS close_notify: the response is complete
            }
            return response.toString(StandardCharsets.UTF_8);
        }
    }

    private static String qwpUpgradeStatusLine(String origin) throws Exception {
        try (var socket = (javax.net.ssl.SSLSocket) trustAllContext().getSocketFactory().createSocket("127.0.0.1", httpPort)) {
            socket.setSoTimeout(10_000);
            final var request = "GET /write/v4 HTTP/1.1\r\n"
                    + "Host: localhost:" + httpPort + "\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Sec-WebSocket-Version: 13\r\n"
                    + "Sec-WebSocket-Key: x3JJHMbDL1EzLkh9GBhXDw==\r\n"
                    + "Origin: " + origin + "\r\n"
                    + "\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            final var line = new StringBuilder();
            final InputStream in = socket.getInputStream();
            for (int b = in.read(); b >= 0 && b != '\n'; b = in.read()) {
                line.append((char) b);
            }
            return line.toString();
        }
    }

    private static X509Certificate readCertificate(String path) throws Exception {
        try (InputStream in = new FileInputStream(path)) {
            return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
        }
    }

    /**
     * Completes a TLS handshake on one of the server's ports and returns the certificate the server presents.
     */
    private static X509Certificate servedCertificate(int port) throws Exception {
        try (var plain = new java.net.Socket("127.0.0.1", port)) {
            plain.setSoTimeout(10_000);
            if (port == pgPort) {
                // PGWire starts in plaintext: the client asks for TLS and the server agrees with an 'S'
                plain.getOutputStream().write(new byte[]{0, 0, 0, 8, 0x04, (byte) 0xd2, 0x16, 0x2f});
                plain.getOutputStream().flush();
                Assert.assertEquals('S', plain.getInputStream().read());
            }
            try (var tls = (SSLSocket) trustAllContext().getSocketFactory().createSocket(plain, "127.0.0.1", port, true)) {
                tls.startHandshake();
                return (X509Certificate) tls.getSession().getPeerCertificates()[0];
            }
        }
    }

    private static TestServerMain startTlsServer() {
        final var serverMain = new TestServerMain(new Bootstrap(new TlsBootstrapConfiguration(), getServerMainArgs()));
        try {
            serverMain.start();
            return serverMain;
        } catch (Throwable th) {
            serverMain.close();
            throw th;
        }
    }

    private static Connection tlsPgConnection() throws SQLException {
        return DriverManager.getConnection(
                "jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb?sslmode=require&sslfactory=org.postgresql.ssl.NonValidatingFactory",
                "admin",
                "quest"
        );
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

    /**
     * Writes server.conf with this test's ports, every listener bound to the loopback address only.
     */
    private static void writeConfiguration(String... extra) {
        final var settings = new String[extra.length + 5];
        System.arraycopy(extra, 0, settings, 0, extra.length);
        settings[extra.length] = PropertyKey.HTTP_BIND_TO.getPropertyPath() + "=127.0.0.1:" + httpPort;
        settings[extra.length + 1] = PropertyKey.HTTP_MIN_NET_BIND_TO.getPropertyPath() + "=127.0.0.1:" + httpMinPort;
        settings[extra.length + 2] = PropertyKey.PG_NET_BIND_TO.getPropertyPath() + "=127.0.0.1:" + pgPort;
        settings[extra.length + 3] = PropertyKey.LINE_TCP_NET_BIND_TO.getPropertyPath() + "=127.0.0.1:" + ilpPort;
        settings[extra.length + 4] = PropertyKey.LINE_UDP_BIND_TO.getPropertyPath() + "=127.0.0.1:" + ilpPort;
        TestUtils.unchecked(() -> createDummyConfiguration(httpPort, httpMinPort, pgPort, ilpPort, root, settings));
    }

    private static void writeRows(Sender sender, String table) {
        for (var i = 0; i < 10; i++) {
            sender.table(table)
                    .symbol("sym", "s" + (i % 3))
                    .longColumn("id", i)
                    .doubleColumn("value", i * 1.5)
                    .at(1_000_000_000_000L + i * 1000L, ChronoUnit.MICROS);
        }
        sender.flush();
    }
}
