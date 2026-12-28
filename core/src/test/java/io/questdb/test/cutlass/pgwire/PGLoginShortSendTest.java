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

package io.questdb.test.cutlass.pgwire;

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.cairo.security.SecurityContextFactory;
import io.questdb.cutlass.pgwire.PGConfiguration;
import io.questdb.cutlass.pgwire.PGServer;
import io.questdb.cutlass.pgwire.ReadOnlyUsersAwareSecurityContextFactory;
import io.questdb.metrics.LongGauge;
import io.questdb.metrics.LongGaugeImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.jdbc.PgConnection;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Properties;

/**
 * After a successful login the server writes AuthenticationOk, the ParameterStatus messages,
 * BackendKeyData and ReadyForQuery with one send. These tests make the network accept only part of
 * that send, at different offsets, and check that the client gets the login response exactly once.
 */
public class PGLoginShortSendTest extends BasePGTest {
    // AuthenticationOk: 'R', int32 length 8, int32 code 0
    private static final int AUTH_OK_LEN = 9;
    // a send of the login response stops short at every offset
    private static final int EVERY_BYTE = Integer.MIN_VALUE;
    // ReadyForQuery: 'Z', int32 length 5, transaction status
    private static final int READY_FOR_QUERY_LEN = 6;
    // One row per login: the offsets in the login response at which a send stops short, in
    // ascending order. A negative offset counts from the end of the response.
    private static final int[][] SHORT_SENDS = {
            // the first send writes nothing
            {0},
            // inside AuthenticationOk
            {1},
            // after AuthenticationOk
            {AUTH_OK_LEN},
            // inside the first ParameterStatus
            {AUTH_OK_LEN + 1},
            // before ReadyForQuery
            {-READY_FOR_QUERY_LEN},
            // inside ReadyForQuery
            {-1},
            // several short sends in a row
            {0, 1, AUTH_OK_LEN, AUTH_OK_LEN + 1, -READY_FOR_QUERY_LEN, -1},
            // one byte per send
            {EVERY_BYTE}
    };

    @Test
    public void testLoginResponseSentOnceAfterShortSend() throws Exception {
        assertLoginResponseSentOnce(false, "disable");
    }

    @Test
    public void testLoginResponseSentOnceAfterShortSendToReadOnlyUser() throws Exception {
        assertLoginResponseSentOnce(true, "disable");
    }

    @Test
    public void testLoginResponseSentOnceAfterShortSendWithSslRequest() throws Exception {
        // the client asks for TLS first, the server declines, and the login goes on in plain text
        assertLoginResponseSentOnce(false, "prefer");
    }

    private static void assertCurrentUser(Connection connection, String expectedUser) throws SQLException {
        try (
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT current_user()")
        ) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(expectedUser, rs.getString(1));
            Assert.assertFalse(rs.next());
        }
    }

    private static Connection connect(int port, String user, String sslMode) throws SQLException {
        final Properties properties = new Properties();
        properties.setProperty("user", user);
        properties.setProperty("password", "quest");
        properties.setProperty("sslmode", sslMode);
        // a login response that never arrives fails the test instead of hanging it
        properties.setProperty("loginTimeout", "60");
        return DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + port + "/qdb", properties);
    }

    // Logs in once per row of SHORT_SENDS. All logins run one after another on the same pooled
    // connection context, so each login after the first also checks that the context starts it
    // with a fresh login response state.
    private void assertLoginResponseSentOnce(boolean isReadOnlyUser, String sslMode) throws Exception {
        final String user = isReadOnlyUser ? "user" : "admin";
        final ShortLoginResponseSendFacade nf = new ShortLoginResponseSendFacade();
        final LongGauge connectionCount = new LongGaugeImpl("pg_wire_connections");
        final SecurityContextFactory securityContextFactory = new ReadOnlyUsersAwareSecurityContextFactory(
                false,
                isReadOnlyUser ? user : null,
                false
        );
        final FactoryProvider factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull SecurityContextFactory getSecurityContextFactory() {
                return securityContextFactory;
            }
        };
        final PGConfiguration configuration = new Port0PGConfiguration() {
            @Override
            public LongGauge getConnectionCountGauge() {
                return connectionCount;
            }

            @Override
            public FactoryProvider getFactoryProvider() {
                return factoryProvider;
            }

            @Override
            public NetworkFacade getNetworkFacade() {
                return nf;
            }

            @Override
            public int getWorkerCount() {
                // the dispatcher runs on this worker and keeps the pooled contexts in its thread-local pool
                return 1;
            }

            @Override
            public boolean isReadOnlyUserEnabled() {
                return isReadOnlyUser;
            }
        };

        assertMemoryLeak(() -> {
            try (
                    final PGServer server = createPGServer(configuration);
                    final WorkerPool workerPool = server.getWorkerPool()
            ) {
                workerPool.start(LOG);
                int firstBackendPid = 0;
                for (int i = 0; i < SHORT_SENDS.length; i++) {
                    final String shortSends = Arrays.toString(SHORT_SENDS[i]);
                    nf.expectLogin(SHORT_SENDS[i]);
                    try (Connection connection = connect(server.getPort(), user, sslMode)) {
                        // BackendKeyData carries the id of the connection context
                        final int backendPid = connection.unwrap(PgConnection.class).getQueryExecutor().getBackendPID();
                        if (i == 0) {
                            firstBackendPid = backendPid;
                        } else {
                            Assert.assertEquals("connection context not reused, short sends " + shortSends, firstBackendPid, backendPid);
                        }
                        assertCurrentUser(connection, user);
                    }
                    Assert.assertTrue("short sends not done: " + shortSends, nf.isEveryShortSendDone());
                    Assert.assertEquals("AuthenticationOk count, short sends " + shortSends, 1, nf.getAuthOkCount());
                    // the dispatcher puts the context back into its pool before it counts the connection out
                    while (connectionCount.getValue() > 0) {
                        Os.pause();
                    }
                }
            }
        });
    }

    // Makes the sends of a login response stop short at the offsets the test expects for the
    // current login, and counts the login responses the server starts to send.
    private static class ShortLoginResponseSendFacade extends NetworkFacadeImpl {
        private final IntList stops = new IntList();
        private int authOkCount;
        private int responseLen;
        private int sent;
        private int[] shortSends;
        private int stopIndex;

        @Override
        public synchronized int sendRaw(long fd, long buffer, int bufferLen) {
            if (responseLen == -1 || sent == responseLen) {
                if (!isAuthenticationOk(buffer, bufferLen)) {
                    return super.sendRaw(fd, buffer, bufferLen);
                }
                authOkCount++;
                if (responseLen != -1) {
                    // a second login response goes out unchanged
                    return super.sendRaw(fd, buffer, bufferLen);
                }
                // the first send of the login response holds the whole response
                responseLen = bufferLen;
                if (shortSends[0] == EVERY_BYTE) {
                    for (int offset = 1; offset < responseLen; offset++) {
                        stops.add(offset);
                    }
                } else {
                    for (int offset : shortSends) {
                        stops.add(offset < 0 ? responseLen + offset : offset);
                    }
                }
            }
            int len = bufferLen;
            if (stopIndex < stops.size()) {
                len = Math.min(len, stops.getQuick(stopIndex++) - sent);
            }
            final int n = len > 0 ? super.sendRaw(fd, buffer, len) : 0;
            if (n > 0) {
                sent += n;
            }
            return n;
        }

        private static boolean isAuthenticationOk(long buffer, int bufferLen) {
            return bufferLen >= AUTH_OK_LEN
                    && Unsafe.getByte(buffer) == 'R'
                    && Numbers.bswap(Unsafe.getInt(buffer + 1)) == 8
                    && Unsafe.getInt(buffer + 5) == 0;
        }

        synchronized void expectLogin(int[] shortSends) {
            this.shortSends = shortSends;
            stops.clear();
            authOkCount = 0;
            responseLen = -1;
            sent = 0;
            stopIndex = 0;
        }

        synchronized int getAuthOkCount() {
            return authOkCount;
        }

        synchronized boolean isEveryShortSendDone() {
            return responseLen != -1 && stopIndex == stops.size();
        }
    }
}
