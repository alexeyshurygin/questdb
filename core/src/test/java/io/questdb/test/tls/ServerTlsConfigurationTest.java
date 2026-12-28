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

import io.questdb.BuildInformationHolder;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.test.tools.TestUtils;
import io.questdb.tls.ServerTlsConfiguration;
import io.questdb.tls.TlsBootstrapConfiguration;
import io.questdb.tls.TlsFactoryProviderFactory;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

import static org.junit.Assert.*;

/**
 * The server reads its TLS settings twice at startup: TlsBootstrapConfiguration to build the socket factories, and
 * PropServerConfiguration to report and guard them. Every case here goes through both, with the reader each of them
 * uses, and both must accept or refuse it alike.
 */
public class ServerTlsConfigurationTest {

    @ClassRule
    public static final TemporaryFolder temp = new TemporaryFolder();

    private static final String CERT = "tls.cert.path";
    private static final String KEY = "tls.private.key.path";
    private static final String[] LISTENERS = {"http", "http.min", "line.tcp", "pg"};
    private static final Log LOG = LogFactory.getLog(ServerTlsConfigurationTest.class);
    private static final Map<String, String> NO_ENV = Map.of();
    private static final String[] PATH_KEYS = {CERT, KEY};
    private static final TlsFactoryProviderFactory TLS_FACTORY_PROVIDER_FACTORY = new TlsFactoryProviderFactory(
            ServerTlsConfiguration.DISABLED,
            ServerTlsConfiguration.DISABLED,
            ServerTlsConfiguration.DISABLED,
            ServerTlsConfiguration.DISABLED
    );

    private static String certPath;
    private static String keyPath;
    private static String root;

    @BeforeClass
    public static void setUp() throws Exception {
        final var rootDir = temp.newFolder("root");
        root = rootDir.getAbsolutePath();
        TestUtils.copyMimeTypes(root);
        // the global files, and a pair for each listener
        certPath = createFile("server.crt");
        keyPath = createFile("server.key");
        for (String listener : LISTENERS) {
            createFile(listener + ".crt");
            createFile(listener + ".key");
        }
    }

    @Test
    public void testEachListenerHasItsOwnFiles() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // no global files: they are only defaults, and nothing inherits them
            final var configs = parse(NO_ENV, ownFiles());
            for (String listener : LISTENERS) {
                assertTls(configs.get(listener), pathInRoot(listener + ".crt"), pathInRoot(listener + ".key"));
            }
            // neither does a listener need them when it turns TLS on by itself
            for (String listener : LISTENERS) {
                final var props = new Properties();
                props.setProperty(listener + ".tls.enabled", "true");
                props.setProperty(listener + '.' + CERT, certPath);
                props.setProperty(listener + '.' + KEY, keyPath);
                for (var entry : parse(NO_ENV, props).entrySet()) {
                    if (entry.getKey().equals(listener)) {
                        assertTls(entry.getValue(), certPath, keyPath);
                    } else {
                        assertFalse(listener + " must not turn on TLS for " + entry.getKey(), entry.getValue().isEnabled());
                    }
                }
            }
        });
    }

    @Test
    public void testEmptyPathDoesNotInherit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (String listener : LISTENERS) {
                for (String pathKey : PATH_KEYS) {
                    final var property = listener + '.' + pathKey;
                    final var message = "TLS is enabled but " + describe(pathKey) + " path is not set: " + property
                            + " is empty, set it, or remove it to inherit " + pathKey;
                    for (String value : new String[]{"", "  "}) {
                        final var props = globalFiles();
                        props.setProperty(property, value);
                        assertRejected(message, NO_ENV, props);
                    }
                    // an empty environment variable overrides a path in server.conf
                    final var props = globalFiles();
                    props.setProperty(property, certPath);
                    assertRejected(message, Map.of(toEnvName(property), ""), props);
                }
            }
        });
    }

    @Test
    public void testEnvironmentOverridesProperties() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // both for a listener's own path and for the one it inherits
            final var props = globalFiles();
            props.setProperty(CERT, "/nonexistent/global.crt");
            props.setProperty("pg." + KEY, "/nonexistent/pg.key");
            final var configs = parse(Map.of("QDB_TLS_CERT_PATH", certPath, "QDB_PG_TLS_PRIVATE_KEY_PATH", pathInRoot("pg.key")), props);
            assertTls(configs.get("http"), certPath, keyPath);
            assertTls(configs.get("pg"), certPath, pathInRoot("pg.key"));
        });
    }

    @Test
    public void testGlobalTlsEnabledPropagates() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (var config : parse(NO_ENV, globalFiles()).values()) {
                assertTls(config, certPath, keyPath);
            }
        });
    }

    @Test
    public void testInheritedPathIsListedForListener() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // SHOW PARAMETERS prints these values
            final var props = globalFiles();
            props.setProperty("pg." + CERT, pathInRoot("pg.crt"));
            final var pairs = newServerConfiguration(root, NO_ENV, props).getCairoConfiguration().getAllPairs();
            assertEquals(certPath, pairs.get(PropertyKey.HTTP_TLS_CERT_PATH).getValue());
            assertEquals(keyPath, pairs.get(PropertyKey.HTTP_TLS_PRIVATE_KEY_PATH).getValue());
            assertEquals(pathInRoot("pg.crt"), pairs.get(PropertyKey.PG_TLS_CERT_PATH).getValue());
            assertEquals(keyPath, pairs.get(PropertyKey.PG_TLS_PRIVATE_KEY_PATH).getValue());
        });
    }

    @Test
    public void testListenerCanOverrideHalfOfThePair() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (String listener : LISTENERS) {
                // the configuration takes each path on its own; whether the two files match shows in the handshake
                var props = globalFiles();
                props.setProperty(listener + '.' + CERT, pathInRoot(listener + ".crt"));
                assertTls(parse(NO_ENV, props).get(listener), pathInRoot(listener + ".crt"), keyPath);

                props = globalFiles();
                props.setProperty(listener + '.' + KEY, pathInRoot(listener + ".key"));
                assertTls(parse(NO_ENV, props).get(listener), certPath, pathInRoot(listener + ".key"));

                // the global paths are defaults also when the global switch is off
                props = globalFiles();
                props.setProperty("tls.enabled", "false");
                props.setProperty(listener + ".tls.enabled", "true");
                props.setProperty(listener + '.' + CERT, pathInRoot(listener + ".crt"));
                assertTls(parse(NO_ENV, props).get(listener), pathInRoot(listener + ".crt"), keyPath);
            }
        });
    }

    @Test
    public void testListenerThatIsOffNeedsNoFiles() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (String listener : LISTENERS) {
                final var enabledProperty = listener + ".enabled";
                final var message = notSetMessage(listener, CERT);

                final var props = ownFiles();
                props.remove(listener + '.' + CERT);
                props.remove(listener + '.' + KEY);
                assertRejected(message, NO_ENV, props);
                assertRejected(message, Map.of(toEnvName(enabledProperty), "true"), props);
                // the values that turn a listener off: everything but "true"
                for (String value : new String[]{"false", "FALSE", " false ", ""}) {
                    props.setProperty(enabledProperty, value);
                    final var configs = parse(NO_ENV, props);
                    // the listener keeps its TLS setting, which the startup guard refuses under ServerMain
                    assertTrue(configs.get(listener).isEnabled());
                    for (String other : LISTENERS) {
                        if (!other.equals(listener)) {
                            assertTls(configs.get(other), pathInRoot(other + ".crt"), pathInRoot(other + ".key"));
                        }
                    }
                }
                // the environment wins over server.conf, here as elsewhere
                assertRejected(message, Map.of(toEnvName(enabledProperty), "true"), props);
                props.setProperty(enabledProperty, "true");
                parse(Map.of(toEnvName(enabledProperty), "false"), props);

                // nor does the server look at a path that such a listener has
                props.setProperty(enabledProperty, "false");
                props.setProperty(listener + '.' + CERT, "/nonexistent/" + listener + ".crt");
                props.setProperty(listener + '.' + KEY, "");
                parse(NO_ENV, props);
            }
        });
    }

    @Test
    public void testMissingFileNamesThePropertyThatSetIt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (String pathKey : PATH_KEYS) {
                final var missing = "/nonexistent/" + pathKey;
                for (String listener : LISTENERS) {
                    final var property = listener + '.' + pathKey;
                    var props = globalFiles();
                    props.setProperty(property, missing);
                    assertRejected("TLS file does not exist [key=" + property + ", path=" + missing + ']', NO_ENV, props);

                    // the listener inherits the path, whether or not the global switch is on
                    props = ownFiles();
                    props.remove(property);
                    props.setProperty(pathKey, missing);
                    final var message = "TLS file does not exist [key=" + pathKey + ", path=" + missing + ']';
                    assertRejected(message, NO_ENV, props);
                    props = new Properties();
                    props.setProperty(listener + ".tls.enabled", "true");
                    props.setProperty(CERT, certPath);
                    props.setProperty(KEY, keyPath);
                    props.setProperty(pathKey, missing);
                    assertRejected(message, NO_ENV, props);
                }
            }
        });
    }

    @Test
    public void testPathsAreTrimmed() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final var props = new Properties();
            props.setProperty("tls.enabled", " true ");
            props.setProperty(CERT, ' ' + certPath + ' ');
            props.setProperty("pg." + CERT, ' ' + pathInRoot("pg.crt") + ' ');
            final var configs = parse(Map.of("QDB_TLS_PRIVATE_KEY_PATH", ' ' + keyPath + ' '), props);
            assertTls(configs.get("http"), certPath, keyPath);
            assertTls(configs.get("pg"), pathInRoot("pg.crt"), keyPath);
        });
    }

    @Test
    public void testPerProtocolDisableOverridesGlobal() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (String listener : LISTENERS) {
                var props = globalFiles();
                props.setProperty(listener + ".tls.enabled", "false");
                for (var entry : parse(NO_ENV, props).entrySet()) {
                    assertEquals(!entry.getKey().equals(listener), entry.getValue().isEnabled());
                }

                // a listener without TLS needs no files
                props = ownFiles();
                props.setProperty(listener + ".tls.enabled", "false");
                props.remove(listener + '.' + CERT);
                props.remove(listener + '.' + KEY);
                assertFalse(parse(NO_ENV, props).get(listener).isEnabled());
            }
        });
    }

    @Test
    public void testReadOnlyInstanceNeedsNoFilesForLineTcp() throws Exception {
        // a read-only instance opens no ILP/TCP listener, whatever line.tcp.enabled says; it opens the others
        TestUtils.assertMemoryLeak(() -> {
            for (String listener : LISTENERS) {
                final var props = ownFiles();
                props.remove(listener + '.' + CERT);
                props.remove(listener + '.' + KEY);
                final var message = notSetMessage(listener, CERT);
                for (String value : new String[]{"false", "", "yes"}) {
                    props.setProperty("readonly", value);
                    assertRejected(message, NO_ENV, props);
                }
                for (String value : new String[]{"true", " TRUE "}) {
                    props.setProperty("readonly", value);
                    if (listener.equals("line.tcp")) {
                        assertTrue(parse(NO_ENV, props).get(listener).isEnabled());
                        props.setProperty("line.tcp.enabled", "true");
                        parse(NO_ENV, props);
                    } else {
                        assertRejected(message, NO_ENV, props);
                    }
                }
                // the environment wins over server.conf
                assertRejected(message, Map.of("QDB_READONLY", "false"), props);
            }
        });
    }

    @Test
    public void testRelativePathsResolveAgainstRootDirOnce() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final var workDir = Path.of("").toAbsolutePath();
            Assume.assumeTrue("no relative path to the root directory", workDir.getRoot().equals(Path.of(root).getRoot()));
            // the server takes its root directory as the user gave it, so that can be relative too
            for (String rootDir : new String[]{root, workDir.relativize(Path.of(root)).toString()}) {
                final var props = new Properties();
                props.setProperty("tls.enabled", "true");
                props.setProperty(CERT, "server.crt");
                props.setProperty(KEY, "server.key");
                props.setProperty("pg." + CERT, "pg.crt");
                props.setProperty("pg." + KEY, pathInRoot("pg.key"));
                final var configs = parse(rootDir, NO_ENV, props);
                for (String listener : new String[]{"http", "http.min", "line.tcp"}) {
                    assertTls(configs.get(listener), new File(rootDir, "server.crt").getPath(), new File(rootDir, "server.key").getPath());
                }
                assertTls(configs.get("pg"), new File(rootDir, "pg.crt").getPath(), pathInRoot("pg.key"));

                // the message shows the path that the server looked at
                props.setProperty(KEY, "missing.key");
                assertRejected(
                        "TLS file does not exist [key=tls.private.key.path, path=" + new File(rootDir, "missing.key").getPath() + ']',
                        rootDir, NO_ENV, props
                );
            }
        });
    }

    @Test
    public void testTlsDisabledByDefault() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (var config : parse(NO_ENV, new Properties()).values()) {
                assertFalse(config.isEnabled());
            }
        });
    }

    @Test
    public void testUnreadableFileNamesThePropertyThatSetIt() throws Exception {
        final var unreadable = temp.newFile("unreadable.pem");
        Assume.assumeTrue("cannot drop read permission (running as root?)", unreadable.setReadable(false, false) && !unreadable.canRead());
        try {
            TestUtils.assertMemoryLeak(() -> {
                for (String pathKey : PATH_KEYS) {
                    var props = globalFiles();
                    props.setProperty(pathKey, unreadable.getAbsolutePath());
                    assertRejected("TLS file is not readable [key=" + pathKey + ", path=" + unreadable.getAbsolutePath() + ']', NO_ENV, props);
                    for (String listener : LISTENERS) {
                        props = globalFiles();
                        props.setProperty(listener + '.' + pathKey, unreadable.getAbsolutePath());
                        assertRejected(
                                "TLS file is not readable [key=" + listener + '.' + pathKey + ", path=" + unreadable.getAbsolutePath() + ']',
                                NO_ENV, props
                        );
                    }
                }
            });
        } finally {
            assertTrue(unreadable.setReadable(true, false));
        }
    }

    @Test
    public void testUnsetPathNamesListenerAndGlobalProperty() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (String listener : LISTENERS) {
                for (String pathKey : PATH_KEYS) {
                    final var message = notSetMessage(listener, pathKey);
                    // the other listeners have files of their own
                    var props = ownFiles();
                    props.remove(listener + '.' + pathKey);
                    assertRejected(message, NO_ENV, props);
                    // an empty global path is no default
                    props.setProperty(pathKey, "");
                    assertRejected(message, NO_ENV, props);
                    // a listener that turns TLS on by itself
                    props = globalFiles();
                    props.setProperty("tls.enabled", "false");
                    props.setProperty(listener + ".tls.enabled", "true");
                    props.remove(pathKey);
                    assertRejected(message, NO_ENV, props);
                }
            }
        });
    }

    @Test
    public void testUnusedGlobalPathIsNotChecked() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (String value : new String[]{"/nonexistent/server.pem", ""}) {
                final var props = ownFiles();
                props.setProperty(CERT, value);
                props.setProperty(KEY, value);
                final var configs = parse(NO_ENV, props);
                for (String listener : LISTENERS) {
                    assertTls(configs.get(listener), pathInRoot(listener + ".crt"), pathInRoot(listener + ".key"));
                }
            }
        });
    }

    private static void assertRejected(String message, Map<String, String> env, Properties props) {
        assertRejected(message, root, env, props);
    }

    private static void assertRejected(String message, String rootDir, Map<String, String> env, Properties props) {
        assertEquals(message, assertThrows(ServerConfigurationException.class, () -> parseListeners(rootDir, env, props)).getMessage());
        assertEquals(message, assertThrows(ServerConfigurationException.class, () -> newServerConfiguration(rootDir, env, props)).getMessage());
    }

    private static void assertTls(ServerTlsConfiguration config, String certPath, String keyPath) {
        assertTrue(config.isEnabled());
        assertEquals(certPath, config.getCertPath());
        assertEquals(keyPath, config.getPrivateKeyPath());
    }

    private static String createFile(String name) throws Exception {
        final var file = new File(root, name);
        assertTrue(file.createNewFile());
        return file.getAbsolutePath();
    }

    private static String describe(String pathKey) {
        return pathKey.equals(CERT) ? "certificate" : "private key";
    }

    /**
     * TLS for every listener, all with the global files.
     */
    private static Properties globalFiles() {
        final var props = new Properties();
        props.setProperty("tls.enabled", "true");
        props.setProperty(CERT, certPath);
        props.setProperty(KEY, keyPath);
        return props;
    }

    private static PropServerConfiguration newServerConfiguration(String rootDir, Map<String, String> env, Properties props) throws Exception {
        return new PropServerConfiguration(
                rootDir, props, env, LOG, new BuildInformationHolder(),
                FilesFacadeImpl.INSTANCE, MicrosecondClockImpl.INSTANCE, TLS_FACTORY_PROVIDER_FACTORY
        );
    }

    private static String notSetMessage(String listener, String pathKey) {
        return "TLS is enabled but " + describe(pathKey) + " path is not set: set " + listener + '.' + pathKey
                + ", or " + pathKey + " for all listeners";
    }

    /**
     * TLS for every listener, each with files of its own, and no global files.
     */
    private static Properties ownFiles() {
        final var props = new Properties();
        props.setProperty("tls.enabled", "true");
        for (String listener : LISTENERS) {
            props.setProperty(listener + '.' + CERT, pathInRoot(listener + ".crt"));
            props.setProperty(listener + '.' + KEY, pathInRoot(listener + ".key"));
        }
        return props;
    }

    private static Map<String, ServerTlsConfiguration> parse(Map<String, String> env, Properties props) throws Exception {
        return parse(root, env, props);
    }

    private static Map<String, ServerTlsConfiguration> parse(String rootDir, Map<String, String> env, Properties props) throws Exception {
        newServerConfiguration(rootDir, env, props);
        return parseListeners(rootDir, env, props);
    }

    private static Map<String, ServerTlsConfiguration> parseListeners(String rootDir, Map<String, String> env, Properties props) throws ServerConfigurationException {
        final ServerTlsConfiguration.GetStringFn getString = TlsBootstrapConfiguration::readSetting;
        final var global = ServerTlsConfiguration.parseGlobal(props, env, getString);
        final var configs = new LinkedHashMap<String, ServerTlsConfiguration>();
        configs.put("http", ServerTlsConfiguration.parse(
                props, env, rootDir,
                PropertyKey.HTTP_ENABLED, PropertyKey.HTTP_TLS_ENABLED, PropertyKey.HTTP_TLS_CERT_PATH, PropertyKey.HTTP_TLS_PRIVATE_KEY_PATH,
                global, getString
        ));
        configs.put("http.min", ServerTlsConfiguration.parse(
                props, env, rootDir,
                PropertyKey.HTTP_MIN_ENABLED, PropertyKey.HTTP_MIN_TLS_ENABLED, PropertyKey.HTTP_MIN_TLS_CERT_PATH, PropertyKey.HTTP_MIN_TLS_PRIVATE_KEY_PATH,
                global, getString
        ));
        configs.put("line.tcp", ServerTlsConfiguration.parse(
                props, env, rootDir,
                PropertyKey.LINE_TCP_ENABLED, PropertyKey.LINE_TCP_TLS_ENABLED, PropertyKey.LINE_TCP_TLS_CERT_PATH, PropertyKey.LINE_TCP_TLS_PRIVATE_KEY_PATH,
                global, getString
        ));
        configs.put("pg", ServerTlsConfiguration.parse(
                props, env, rootDir,
                PropertyKey.PG_ENABLED, PropertyKey.PG_TLS_ENABLED, PropertyKey.PG_TLS_CERT_PATH, PropertyKey.PG_TLS_PRIVATE_KEY_PATH,
                global, getString
        ));
        return configs;
    }

    private static String pathInRoot(String name) {
        return new File(root, name).getAbsolutePath();
    }

    private static String toEnvName(String property) {
        return "QDB_" + property.replace('.', '_').toUpperCase();
    }
}
