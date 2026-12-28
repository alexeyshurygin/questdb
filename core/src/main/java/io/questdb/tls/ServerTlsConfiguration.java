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

package io.questdb.tls;

import io.questdb.ConfigPropertyKey;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import org.jetbrains.annotations.Nullable;

import java.io.File;
import java.util.Map;
import java.util.Properties;

public class ServerTlsConfiguration {
    public static final ServerTlsConfiguration DISABLED = new ServerTlsConfiguration(false, null, null);

    private final String certPath;
    private final boolean enabled;
    private final String privateKeyPath;

    public ServerTlsConfiguration(boolean enabled, String certPath, String privateKeyPath) {
        this.enabled = enabled;
        this.certPath = certPath;
        this.privateKeyPath = privateKeyPath;
    }

    /**
     * Reads the TLS settings of one listener on top of the global ones and checks that the certificate and the
     * key it ends up with, its own or inherited, are usable. A listener that is off opens no port, so it needs
     * neither: its configuration keeps the TLS switch, with paths nobody checked. A read-only instance opens no
     * ILP/TCP listener, whatever that listener's own switch says.
     */
    public static ServerTlsConfiguration parse(
            Properties properties,
            @Nullable Map<String, String> env,
            String rootDir,
            ConfigPropertyKey listenerKey,
            ConfigPropertyKey enabledKey,
            ConfigPropertyKey certKey,
            ConfigPropertyKey keyKey,
            ServerTlsConfiguration global,
            GetStringFn getString
    ) throws ServerConfigurationException {
        final var enabledStr = getString.get(properties, env, enabledKey, null);
        final var enabled = enabledStr != null ? Boolean.parseBoolean(enabledStr) : global.isEnabled();
        final var ownCertPath = getString.get(properties, env, certKey, null);
        final var ownKeyPath = getString.get(properties, env, keyKey, null);
        // passing the inherited path as the default makes SHOW PARAMETERS list it under the listener's property
        final var certPath = ownCertPath != null ? ownCertPath : getString.get(properties, env, certKey, global.getCertPath());
        final var keyPath = ownKeyPath != null ? ownKeyPath : getString.get(properties, env, keyKey, global.getPrivateKeyPath());
        final var isListenerOn = Boolean.parseBoolean(getString.get(properties, env, listenerKey, "true"))
                && !(listenerKey == PropertyKey.LINE_TCP_ENABLED
                && Boolean.parseBoolean(getString.get(properties, env, PropertyKey.READ_ONLY_INSTANCE, "false")));
        if (!enabled || !isListenerOn) {
            return new ServerTlsConfiguration(enabled, certPath, keyPath);
        }
        validatePathSet("certificate", certPath, ownCertPath != null, certKey, PropertyKey.TLS_CERT_PATH);
        validatePathSet("private key", keyPath, ownKeyPath != null, keyKey, PropertyKey.TLS_PRIVATE_KEY_PATH);
        final var resolvedCertPath = resolvePath(rootDir, certPath);
        final var resolvedKeyPath = resolvePath(rootDir, keyPath);
        validateFileReadable(resolvedCertPath, ownCertPath != null ? certKey : PropertyKey.TLS_CERT_PATH);
        validateFileReadable(resolvedKeyPath, ownKeyPath != null ? keyKey : PropertyKey.TLS_PRIVATE_KEY_PATH);
        return new ServerTlsConfiguration(true, resolvedCertPath, resolvedKeyPath);
    }

    /**
     * Reads the global TLS settings. They are only defaults for the listeners, so nothing is checked here, and
     * the paths stay as configured: {@link #parse} checks and resolves what each listener ends up with.
     */
    public static ServerTlsConfiguration parseGlobal(
            Properties properties,
            @Nullable Map<String, String> env,
            GetStringFn getString
    ) {
        return new ServerTlsConfiguration(
                Boolean.parseBoolean(getString.get(properties, env, PropertyKey.TLS_ENABLED, null)),
                getString.get(properties, env, PropertyKey.TLS_CERT_PATH, null),
                getString.get(properties, env, PropertyKey.TLS_PRIVATE_KEY_PATH, null)
        );
    }

    public String getCertPath() {
        return certPath;
    }

    public String getPrivateKeyPath() {
        return privateKeyPath;
    }

    public boolean isEnabled() {
        return enabled;
    }

    private static String resolvePath(String rootDir, String path) {
        final var file = new File(path);
        if (file.isAbsolute()) {
            return path;
        }
        return new File(rootDir, path).getPath();
    }

    private static void validateFileReadable(String path, ConfigPropertyKey key) throws ServerConfigurationException {
        final var file = new File(path);
        if (!file.exists()) {
            throw new ServerConfigurationException("TLS file does not exist [key=" + key.getPropertyPath() + ", path=" + path + ']');
        }
        if (!file.canRead()) {
            throw new ServerConfigurationException("TLS file is not readable [key=" + key.getPropertyPath() + ", path=" + path + ']');
        }
    }

    private static void validatePathSet(
            String description,
            @Nullable String path,
            boolean isOwn,
            ConfigPropertyKey key,
            ConfigPropertyKey globalKey
    ) throws ServerConfigurationException {
        if (path != null && !path.isEmpty()) {
            return;
        }
        throw new ServerConfigurationException("TLS is enabled but " + description + " path is not set: " + (isOwn
                ? key.getPropertyPath() + " is empty, set it, or remove it to inherit " + globalKey.getPropertyPath()
                : "set " + key.getPropertyPath() + ", or " + globalKey.getPropertyPath() + " for all listeners"));
    }

    @FunctionalInterface
    public interface GetStringFn {
        String get(Properties properties, @Nullable Map<String, String> env, ConfigPropertyKey key, String defaultValue);
    }
}
