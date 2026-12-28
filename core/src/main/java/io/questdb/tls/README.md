# Server-Side TLS Support

## Overview

QuestDB supports server-side TLS for all network protocols: HTTP (full and min),
PostgreSQL wire protocol, and ILP/TCP. TLS is implemented as an overlay module
that wraps plain sockets with Java's SSLEngine, requiring no changes to the
core protocol implementations.

## Architecture

TLS support follows the **overlay pattern**:

1. **`TlsServerMain`** -- the entry point for TLS-enabled QuestDB. It replaces
   the default `ServerMain` and injects a `TlsFactoryProviderFactory` into the
   configuration pipeline.

2. **`TlsFactoryProviderFactory`** -- implements `FactoryProviderFactory` and
   creates `TlsFactoryProvider` instances that return `JavaTlsServerSocketFactory`
   for TLS-enabled protocols and `PlainSocketFactory` for disabled ones.

3. **`TlsFactoryProvider`** -- delegates all non-socket factory methods to the
   default `FactoryProviderImpl` and overrides socket factories per protocol.

4. **`JavaTlsServerSocketFactory` / `JavaTlsServerSocket`** -- wrap plain
   sockets with `SSLEngine` for TLS handshake and encryption. The handshake is
   non-blocking: `startTlsSession()` starts it, and `recv()`/`send()` continue it
   whenever the IO dispatcher reports the socket ready, returning 0 until it
   completes. A client that stalls mid-handshake therefore waits in the
   dispatcher like any idle connection (and is closed by the usual idle
   timeouts) instead of holding a worker thread. Handshake bytes the socket
   cannot take at once are flushed through `wantsTlsWrite()`/`tlsIO()`.

   Buffers are native memory (`NATIVE_TLS_RSS`) and live for the length of a
   call. `recv()` reads up to 64 KiB of ciphertext at once, as much as the caller
   has room for in plaintext and one record in any case, and decrypts every whole
   record before it goes back to the socket. After a small read it asks for less
   next time, down to one record. When the caller's receive buffer is smaller than
   a record, the socket stages the decrypted record and hands it out over several
   `recv()` calls. Between calls a connection keeps only the bytes that are
   pending, and an idle one holds nothing. While a record is on its way, its buffer
   may take up to four times the bytes that have arrived, but never more than the
   longest record. A connection holds at most 53 KiB of native buffers: one record
   (16,709 bytes) of input, 20 KiB of unsent output and one record of plaintext that
   `send()` has encrypted and not reported yet. The socket closes a connection rather
   than queue more than that. The JDK's `SSLEngine` keeps its own state on the Java
   heap, which `NATIVE_TLS_RSS` does not count.

   Buffers count towards the server's memory limit (`ram.usage.limit.bytes`,
   `ram.usage.limit.percent`). When the limit is close, a call makes do with the
   least it can work with:

   - `recv()` reads the one record on its way and nothing behind it, and decrypts
     a record that the caller has no room for through a temporary buffer on the
     Java heap. The connection closes only when the limit has no room for the
     ciphertext of that record: 16,709 bytes at most.
   - `send()` takes the room for a record and for the copy of its plaintext before
     it encrypts the record: up to 33,093 bytes for a full record. Without them,
     it sends records of at most 2 KiB through a temporary buffer on the Java
     heap; such a record takes twice its plaintext and 325 bytes, 4,421 bytes at
     most. The connection closes only when the limit refuses those, and nothing
     has been encrypted then.
   - A handshake record, an answer to a key update and `close_notify` take 325
     bytes, or their own length when they are longer.

   What one call leaves pending takes room from the next: a record that waits for
   the socket counts for the `recv()` that follows, and plaintext that waits for
   the caller counts for the next `send()`. So a call takes more than its least
   only when the limit then still has 21,455 bytes left, which is the least that
   all calls of a connection take together: a record on its way in (16,709), an
   answer to a key update (325) and a short record on its way out with its copy
   (4,421). A full record therefore goes out when the limit has up to 54,548
   bytes of room, and `recv()` reads ahead when it has room for the read and
   21,455 bytes. With that, a connection that works with some room under the
   limit works with any more room than that. Answers to key updates that the peer
   does not read are the exception: up to 20 KiB of them wait for the socket, and
   the reserve has room for one.

   The limit counts the memory of the whole server, so the room it leaves to a
   connection is what the other threads leave.

5. **`PemReader`** -- loads PEM-encoded X.509 certificates and PKCS8 private
   keys to create an `SSLContext`.

The startup guard in `PropServerConfiguration` ensures that if any TLS property
is enabled, the server must have been started via `TlsServerMain`. Starting with
the default `ServerMain` while TLS is enabled produces an actionable error
message.

## Configuration

### Global properties (apply to all protocols unless overridden)

| Property                 | Description              | Default  |
|--------------------------|--------------------------|----------|
| `tls.enabled`            | Enable TLS globally      | `false`  |
| `tls.cert.path`          | Path to certificate PEM  | (none)   |
| `tls.private.key.path`   | Path to private key PEM  | (none)   |

### Per-protocol overrides

Each protocol can override the global settings:

- `http.tls.enabled`, `http.tls.cert.path`, `http.tls.private.key.path`
- `http.min.tls.enabled`, `http.min.tls.cert.path`, `http.min.tls.private.key.path`
- `line.tcp.tls.enabled`, `line.tcp.tls.cert.path`, `line.tcp.tls.private.key.path`
- `pg.tls.enabled`, `pg.tls.cert.path`, `pg.tls.private.key.path`

When a per-protocol property is not set, the global value is used as fallback.
Setting `pg.tls.enabled=false` while `tls.enabled=true` disables TLS for
PostgreSQL wire protocol only.

The global paths are only defaults: the server starts when each protocol with TLS
ends up with a certificate and a key, its own or the global ones. A server where
every protocol has its own needs no global paths:

```properties
tls.enabled=true
http.tls.cert.path=/path/to/http.crt
http.tls.private.key.path=/path/to/http.key
http.min.tls.cert.path=/path/to/http-min.crt
http.min.tls.private.key.path=/path/to/http-min.key
line.tcp.tls.cert.path=/path/to/ilp.crt
line.tcp.tls.private.key.path=/path/to/ilp.key
pg.tls.cert.path=/path/to/pg.crt
pg.tls.private.key.path=/path/to/pg.key
```

- When a protocol has no certificate or key, startup fails with a message that
  names its own property and the global one. A file that does not exist or cannot
  be read is reported under the property that set its path.
- A protocol that is off (`http.enabled=false`, `http.min.enabled=false`,
  `line.tcp.enabled=false` or `pg.enabled=false`) opens no port and needs neither.
  Nor does ILP/TCP on a read-only instance (`readonly=true`).
- The certificate and the key fall back separately. A protocol that sets only its
  certificate uses the global key, so the certificate must be issued for that key.
  The server does not compare the two at startup: when they do not match, TLS
  handshakes on that protocol fail.
- An empty value counts as set: `pg.tls.cert.path=` does not fall back to
  `tls.cert.path`.
- Relative paths start at the server's root directory (`-d`).

## Host names over HTTPS

Since QuestDB 10.4.0, an HTTP server without authentication answers only
requests whose `Host` header an attacker cannot point at it in public DNS: IP
addresses, single-label names (`localhost`, a Docker service name) and names
under `.localhost`, `.local`, `.internal`, `.home.arpa` and `.test`. TLS does
not exempt a connection from this check. A TLS server is usually reached by the
DNS name in its certificate, so without `http.user`/`http.password` every
request to `https://questdb.example.com:9000` (REST, ILP over HTTP, QWP, the
web console) gets:

```
HTTP/1.1 403 Forbidden
host name rejected: without authentication, the server serves only IP addresses, single-label names, special-use domains such as localhost, and the names listed in http.allowed.hosts
```

List the names clients use in `http.allowed.hosts` (environment:
`QDB_HTTP_ALLOWED_HOSTS`), without a port:

```ini
# one name, and a domain with all its subdomains
http.allowed.hosts=questdb.example.com,.corp.example.com
```

`*` allows any name and turns the check off. The setting applies to both the
HTTP and the HTTP-min server and reloads with `reload_config()`. PGWire and ILP
over TCP have no such check. See `http.allowed.hosts` in the stock
`server.conf` for reverse-proxy advice.

## PEM File Requirements

- **Certificate**: X.509 format, PEM-encoded. Certificate chains are supported
  (concatenate certificates in order: server cert first, then intermediates).
- **Private key**: Must be in **PKCS8** format (header: `-----BEGIN PRIVATE KEY-----`).
  Both RSA and EC keys are supported.

PKCS1 keys (`-----BEGIN RSA PRIVATE KEY-----`) are **not** supported. Convert
with:

```bash
openssl pkcs8 -topk8 -nocrypt -in key.pem -out key-pkcs8.pem
```

## Generating Test Certificates

```bash
# Generate a self-signed certificate and PKCS8 private key
openssl req -x509 -newkey rsa:2048 \
  -keyout server-raw.key -out server.crt \
  -days 365 -nodes -subj "/CN=localhost"

# Convert private key to PKCS8 format
openssl pkcs8 -topk8 -nocrypt -in server-raw.key -out server.key
```

## TLS is Restart-Required

TLS properties are **not** dynamic. Changing TLS configuration requires a full
server restart. The `DynamicPropServerConfiguration` does not include any TLS
`PropertyKey` entries in its dynamic properties set, and the `FactoryProvider`
(which holds the `SSLContext`) is reused across configuration reloads.

## Running

QuestDB 10.x requires JDK 25.

```bash
# Build QuestDB
mvn clean package -DskipTests -P build-web-console

# Create the data directory
mkdir /path/to/db

# Start with TLS support
java -ea -XX:+UseParallelGC \
  --sun-misc-unsafe-memory-access=allow \
  --enable-native-access=io.questdb \
  --add-opens=java.base/java.lang=io.questdb \
  --add-opens=java.base/java.lang.reflect=io.questdb \
  --add-opens=java.base/java.nio=io.questdb \
  --add-opens=java.base/java.time.zone=io.questdb \
  --add-exports=java.base/jdk.internal.vm=io.questdb \
  -p core/target/questdb-<version>.jar \
  -m io.questdb/io.questdb.tls.TlsServerMain \
  -d /path/to/db
```

Configure TLS in `conf/server.conf`:

```properties
tls.enabled=true
tls.cert.path=/path/to/server.crt
tls.private.key.path=/path/to/server.key
```

## Docker

### Generate certificate

```bash
cd core/docker-tls
openssl req -x509 -newkey rsa:2048 \
  -keyout server.key -out server.crt \
  -days 365 -nodes -subj "/CN=localhost"
```

The `-nodes` flag produces a PKCS8-format key directly — no conversion needed.

### Build the Docker image

The test image builds on the stock QuestDB image, so the jar and its native
libraries (including the Rust `libquestdbr`) are built for Linux inside Docker.
A jar built on macOS carries only the macOS native libraries and does not start
in a Linux container. Build from a full clone (not a git worktree: the build
runs `git` inside the container):

```bash
docker build -f core/Dockerfile --target questdb -t questdb-base:local .
docker build --build-arg BASE_IMAGE=questdb-base:local -t questdb-tls core/docker-tls
```

### Run the container

```bash
docker run -d --name questdb-tls \
  -p 9000:9000 \
  -p 8812:8812 \
  -p 9009:9009 \
  questdb-tls
```

### Verify TLS works

```bash
# HTTPS
curl -sk 'https://localhost:9000/exec?query=SELECT+1'

# PGWire with TLS
PGPASSWORD=quest psql "host=localhost port=8812 dbname=qdb user=admin sslmode=require" \
  -c "SELECT 1"

# Verify SSL connection
PGPASSWORD=quest psql "host=localhost port=8812 dbname=qdb user=admin sslmode=require" \
  -c "\conninfo"
```

### Run the test suite

```bash
cd core/docker-tls
bash test-tls.sh
```

### Use custom certificates

Mount your own certs at `/etc/questdb/tls/` (readable by uid 10001, which
QuestDB runs as):

```bash
docker run -d --name questdb-tls \
  -p 9000:9000 -p 8812:8812 -p 9009:9009 \
  -v /path/to/your/certs:/etc/questdb/tls:ro \
  questdb-tls
```

The volume must contain `server.crt` and `server.key`.

### JDBC connection string

```
jdbc:postgresql://localhost:8812/qdb?user=admin&password=quest&sslmode=require&ssl=true
```

Default credentials: user `admin`, password `quest`.
