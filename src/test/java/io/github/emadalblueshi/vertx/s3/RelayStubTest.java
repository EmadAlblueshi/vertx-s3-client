package io.github.emadalblueshi.vertx.s3;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import examples.Examples;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.http.PoolOptions;
import io.vertx.junit5.VertxExtension;

/**
 * The manual's examples that send an object stream as an HTTP response,
 * {@code Examples.getObjectStreamToHttpResponse} and {@code Examples.relayRange}, between a stub S3
 * server and an HTTP client on a plain socket, which sees exactly what they send: a range relayed
 * with its status, headers and body, the whole object for anything else, errors passed on, a range
 * answered {@code 416} with no request, a stream that fails mid-body, after which the HTTP
 * client's connection is closed, so the body never looks complete, and a disconnect that cancels
 * the S3 read.
 */
@ExtendWith(NettyLeakCheck.class)
@ExtendWith(VertxExtension.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RelayStubTest {

  private static final String WHOLE_OBJECT = "getObjectStreamToHttpResponse";
  private static final String RANGE = "relayRange";
  private static final String OBJECT = "0123456789";

  private Vertx vertx;
  private HttpServer s3;
  private HttpServer wholeObjectRelay;
  private HttpServer rangeRelay;
  /** The client the examples use; one per test. */
  private volatile S3Client client;
  /** How the stub answers; set by each test. */
  private final AtomicReference<Handler<HttpServerRequest>> s3Handler = new AtomicReference<>();
  /** The headers of each request the stub has received, in order. */
  private final List<MultiMap> s3Requests = Collections.synchronizedList(new ArrayList<>());

  @BeforeAll
  void start(Vertx vertx) throws Exception {
    this.vertx = vertx;
    s3 = await(vertx.createHttpServer().requestHandler(request -> {
      s3Requests.add(MultiMap.caseInsensitiveMultiMap().addAll(request.headers()));
      s3Handler.get().handle(request);
    }).listen(0, "localhost"));
    Examples examples = new Examples();
    wholeObjectRelay = await(vertx.createHttpServer()
      .requestHandler(request -> examples.getObjectStreamToHttpResponse(client, request))
      .listen(0, "localhost"));
    rangeRelay = await(vertx.createHttpServer()
      .requestHandler(request -> examples.relayRange(client, request))
      .listen(0, "localhost"));
  }

  @AfterAll
  void stop() throws Exception {
    await(rangeRelay.close());
    await(wholeObjectRelay.close());
    await(s3.close());
  }

  @BeforeEach
  void createClient() {
    s3Requests.clear();
    s3Handler.set(request -> request.response().setStatusCode(500).end());
    // One pooled connection, so the stub receives the client's requests in the order they're made
    client = S3Client.create(vertx, new S3ClientOptions()
      .setEndpoint("http://localhost:" + s3.actualPort())
      .setRegion("test-west-1")
      .setCredentials(new S3Credentials("AKIDEXAMPLE", "secret"))
      .setPoolOptions(new PoolOptions().setHttp1MaxSize(1)));
  }

  @AfterEach
  void closeClient() throws Exception {
    await(client.close());
  }

  @Test
  void aRangeIsRelayedAs206WithItsHeadersAndBody() throws Exception {
    s3Handler.set(request -> request.response().setStatusCode(206)
      .putHeader("Content-Range", "bytes 2-5/10").putHeader("Accept-Ranges", "bytes")
      .putHeader("Content-Type", "text/plain").end("2345"));
    try (PlainClient http = new PlainClient(rangeRelay)) {
      http.get("Range: Bytes=2-5\r\n");
      Head head = http.head();
      assertEquals(206, head.status);
      assertEquals("bytes 2-5/10", head.header("Content-Range"));
      assertEquals("bytes", head.header("Accept-Ranges"));
      assertEquals("4", head.header("Content-Length"));
      assertEquals("text/plain", head.header("Content-Type"));
      assertEquals("2345", http.body(4));
    }
    // The unit reaches S3 in lowercase, whatever its case from the HTTP client
    assertEquals("bytes=2-5", onlyRequestToS3().get("Range"));
  }

  @Test
  void anObjectSizeTheServerDidntGiveIsRelayedAsAStar() throws Exception {
    s3Handler.set(request -> request.response().setStatusCode(206)
      .putHeader("Content-Range", "bytes 2-5/*").end("2345"));
    try (PlainClient http = new PlainClient(rangeRelay)) {
      http.get("Range: bytes=2-5\r\n");
      Head head = http.head();
      assertEquals(206, head.status);
      assertEquals("bytes 2-5/*", head.header("Content-Range"));
      assertNull(head.header("Accept-Ranges"));
      assertEquals("2345", http.body(4));
    }
  }

  @Test
  void aWholeObjectAnsweredToARangeIsRelayedAs200() throws Exception {
    s3Handler.set(request -> request.response().putHeader("Accept-Ranges", "bytes").end(OBJECT));
    try (PlainClient http = new PlainClient(rangeRelay)) {
      http.get("Range: bytes=2-5\r\n");
      Head head = http.head();
      assertEquals(200, head.status);
      assertNull(head.header("Content-Range"));
      assertEquals("bytes", head.header("Accept-Ranges"));
      assertEquals("10", head.header("Content-Length"));
      assertEquals(OBJECT, http.body(10));
    }
    assertEquals("bytes=2-5", onlyRequestToS3().get("Range"));
  }

  @Test
  void withoutARangeTheWholeObjectIsRelayed() throws Exception {
    assertWholeObjectRelayed("");
  }

  @ParameterizedTest
  @ValueSource(strings = {"bytes=0-1,4-5", "items=0-5"})
  void anyOtherRangeGetsTheWholeObject(String range) throws Exception {
    assertWholeObjectRelayed("Range: " + range + "\r\n");
  }

  @ParameterizedTest
  @ValueSource(strings = {"bytes=2-5", "bytes=5-3"})
  void aRangeUnderIfRangeGetsTheWholeObject(String range) throws Exception {
    assertWholeObjectRelayed("Range: " + range + "\r\nIf-Range: \"0123abcd\"\r\n");
  }

  @Test
  void aRangePastTheEndIsPassedOnAs416() throws Exception {
    s3Handler.set(request -> request.response().setStatusCode(416)
      .putHeader("Content-Range", "bytes */10").putHeader("Content-Type", "application/xml")
      .end("<Error><Code>InvalidRange</Code><Message>The requested range is not satisfiable"
        + "</Message><RequestId>r-416</RequestId></Error>"));
    try (PlainClient http = new PlainClient(rangeRelay)) {
      http.get("Range: bytes=20-\r\n");
      Head head = http.head();
      assertEquals(416, head.status);
      assertEquals("0", head.header("Content-Length"));
    }
    assertEquals("bytes=20-", onlyRequestToS3().get("Range"));
  }

  @ParameterizedTest
  @ValueSource(strings = {WHOLE_OBJECT, RANGE})
  void aMissingObjectIsPassedOnAs404(String example) throws Exception {
    s3Handler.set(request -> request.response().setStatusCode(404)
      .putHeader("Content-Type", "application/xml")
      .end("<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message>"
        + "<RequestId>r-404</RequestId></Error>"));
    try (PlainClient http = new PlainClient(relay(example))) {
      http.get("");
      assertEquals(404, http.head().status);
    }
  }

  @Test
  void aRejected206IsAnswered502() throws Exception {
    // Bytes 0-3 for a request for bytes 2-5: the client rejects the 206 before reading its body
    s3Handler.set(request -> request.response().setStatusCode(206)
      .putHeader("Content-Range", "bytes 0-3/10").end("0123"));
    try (PlainClient http = new PlainClient(rangeRelay)) {
      http.get("Range: bytes=2-5\r\n");
      Head head = http.head();
      assertEquals(502, head.status);
      assertEquals("0", head.header("Content-Length"));
    }
  }

  @Test
  void anInvalidOrUnsatisfiableRangeIsAnswered416WithNoRequest() throws Exception {
    for (String range : new String[] {"bytes=5-3", "Bytes=10-9", "bytes=-0", "bytes=-000"}) {
      try (PlainClient http = new PlainClient(rangeRelay)) {
        http.get("Range: " + range + "\r\n");
        Head head = http.head();
        assertEquals(416, head.status, range);
        assertEquals("0", head.header("Content-Length"), range);
      }
    }
    // A range of one byte is valid. With one pooled connection, a request made for one of the
    // ranges above would have reached the stub before this one
    s3Handler.set(request -> request.response().setStatusCode(206)
      .putHeader("Content-Range", "bytes 3-3/10").end("3"));
    try (PlainClient http = new PlainClient(rangeRelay)) {
      http.get("Range: bytes=3-3\r\n");
      assertEquals(206, http.head().status);
      assertEquals("3", http.body(1));
    }
    assertEquals("bytes=3-3", onlyRequestToS3().get("Range"));
  }

  @ParameterizedTest
  @ValueSource(strings = {WHOLE_OBJECT, RANGE})
  void aStreamFailingMidBodyClosesTheConnectionOfABodyWithALength(String example)
      throws Exception {
    CompletableFuture<HttpServerRequest> first = new CompletableFuture<>();
    AtomicInteger requests = new AtomicInteger();
    s3Handler.set(request -> {
      if (requests.getAndIncrement() == 0) {
        // 100 bytes of 1000; the test closes the connection once the HTTP client has them
        request.response().putHeader("Content-Length", "1000")
          .write(Buffer.buffer(new byte[100]));
        first.complete(request);
      } else {
        request.response().end(Buffer.buffer(new byte[1000]));
      }
    });
    try (PlainClient http = new PlainClient(relay(example))) {
      http.get("");
      Head head = http.head();
      assertEquals(200, head.status);
      assertEquals("1000", head.header("Content-Length"));
      http.bytes(100);
      await(first.get(30, TimeUnit.SECONDS).connection().close());
      // Had the relay ended the response, it would answer a second request on the connection,
      // where the HTTP client still expects 900 bytes of the first body
      http.get("");
      assertEquals(0, http.untilClosed(900),
        "bytes after the S3 connection closed, which the HTTP client takes for the body's rest");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {WHOLE_OBJECT, RANGE})
  void aStreamFailingMidBodyLeavesAChunkedBodyWithoutItsLastChunk(String example)
      throws Exception {
    CompletableFuture<HttpServerRequest> first = new CompletableFuture<>();
    s3Handler.set(request -> {
      // 100 bytes of a body of unknown length; the test closes the connection once the HTTP
      // client has them
      request.response().setChunked(true).write(Buffer.buffer(new byte[100]));
      first.complete(request);
    });
    try (PlainClient http = new PlainClient(relay(example))) {
      http.get("");
      Head head = http.head();
      assertEquals(200, head.status);
      assertEquals("chunked", head.header("Transfer-Encoding"));
      http.chunks(100);
      await(first.get(30, TimeUnit.SECONDS).connection().close());
      // Had the relay ended the response, its last chunk would make 100 bytes look like the
      // whole body
      assertEquals(0, http.untilClosed(5),
        "bytes after the S3 connection closed, such as the last chunk");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {WHOLE_OBJECT, RANGE})
  void aClientDisconnectCancelsTheS3Read(String example) throws Exception {
    CompletableFuture<Void> s3Closed = new CompletableFuture<>();
    s3Handler.set(request -> {
      request.connection().closeHandler(v -> s3Closed.complete(null));
      // 64 KiB of 1 MiB, then nothing until the connection closes
      request.response().putHeader("Content-Length", "1048576")
        .write(Buffer.buffer(new byte[65536]));
    });
    try (PlainClient http = new PlainClient(relay(example))) {
      http.get("");
      assertEquals(200, http.head().status);
      // Everything the stub sent: with no write left to fail, the relay can notice the
      // disconnect only through the response's close handler
      http.bytes(65536);
    }
    // The stub sends nothing more and the client has no idle timeout: only the relay's cancel
    // closes the S3 connection
    s3Closed.get(30, TimeUnit.SECONDS);
  }

  /** The relay answers {@code 200} with the whole object, which it asked S3 for with no range. */
  private void assertWholeObjectRelayed(String headers) throws Exception {
    s3Handler.set(request -> request.response().end(OBJECT));
    try (PlainClient http = new PlainClient(rangeRelay)) {
      http.get(headers);
      Head head = http.head();
      assertEquals(200, head.status);
      assertNull(head.header("Content-Range"));
      assertEquals(OBJECT, http.body(10));
    }
    assertNull(onlyRequestToS3().get("Range"));
  }

  /** The headers of the one request the stub has received. */
  private MultiMap onlyRequestToS3() {
    assertEquals(1, s3Requests.size(), "requests to S3");
    return s3Requests.get(0);
  }

  private HttpServer relay(String example) {
    return WHOLE_OBJECT.equals(example) ? wholeObjectRelay : rangeRelay;
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  /** A response's status and headers, as the HTTP client received them. */
  private static final class Head {
    final int status;
    private final Map<String, String> headers;

    Head(int status, Map<String, String> headers) {
      this.status = status;
      this.headers = headers;
    }

    String header(String name) {
      return headers.get(name.toLowerCase(Locale.ROOT));
    }
  }

  /** An HTTP/1.1 client on a plain socket, which sees exactly what the relay sends. */
  private static final class PlainClient implements AutoCloseable {
    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;

    PlainClient(HttpServer relay) throws IOException {
      socket = new Socket("localhost", relay.actualPort());
      // A safety net: a read that waits this long fails the test
      socket.setSoTimeout(30_000);
      in = new BufferedInputStream(socket.getInputStream());
      out = socket.getOutputStream();
    }

    /** Sends a GET with these header lines; reads see a connection the relay has closed. */
    void get(String headers) throws IOException {
      try {
        out.write(("GET /videos/big.mp4 HTTP/1.1\r\nHost: localhost\r\n" + headers + "\r\n")
          .getBytes(US_ASCII));
        out.flush();
      } catch (SocketException e) {
        // Closed by the relay
      }
    }

    Head head() throws IOException {
      String status = line();
      Map<String, String> headers = new HashMap<>();
      for (String line = line(); !line.isEmpty(); line = line()) {
        int colon = line.indexOf(':');
        headers.put(line.substring(0, colon).trim().toLowerCase(Locale.ROOT),
          line.substring(colon + 1).trim());
      }
      return new Head(Integer.parseInt(status.split(" ")[1]), headers);
    }

    String body(int length) throws IOException {
      return new String(bytes(length), US_ASCII);
    }

    byte[] bytes(int length) throws IOException {
      byte[] bytes = in.readNBytes(length);
      if (bytes.length != length) {
        throw new EOFException("closed after " + bytes.length + " of " + length + " bytes");
      }
      return bytes;
    }

    /** Reads chunks until they have brought this many bytes; the last chunk fails. */
    void chunks(int length) throws IOException {
      int received = 0;
      while (received < length) {
        int size = Integer.parseInt(line(), 16);
        if (size == 0) {
          throw new AssertionError("the last chunk, after " + received + " bytes");
        }
        bytes(size);
        line();
        received += size;
      }
    }

    /** The number of bytes that come before the relay closes the connection, at most max. */
    int untilClosed(int max) throws IOException {
      int count = 0;
      try {
        while (count < max && in.read() >= 0) {
          count++;
        }
      } catch (SocketException e) {
        // Reset by the relay: closed too
      }
      return count;
    }

    private String line() throws IOException {
      ByteArrayOutputStream line = new ByteArrayOutputStream();
      for (int b = in.read(); b != '\n'; b = in.read()) {
        if (b < 0) {
          throw new EOFException("closed after " + line.size() + " bytes of a line");
        }
        if (b != '\r') {
          line.write(b);
        }
      }
      return new String(line.toByteArray(), US_ASCII);
    }

    @Override
    public void close() throws IOException {
      socket.close();
    }
  }
}
