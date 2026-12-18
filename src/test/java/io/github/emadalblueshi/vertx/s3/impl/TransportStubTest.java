package io.github.emadalblueshi.vertx.s3.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collector;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.emadalblueshi.vertx.s3.NettyLeakCheck;
import io.github.emadalblueshi.vertx.s3.NettyLeaks;
import io.github.emadalblueshi.vertx.s3.S3Client;
import io.github.emadalblueshi.vertx.s3.S3ClientException;
import io.github.emadalblueshi.vertx.s3.S3ClientOptions;
import io.github.emadalblueshi.vertx.s3.S3CompletedPart;
import io.github.emadalblueshi.vertx.s3.S3Credentials;
import io.github.emadalblueshi.vertx.s3.S3ListObjectsOptions;
import io.github.emadalblueshi.vertx.s3.S3ObjectMetadata;
import io.github.emadalblueshi.vertx.s3.S3ObjectStream;
import io.github.emadalblueshi.vertx.s3.S3PutObjectOptions;
import io.github.emadalblueshi.vertx.s3.S3ServiceException;
import io.github.emadalblueshi.vertx.s3.context.CallerContext;
import io.github.emadalblueshi.vertx.s3.context.CallerKind;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.Promise;
import io.vertx.core.ThreadingModel;
import io.vertx.core.VerticleBase;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.core.metrics.MetricsOptions;
import io.vertx.core.net.HostAndPort;
import io.vertx.core.net.PemKeyCertOptions;
import io.vertx.core.net.PemTrustOptions;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;

/**
 * The transport against a local Vert.x HTTP(S) stub: what is sent on the wire (path, query,
 * Host, signing headers, Content-Length, payload hash) and how responses and failures are mapped.
 * Signature validity itself is verified against Silo.
 */
@ExtendWith(NettyLeakCheck.class)
@ExtendWith(VertxExtension.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TransportStubTest {

  private static final String LIST_BUCKETS = "<ListAllMyBucketsResult><Owner><ID>owner-id</ID></Owner><Buckets>"
    + "<Bucket><Name>b1</Name><CreationDate>2026-11-20T10:15:30.000Z</CreationDate></Bucket></Buckets>"
    + "</ListAllMyBucketsResult>";

  private Vertx vertx;
  private HttpServer http;
  private HttpServer https;
  private final AtomicReference<Function<Captured, Stub>> responder = new AtomicReference<>();
  private final AtomicReference<Captured> last = new AtomicReference<>();
  private final AtomicInteger requests = new AtomicInteger();
  /** Completed when the stub sees a connection close; replaced before each test. */
  private final AtomicReference<Promise<Void>> connectionClosed = new AtomicReference<>(Promise.promise());

  @BeforeAll
  void startStubs(Vertx vertx, VertxTestContext testContext) {
    this.vertx = vertx;
    HttpServerOptions tls = new HttpServerOptions().setSsl(true).setKeyCertOptions(new PemKeyCertOptions()
      .setCertPath("tls/test-only-silo-selfsigned.crt").setKeyPath("tls/test-only-silo-selfsigned.key"));
    Future.all(
        vertx.createHttpServer().requestHandler(this::handle).listen(0, "localhost").onSuccess(s -> http = s),
        vertx.createHttpServer(tls).requestHandler(this::handle).listen(0, "localhost").onSuccess(s -> https = s))
      .onComplete(testContext.succeedingThenComplete());
  }

  @AfterAll
  void stopStubs(VertxTestContext testContext) {
    Future.all(http.close(), https.close()).onComplete(testContext.succeedingThenComplete());
  }

  @BeforeEach
  void reset() {
    responder.set(c -> new Stub(200, LIST_BUCKETS));
    last.set(null);
    requests.set(0);
    connectionClosed.set(Promise.promise());
  }

  private void handle(io.vertx.core.http.HttpServerRequest request) {
    Promise<Void> closed = connectionClosed.get();
    request.connection().closeHandler(v -> closed.tryComplete());
    request.body().onSuccess(body -> {
      Captured captured = new Captured(request.method(), request.uri(),
        MultiMap.caseInsensitiveMultiMap().addAll(request.headers()), body);
      last.set(captured);
      requests.incrementAndGet();
      Stub stub = responder.get().apply(captured);
      if (stub.closeConnection) {
        request.connection().close();
        return;
      }
      if (stub.withholdResponse) {
        return; // the client resets the request, closing the connection
      }
      io.vertx.core.http.HttpServerResponse response = request.response().setStatusCode(stub.status);
      stub.headers.forEach(response::putHeader);
      Buffer out = stub.raw != null ? stub.raw : Buffer.buffer(stub.body);
      if (stub.headersOnly) {
        response.writeHead(); // the announced body never comes
      } else if (stub.backedUp != null) {
        fillUntilBackpressure(response, stub);
      } else if (stub.chunked) {
        response.setChunked(true);
        for (int i = 0; i < out.length(); i += 8192) {
          response.write(out.slice(i, Math.min(out.length(), i + 8192)));
        }
        if (stub.thenClose) {
          request.connection().close();
        } else if (stub.endThenClose) {
          response.end().onComplete(ended -> stub.closeAfter.onComplete(signal -> request.connection().close()));
        } else if (!stub.withholdEnd) {
          response.end();
        } // else: the response stays open until the client closes the connection
      } else {
        response.end(out);
      }
    });
  }

  /**
   * Writes chunks (from {@link #BACKPRESSURE_SEED}) until the write queue is full, i.e. the client
   * has stopped reading with data pending; then completes {@code stub.backedUp}, and once the
   * client reads again, writes {@link #CHUNKS_AFTER_DRAIN} more chunks and ends. The number of
   * chunks written is published in {@code stub.chunksWritten} before the end. A client that never
   * stops reading (a stream that isn't paused) fails {@code stub.backedUp} after
   * {@link #MAX_CHUNKS_BEFORE_BACKPRESSURE} chunks instead of looping forever.
   */
  private static void fillUntilBackpressure(io.vertx.core.http.HttpServerResponse response, Stub stub) {
    response.setChunked(true);
    Random random = new Random(BACKPRESSURE_SEED);
    int written = 0;
    while (!response.writeQueueFull()) {
      if (written == MAX_CHUNKS_BEFORE_BACKPRESSURE) {
        stub.backedUp.fail("the client never stopped reading");
        response.reset();
        return;
      }
      response.write(backpressureChunk(random));
      written++;
    }
    int beforeDrain = written;
    stub.backedUp.complete();
    response.drainHandler(v -> {
      response.drainHandler(null);
      for (int i = 0; i < CHUNKS_AFTER_DRAIN; i++) {
        response.write(backpressureChunk(random));
      }
      stub.chunksWritten.set(beforeDrain + CHUNKS_AFTER_DRAIN);
      response.end();
    });
  }

  private static final long BACKPRESSURE_SEED = 3;
  private static final int CHUNKS_AFTER_DRAIN = 4;
  /** 256 MiB: far more than any socket buffers, so only a client that keeps reading gets there. */
  private static final int MAX_CHUNKS_BEFORE_BACKPRESSURE = 4096;

  private static Buffer backpressureChunk(Random random) {
    byte[] chunk = new byte[64 * 1024];
    random.nextBytes(chunk);
    return Buffer.buffer(chunk);
  }

  // --- what goes on the wire -----------------------------------------------------------------------

  @Test
  void listBucketsSendsASignedGetAndParsesTheResult(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    client.listBuckets().eventually(client::close).onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertEquals("b1", result.getBuckets().get(0).getName());
      assertEquals("owner-id", result.getOwner().getId());
      Captured c = last.get();
      assertEquals(HttpMethod.GET, c.method);
      assertEquals("/", c.uri);
      assertEquals("localhost:" + http.actualPort(), c.headers.get("Host"));
      assertTrue(c.headers.get("Authorization").startsWith(
        "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"), c.headers.get("Authorization"));
      assertTrue(c.headers.get("Authorization").contains("/test-west-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, "));
      assertEquals(S3SignatureV4.EMPTY_PAYLOAD_SHA256, c.headers.get("x-amz-content-sha256"));
      assertNotNull(c.headers.get("x-amz-date"));
      assertNull(c.headers.get("Content-Length"), "no Content-Length for a bodiless GET");
      testContext.completeNow();
    })));
  }

  @Test
  void smallBodyIsSignedInlineWithEncodedPathAndQuery(VertxTestContext testContext) {
    Transport transport = transport(options(http.actualPort(), false));
    S3Request request = new S3Request(HttpMethod.PUT, "bucket", "dir/a b+c.txt",
      List.of(Map.entry("tagging", ""), Map.entry("versionId", "v/1")), List.of(Map.entry("Content-Type", "text/plain")),
      Buffer.buffer("hello"));
    responder.set(c -> new Stub(200, ""));
    transport.execute(ContextSupport.capture(vertx), request).eventually(transport::close)
      .onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        Captured c = last.get();
        assertEquals("/bucket/dir/a%20b%2Bc.txt?tagging=&versionId=v%2F1", c.uri);
        assertEquals("5", c.headers.get("Content-Length"));
        assertEquals("hello", c.body.toString());
        assertEquals(HashUtil.sha256Hex("hello"), c.headers.get("x-amz-content-sha256"));
        assertEquals("text/plain", c.headers.get("Content-Type"));
        assertTrue(c.headers.get("Authorization").contains("SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date,"));
        testContext.completeNow();
      })));
  }

  @Test
  void largeBodyOverHttpIsHashedOffTheCallerThreadAndStillCorrect(VertxTestContext testContext) {
    byte[] data = new byte[PayloadMode.MAX_INLINE_HASH_SIZE + 1];
    new Random(42).nextBytes(data);
    Transport transport = transport(options(http.actualPort(), false));
    responder.set(c -> new Stub(200, ""));
    transport.execute(ContextSupport.capture(vertx), new S3Request(HttpMethod.PUT, "bucket", "big.bin", List.of(), List.of(),
        Buffer.buffer(data))).eventually(transport::close)
      .onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(HashUtil.sha256Hex(data), last.get().headers.get("x-amz-content-sha256"));
        assertEquals(Integer.toString(data.length), last.get().headers.get("Content-Length"));
        testContext.completeNow();
      })));
  }

  @Test
  void putWithoutBodySendsContentLengthZero(VertxTestContext testContext) {
    Transport transport = transport(options(http.actualPort(), false));
    responder.set(c -> new Stub(200, ""));
    transport.execute(ContextSupport.capture(vertx), new S3Request(HttpMethod.PUT, "bucket", null, List.of(), List.of(), null))
      .eventually(transport::close)
      .onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals("/bucket", last.get().uri);
        assertEquals("0", last.get().headers.get("Content-Length"));
        assertEquals(S3SignatureV4.EMPTY_PAYLOAD_SHA256, last.get().headers.get("x-amz-content-sha256"));
        testContext.completeNow();
      })));
  }

  @Test
  void bodiesAreUnsignedOverTls(VertxTestContext testContext) {
    Transport transport = transport(options(https.actualPort(), true));
    responder.set(c -> new Stub(200, ""));
    transport.execute(ContextSupport.capture(vertx), new S3Request(HttpMethod.PUT, "bucket", "k", List.of(), List.of(),
        Buffer.buffer("data"))).eventually(transport::close)
      .onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(S3SignatureV4.UNSIGNED_PAYLOAD, last.get().headers.get("x-amz-content-sha256"));
        assertEquals("localhost:" + https.actualPort(), last.get().headers.get("Host"));
        testContext.completeNow();
      })));
  }

  @Test
  void bodilessRequestsAreUnsignedOverTls(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(https.actualPort(), true));
    client.listBuckets().eventually(client::close).onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertEquals(S3SignatureV4.UNSIGNED_PAYLOAD, last.get().headers.get("x-amz-content-sha256"));
      assertTrue(last.get().headers.get("Authorization").contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date,"));
      testContext.completeNow();
    })));
  }

  @Test
  void sessionTokenIsSentAndSigned(VertxTestContext testContext) {
    S3ClientOptions options = options(http.actualPort(), false)
      .setCredentials(new S3Credentials("AKIDEXAMPLE", "secret").setSessionToken("token-123"));
    S3Client client = S3Client.create(vertx, options);
    client.listBuckets().eventually(client::close).onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertEquals("token-123", last.get().headers.get("x-amz-security-token"));
      assertTrue(last.get().headers.get("Authorization").contains(";x-amz-security-token,"));
      testContext.completeNow();
    })));
  }

  @Test
  void defaultPortIsOmittedFromTheAuthority() {
    // Pins the Vert.x behavior the transport relies on for default ports
    // (the signer omits them too).
    assertEquals("s3.example.com", HostAndPort.authority("s3.example.com", -1).toString());
    assertEquals(S3SignatureV4.hostHeader("s3.example.com", -1, true), HostAndPort.authority("s3.example.com", -1).toString());
  }

  @Test
  void userAgentIsSentButNotSigned(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    client.listBuckets().eventually(client::close).onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      Captured c = last.get();
      assertEquals(UserAgent.VALUE, c.headers.get("User-Agent"));
      assertTrue(c.headers.get("User-Agent").matches("vertx-s3-client/\\d+\\.\\d+\\.\\d+.*"), c.headers.get("User-Agent"));
      assertFalse(c.headers.get("Authorization").contains("user-agent"), c.headers.get("Authorization"));
      testContext.completeNow();
    })));
  }

  @Test
  void createBucketSendsTheLocationConstraint(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, ""));
    client.createBucket("my-bucket").eventually(client::close).onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      Captured c = last.get();
      assertEquals(HttpMethod.PUT, c.method);
      assertEquals("/my-bucket", c.uri);
      String body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CreateBucketConfiguration "
        + "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>test-west-1</LocationConstraint>"
        + "</CreateBucketConfiguration>";
      assertEquals(body, c.body.toString());
      assertEquals(Integer.toString(body.length()), c.headers.get("Content-Length"));
      assertEquals(HashUtil.sha256Hex(body), c.headers.get("x-amz-content-sha256"));
      testContext.completeNow();
    })));
  }

  @Test
  void createBucketInUsEast1SendsNoBody(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false).setRegion("us-east-1"));
    responder.set(c -> new Stub(200, ""));
    client.createBucket("my-bucket").eventually(client::close).onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      Captured c = last.get();
      assertEquals(0, c.body.length());
      assertEquals("0", c.headers.get("Content-Length"));
      assertEquals(S3SignatureV4.EMPTY_PAYLOAD_SHA256, c.headers.get("x-amz-content-sha256"));
      testContext.completeNow();
    })));
  }

  @Test
  void headAndDeleteBucketUseTheirMethods(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(c.method == HttpMethod.HEAD ? 200 : 204, ""));
    client.headBucket("my-bucket")
      .compose(v -> {
        testContext.verify(() -> {
          assertEquals(HttpMethod.HEAD, last.get().method);
          assertEquals("/my-bucket", last.get().uri);
        });
        return client.deleteBucket("my-bucket");
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertEquals(HttpMethod.DELETE, last.get().method);
        assertEquals("/my-bucket", last.get().uri);
        assertEquals(2, requests.get());
        testContext.completeNow();
      })));
  }

  @Test
  void invalidBucketNameFailsWithoutAnyRequest(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    client.createBucket("Invalid_Name").eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "nothing sent");
      assertTrue(e.getMessage().startsWith("Invalid bucket name \"Invalid_Name\""), e.getMessage());
      assertEquals(0, requests.get());
      testContext.completeNow();
    })));
  }

  // --- responses and failures -------------------------------------------------------------------------

  @Test
  void headBucket404HasStatusButNoErrorCode(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(404, "").header("x-amz-request-id", "req-404"));
    client.headBucket("missing").eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      S3ServiceException service = assertInstanceOf(S3ServiceException.class, e);
      assertEquals(404, service.getStatusCode());
      assertNull(service.getErrorCode());
      assertEquals("req-404", service.getRequestId());
      testContext.completeNow();
    })));
  }

  @Test
  void errorDocumentBecomesServiceException(VertxTestContext testContext) {
    responder.set(c -> new Stub(403, "<Error><Code>SignatureDoesNotMatch</Code><Message>Bad signature</Message>"
      + "<RequestId>REQ</RequestId></Error>"));
    expectFailure(testContext, e -> {
      S3ServiceException service = assertInstanceOf(S3ServiceException.class, e);
      assertEquals(403, service.getStatusCode());
      assertEquals("SignatureDoesNotMatch", service.getErrorCode());
      assertEquals("REQ", service.getRequestId());
    });
  }

  @Test
  void proxyHtmlPageBecomesServiceExceptionWithStatus(VertxTestContext testContext) {
    responder.set(c -> new Stub(502, "<html><body>Bad Gateway</body></html>"));
    expectFailure(testContext, e -> {
      S3ServiceException service = assertInstanceOf(S3ServiceException.class, e);
      assertEquals(502, service.getStatusCode());
      assertNull(service.getErrorCode());
      assertTrue(service.getMessage().contains("Bad Gateway"), service.getMessage());
    });
  }

  @Test
  void redirectsAreNotFollowed(VertxTestContext testContext) {
    responder.set(c -> new Stub(307, "<Error><Code>TemporaryRedirect</Code></Error>")
      .header("Location", "http://localhost:" + http.actualPort() + "/elsewhere"));
    expectFailure(testContext, e -> {
      assertEquals(307, assertInstanceOf(S3ServiceException.class, e).getStatusCode());
      assertEquals(1, requests.get(), "the redirect must not be followed");
    });
  }

  @Test
  void malformedSuccessBodyBecomesClientException(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, "<ListAllMyBucketsResult><Buckets>"));
    expectFailure(testContext, e -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "a read");
      assertInstanceOf(XmlParseException.class, e.getCause());
    });
  }

  @Test
  void connectionRefusedBecomesClientException(VertxTestContext testContext) throws IOException {
    int closedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      closedPort = socket.getLocalPort();
    }
    S3Client client = S3Client.create(vertx, options(closedPort, false));
    client.listBuckets().eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertInstanceOf(S3ClientException.class, e);
      assertNotNull(e.getCause());
      testContext.completeNow();
    })));
  }

  @Test
  void closedClientFailsAndCloseIsIdempotent(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    client.close()
      .compose(v -> client.close())
      .compose(v -> client.listBuckets())
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "nothing sent");
        assertTrue(e.getMessage().contains("closed"), e.getMessage());
        assertFalse(requests.get() > 0);
        testContext.completeNow();
      })));
  }

  // --- the outcome of a failure: S3ClientException.isOutcomeUnknown() ----------------------------

  /** Every kind of operation, and whether it could change what is stored. */
  private enum Operation {
    LIST_BUCKETS(false), CREATE_BUCKET(true), HEAD_BUCKET(false), DELETE_BUCKET(true), LIST_OBJECTS(false),
    PUT_OBJECT(true), PUT_OBJECT_FROM_A_STREAM(true), PUT_FILE(true), GET_OBJECT(false),
    GET_OBJECT_STREAM(false), HEAD_OBJECT(false), DELETE_OBJECT(true), COPY_OBJECT(true),
    CREATE_MULTIPART_UPLOAD(true), COMPLETE_MULTIPART_UPLOAD(true), ABORT_MULTIPART_UPLOAD(true),
    LIST_PARTS(false), LIST_MULTIPART_UPLOADS(false);

    final boolean writes;

    Operation(boolean writes) {
      this.writes = writes;
    }
  }

  /**
   * A failure before anything is sent leaves the outcome known, whatever the operation: the
   * client doesn't trust the stub's certificate, so the TLS handshake fails before the request is
   * written.
   */
  @ParameterizedTest
  @EnumSource(Operation.class)
  void aFailureBeforeSendingLeavesTheOutcomeKnown(Operation operation, VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, new S3ClientOptions().setEndpoint("https://localhost:" + https.actualPort())
      .setRegion("test-west-1").setCredentials(new S3Credentials("AKIDEXAMPLE", "secret")));
    run(operation, client).eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), e::toString);
      assertEquals(0, requests.get(), "nothing reached the stub");
      testContext.completeNow();
    })));
  }

  /**
   * A connection lost once the stub has read the whole request, before any response, leaves the
   * outcome unknown for an operation that could change what is stored, and known for a read.
   */
  @ParameterizedTest
  @EnumSource(Operation.class)
  void aConnectionLostAfterSendingLeavesTheOutcomeUnknownForWritesOnly(Operation operation,
                                                                        VertxTestContext testContext) {
    responder.set(c -> new Stub(200, "").closeConnection());
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    run(operation, client).eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
      assertTrue(failure.getMessage().startsWith("S3 request failed: "), failure.getMessage());
      assertEquals(operation.writes, failure.isOutcomeUnknown(), failure::toString);
      assertEquals(1, requests.get(), "the stub read the whole request");
      testContext.completeNow();
    })));
  }

  /**
   * A buffered request whose write the transport fails never got out whole, though its whole body
   * was handed to the transport and part of it went out: short of its Content-Length, it can't be
   * stored, so the outcome is known. The client is closed while the body's bytes are still queued
   * for a server that stopped reading: one 8 MiB body is more than the fixed socket buffers and the
   * paused server can hold, so bytes are queued whatever the timing. Closing the client closes the
   * connection (since Vert.x 5.2.5), which fails the write before it fails the request.
   */
  @Test
  void aBufferedWriteCutOffMidBodyLeavesTheOutcomeKnown(VertxTestContext testContext) {
    Promise<Void> headReceived = Promise.promise();
    vertx.createHttpServer(new HttpServerOptions().setReceiveBufferSize(4 * 1024))
      .requestHandler(request -> {
        request.pause();
        headReceived.tryComplete();
      })
      .listen(0, "localhost")
      .compose(stalled -> {
        S3ClientOptions options = options(stalled.actualPort(), false);
        options.getHttpClientOptions().setSendBufferSize(64 * 1024);
        S3Client client = S3Client.create(vertx, options);
        Future<String> write = client.putObject("bucket", "key", Buffer.buffer(new byte[8 * 1024 * 1024]));
        return headReceived.future()
          .compose(v -> client.close())
          .compose(v -> write.<Void>transform(ar -> {
            testContext.verify(() -> {
              S3ClientException failure = assertInstanceOf(S3ClientException.class, ar.cause());
              assertTrue(failure.getMessage().startsWith("S3 request failed: "), failure.getMessage());
              assertFalse(failure.isOutcomeUnknown(), "its write failed: the whole body never got out");
            });
            return Future.succeededFuture();
          }))
          .eventually(stalled::close);
      })
      .onComplete(testContext.succeedingThenComplete());
  }

  /**
   * A request that waits for the pool's one connection, which a paused object stream holds, and
   * that Vert.x 5.2.5 hands that connection as the server closes it, fails without being sent,
   * whatever the operation and the kind of caller, and its outcome is known: the server never got
   * it (a known issue; with Vert.x 5.2.4, the request got a new connection). The stream's response
   * has ended, but Vert.x holds its last messages, its end included, on the connection while the
   * stream is paused, so the connection isn't back in the pool when the request asks for it. The
   * stub closes the connection once the client's metrics report the request queued for a
   * connection. Vert.x then hands the stream the messages it held, which frees the connection, and
   * the pool hands it to the request before Vert.x has marked it closed.
   * <p>
   * The stream is read from the test's thread, and the client's {@code Vertx} has one event loop,
   * so the stream frees the connection inside the task that closes it, on the only event loop. A
   * request made on an event loop or from a non-Vert.x thread gets the connection in that task,
   * before it is marked closed: its write fails at once, then the request. One made on a worker or
   * a virtual thread asks the connection for a stream from a later task on that event loop, once
   * the connection is marked closed, and fails at once. Either way, this order holds whatever the
   * timing.
   */
  @ParameterizedTest
  @EnumSource(Operation.class)
  void aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnownOnAnEventLoop(Operation operation)
      throws Exception {
    aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnown(CallerKind.EVENT_LOOP, operation);
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  void aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnownOnAWorker(Operation operation)
      throws Exception {
    aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnown(CallerKind.WORKER, operation);
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  @Tag("virtual-threads")
  void aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnownOnAVirtualThread(Operation operation)
      throws Exception {
    aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnown(CallerKind.VIRTUAL_THREAD, operation);
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  void aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnownOnANonVertxThread(Operation operation)
      throws Exception {
    aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnown(CallerKind.NON_VERTX_THREAD, operation);
  }

  private void aWaitingRequestHandedAClosingConnectionFailsWithItsOutcomeKnown(CallerKind kind, Operation operation)
      throws Exception {
    Promise<Void> close = Promise.promise();
    responder.set(c -> c.uri.equals("/bucket/read")
      ? new Stub(200, Buffer.buffer(new byte[20])).chunked().endThenCloseAfter(close.future())
      : new Stub(200, ""));
    S3ClientOptions options = options(http.actualPort(), false);
    options.getHttpClientOptions().setMaxChunkSize(1);
    options.getPoolOptions().setHttp1MaxSize(1);
    ConnectionCount connections = new ConnectionCount();
    Vertx own = Vertx.builder()
      .with(new VertxOptions().setEventLoopPoolSize(1).setMetricsOptions(new MetricsOptions().setEnabled(true)))
      .withMetrics(connections).build();
    try {
      S3Client client = S3Client.create(own, options);
      S3ObjectStream stream = await(client.getObjectStream("bucket", "read"));
      CallerContext caller = await(CallerContext.deploy(own, kind));
      Future<Object> request = caller.assertCompletesOnCallerContext(context -> run(operation, client, own).mapEmpty());
      await(connections.queued(2)); // the stream's request for a connection, then this one's
      close.complete();
      Throwable failure = await(request.transform(ar -> Future.succeededFuture(ar.cause())));
      S3ClientException exception = assertInstanceOf(S3ClientException.class, failure, "the request failed");
      assertEquals("S3 request failed: Connection was closed", exception.getMessage());
      assertFalse(exception.isOutcomeUnknown(), "nothing was sent");
      assertEquals(1, requests.get(), "the stub got the stream's request only");
      assertEquals(1, connections.opened.get(), "no other connection");
      assertNotNull(stream);
      await(client.close());
    } finally {
      await(own.close());
    }
  }

  /**
   * A server that reads the request and never answers: the connection's 1 s idle timeout, the
   * only bound on that wait, ends the request (R1). Its outcome is unknown for a write the server
   * read whole, and known for a read. The idle timeout may fire before the request is written,
   * which leaves the outcome known: nothing waits for a step it can preempt, and every check holds
   * in either order. The server sees its connection close after any request it read.
   */
  @ParameterizedTest
  @EnumSource(value = Operation.class, names = {"GET_OBJECT", "PUT_OBJECT", "COPY_OBJECT"})
  void anUnansweredRequestFailsAtTheIdleTimeoutWithItsOutcome(Operation operation, VertxTestContext testContext) {
    AtomicInteger read = new AtomicInteger();
    Promise<Void> closed = Promise.promise();
    vertx.createHttpServer()
      .connectionHandler(connection -> connection.closeHandler(v -> closed.tryComplete()))
      .requestHandler(request -> request.body().onSuccess(body -> read.incrementAndGet()))
      .listen(0, "localhost")
      .compose(silent -> {
        S3ClientOptions options = options(silent.actualPort(), false);
        options.getHttpClientOptions().setIdleTimeout(1);
        S3Client client = S3Client.create(vertx, options);
        return run(operation, client)
          .<Void>transform(ar -> closed.future().onSuccess(v -> testContext.verify(() -> {
            S3ClientException failure = assertInstanceOf(S3ClientException.class, ar.cause());
            assertEquals(operation.writes && read.get() == 1, failure.isOutcomeUnknown(), failure::toString);
          })))
          .eventually(client::close)
          .eventually(silent::close);
      })
      .onComplete(testContext.succeedingThenComplete());
  }

  /**
   * A {@code 502}, {@code 503} or {@code 504} without an S3 error code, as a proxy or load balancer
   * answers while the request may go on, after a write the stub read: an {@code S3ServiceException}
   * with that status and no error code, which the docs tell callers to treat as an unknown outcome.
   */
  @ParameterizedTest
  @MethodSource("writesAndProxyStatuses")
  void aProxyErrorAfterAWriteIsAServiceExceptionWithoutAnErrorCode(Operation operation, int status,
                                                                     VertxTestContext testContext) {
    responder.set(c -> new Stub(status, "<html><body>" + status + " from a proxy</body></html>"));
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    run(operation, client).eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      S3ServiceException failure = assertInstanceOf(S3ServiceException.class, e);
      assertEquals(status, failure.getStatusCode());
      assertNull(failure.getErrorCode(), "no S3 error code");
      assertEquals(1, requests.get(), "the stub read the whole request");
      testContext.completeNow();
    })));
  }

  static Stream<Arguments> writesAndProxyStatuses() {
    return Stream.of(Operation.values()).filter(operation -> operation.writes)
      .flatMap(operation -> Stream.of(502, 503, 504).map(status -> Arguments.of(operation, status)));
  }

  /** Runs {@code operation} with small arguments; it fails against the stubs of the tests above. */
  private Future<?> run(Operation operation, S3Client client) {
    return run(operation, client, vertx);
  }

  /**
   * Like {@link #run(Operation, S3Client)}, with the source stream and the temporary file on
   * {@code on}'s contexts.
   */
  private Future<?> run(Operation operation, S3Client client, Vertx on) {
    switch (operation) {
      case LIST_BUCKETS:
        return client.listBuckets();
      case CREATE_BUCKET:
        return client.createBucket("bucket");
      case HEAD_BUCKET:
        return client.headBucket("bucket");
      case DELETE_BUCKET:
        return client.deleteBucket("bucket");
      case LIST_OBJECTS:
        return client.listObjects("bucket", null);
      case PUT_OBJECT:
        return client.putObject("bucket", "key", Buffer.buffer("hello"));
      case PUT_OBJECT_FROM_A_STREAM:
        return putFromAStream(on, client, "hello");
      case PUT_FILE:
        return tempFile(on, "hello").compose(path -> client.putFile("bucket", "key", path));
      case GET_OBJECT:
        return client.getObject("bucket", "key");
      case GET_OBJECT_STREAM:
        return client.getObjectStream("bucket", "key");
      case HEAD_OBJECT:
        return client.headObject("bucket", "key");
      case DELETE_OBJECT:
        return client.deleteObject("bucket", "key");
      case COPY_OBJECT:
        return client.copyObject("bucket", "source", "bucket", "key");
      case CREATE_MULTIPART_UPLOAD:
        return client.createMultipartUpload("bucket", "key", null);
      case COMPLETE_MULTIPART_UPLOAD:
        return client.completeMultipartUpload("bucket", "key", "up-1", List.of(new S3CompletedPart(1, "\"e1\"")));
      case ABORT_MULTIPART_UPLOAD:
        return client.abortMultipartUpload("bucket", "key", "up-1");
      case LIST_PARTS:
        return client.listParts("bucket", "key", "up-1");
      case LIST_MULTIPART_UPLOADS:
        return client.listMultipartUploads("bucket", null);
      default:
        throw new AssertionError(operation);
    }
  }

  /** {@code putObject} from a stream of one chunk: one PutObject, sent when the stream ends. */
  private static Future<String> putFromAStream(Vertx on, S3Client client, String content) {
    ScriptedReadStream source = new ScriptedReadStream(on.getOrCreateContext());
    Future<String> upload = client.putObject("bucket", "key", source);
    source.whenResumed().compose(v -> source.emit(content)).compose(v -> source.end());
    return upload;
  }

  /** A temporary file with {@code content}, deleted when the JVM exits. */
  private static Future<String> tempFile(Vertx on, String content) {
    return on.fileSystem().createTempFile("vertx-s3-upload-", ".bin")
      .compose(path -> {
        new java.io.File(path).deleteOnExit();
        return on.fileSystem().writeFile(path, Buffer.buffer(content)).map(path);
      });
  }

  // --- streamed bodies (file ranges): the transport's own pipe -------------------------------------

  @Test
  void streamedBodyIsSentWithItsExactContentLength(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, ""));
    ScriptedReadStream body = pausedSource();
    Transport.StreamedExchange exchange = streamed(body, 5);
    body.whenResumed().compose(v -> body.emit("hel")).compose(v -> body.emit("lo")).compose(v -> body.end());
    exchange.response.onComplete(testContext.succeeding(response -> testContext.verify(() -> {
      assertEquals("hello", last.get().body.toString());
      assertEquals("5", last.get().headers.get("Content-Length"));
      assertEquals(S3SignatureV4.UNSIGNED_PAYLOAD, last.get().headers.get("x-amz-content-sha256"));
      testContext.completeNow();
    })));
  }

  /**
   * A body that ends short of its Content-Length (a file that shrank) resets the request instead of
   * ending it. The request was never sent, its whole body never handed over, so it can't be
   * stored: the outcome is known.
   */
  @Test
  void streamedBodyEndingShortResetsTheRequest(VertxTestContext testContext) {
    ScriptedReadStream body = pausedSource();
    Transport.StreamedExchange exchange = streamed(body, 5);
    body.whenResumed().compose(v -> body.emit("abc")).compose(v -> body.end());
    exchange.response.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "3 of 5 bytes written");
      assertEquals("The file changed during the upload: 5 bytes expected, 3 read", e.getMessage());
      connectionClosed.get().future().onComplete(testContext.succeedingThenComplete());
    })));
  }

  /** A body that ends before its first byte resets a request never sent: the outcome is known. */
  @Test
  void streamedBodyEndingBeforeItsFirstByteLeavesTheOutcomeKnown(VertxTestContext testContext) {
    ScriptedReadStream body = pausedSource();
    Transport.StreamedExchange exchange = streamed(body, 5);
    body.whenResumed().compose(v -> body.end());
    exchange.response.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "nothing written");
      assertEquals("The file changed during the upload: 5 bytes expected, 0 read", e.getMessage());
      assertEquals(0, requests.get());
      testContext.completeNow();
    })));
  }

  /**
   * A streamed request counts as sent at its final write, once its whole body is handed to the
   * transport, not at its first byte; a reset after that, before the response, doesn't undo it.
   * The stub reads the whole request (its Content-Length is met; the body never ends) and never
   * answers.
   */
  @Test
  void streamedRequestIsSentAtItsFinalWrite(VertxTestContext testContext) {
    Promise<Void> received = Promise.promise();
    responder.set(c -> {
      received.tryComplete();
      return new Stub(200, "").withholdResponse();
    });
    ScriptedReadStream body = pausedSource();
    Transport.StreamedExchange exchange = streamed(body, 5);
    S3ClientException closing = S3ClientException.outcomeUnknown("closing", null);
    body.whenResumed()
      .compose(v -> body.emit("abc"))
      .compose(v -> {
        testContext.verify(() -> assertFalse(exchange.sent(), "3 of 5 bytes written"));
        return body.emit("de");
      })
      .compose(v -> {
        testContext.verify(() -> assertTrue(exchange.sent(), "5 of 5 bytes written"));
        return received.future();
      })
      .onComplete(v -> exchange.reset(closing));
    exchange.response.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertSame(closing, e);
      assertTrue(exchange.sent(), "still sent after the reset");
      connectionClosed.get().future().onComplete(testContext.succeedingThenComplete());
    })));
  }

  /**
   * A streamed request whose connection is lost once its whole body is written leaves the outcome
   * unknown: the stub closes the connection once it has read the whole request.
   */
  @Test
  void aStreamedRequestLostOnceItsWholeBodyIsWrittenLeavesTheOutcomeUnknown(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, "").closeConnection());
    ScriptedReadStream body = pausedSource();
    Transport.StreamedExchange exchange = streamed(body, 5);
    body.whenResumed().compose(v -> body.emit("hello"));
    exchange.response.onComplete(testContext.failing(e -> testContext.verify(() -> {
      S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
      assertTrue(failure.getMessage().startsWith("S3 request failed: "), failure.getMessage());
      assertTrue(failure.isOutcomeUnknown(), "its whole body written, and its result unread");
      testContext.completeNow();
    })));
  }

  /**
   * A streamed request whose connection is lost before its whole body is written leaves the outcome
   * known: a server can't store a request short of its Content-Length. The server closes the
   * connection when the body's first bytes arrive; only 3 of its 5 bytes are ever written.
   */
  @Test
  void aStreamedRequestLostBeforeItsWholeBodyIsWrittenLeavesTheOutcomeKnown(VertxTestContext testContext) {
    vertx.createHttpServer()
      .requestHandler(request -> request.handler(chunk -> request.connection().close()))
      .listen(0, "localhost")
      .compose(closing -> {
        Transport transport = transport(options(closing.actualPort(), false));
        ScriptedReadStream body = pausedSource();
        Transport.StreamedExchange exchange = transport.executeStreamed(ContextSupport.capture(vertx),
          S3Request.object(HttpMethod.PUT, "bucket", "k", List.of(), null).withPayloadHash(S3SignatureV4.UNSIGNED_PAYLOAD),
          body, 5);
        body.whenResumed().compose(v -> body.emit("abc"));
        return exchange.response.transform(Future::succeededFuture)
          .eventually(transport::close)
          .eventually(closing::close);
      })
      .onComplete(testContext.succeeding(result -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, result.cause());
        assertTrue(failure.getMessage().startsWith("S3 request failed: "), failure.getMessage());
        assertFalse(failure.isOutcomeUnknown(), "3 of 5 bytes written");
        testContext.completeNow();
      })));
  }

  /**
   * A streamed write whose result is over the limit leaves its outcome unknown, as a buffered
   * write's does: a response came, so it was sent. A request of an upload's own, a part, leaves it
   * known.
   */
  @Test
  void aStreamedWriteWhoseResultIsOverTheLimitLeavesTheOutcomeUnknown(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[Transport.MAX_BUFFERED_RESPONSE_SIZE + 1])));
    String message = "The response body exceeds the limit of " + Transport.MAX_BUFFERED_RESPONSE_SIZE + " bytes";
    ScriptedReadStream object = pausedSource();
    Transport.StreamedExchange put = streamed(object, 5, false);
    object.whenResumed().compose(v -> object.emit("hello")).compose(v -> object.end());
    put.response
      .transform(putResult -> {
        testContext.verify(() -> {
          S3ClientException e = assertInstanceOf(S3ClientException.class, putResult.cause());
          assertEquals(message, e.getMessage());
          assertTrue(e.isOutcomeUnknown(), "a PutObject");
        });
        ScriptedReadStream part = pausedSource();
        Transport.StreamedExchange upload = streamed(part, 5, true);
        part.whenResumed().compose(v -> part.emit("hello")).compose(v -> part.end());
        return upload.response;
      })
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertEquals(message, e.getMessage());
        assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "a part of an upload's own");
        testContext.completeNow();
      })));
  }

  /** A body that fails resets the request (Vert.x's own pipe would end it, leaving the server waiting). */
  @Test
  void streamedBodyFailureResetsTheRequest(VertxTestContext testContext) {
    ScriptedReadStream body = pausedSource();
    Transport.StreamedExchange exchange = streamed(body, 5);
    IOException disk = new IOException("disk failed");
    body.whenResumed().compose(v -> body.emit("ab")).compose(v -> body.fail(disk));
    exchange.response.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertSame(disk, e);
      connectionClosed.get().future().onComplete(testContext.succeedingThenComplete());
    })));
  }

  @Test
  void streamedRequestCanBeResetBeforeItIsOpen(VertxTestContext testContext) {
    ScriptedReadStream body = pausedSource();
    Transport.StreamedExchange exchange = streamed(body, 5);
    S3ClientException closing = new S3ClientException("closing", null);
    exchange.reset(closing);
    exchange.response.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertSame(closing, e);
      assertEquals(0, requests.get(), "no request completed");
      testContext.completeNow();
    })));
  }

  /**
   * A streamed request reset while bytes are still queued for a server that stopped reading fails,
   * and closing the transport completes, with no idle timeout set: it closes the connection, whose
   * queued bytes are never written here (Vert.x issue #6614, fixed in Vert.x 5.2.5; with 5.2.4, the
   * connection stayed open, and closing waited for it, until an idle timeout or the server closed
   * it). One chunk is more than the fixed socket buffers and the paused server can hold, so bytes
   * are queued whatever the timing. The server is an HTTP server that pauses every request, so the
   * leak check also covers the body it had queued when its connection closes (Vert.x issue #6589,
   * fixed in Vert.x 5.2.4).
   */
  @Test
  void streamedRequestResetWithBytesQueuedIsClosedByClosingTheTransport(VertxTestContext testContext) {
    vertx.createHttpServer(new HttpServerOptions().setReceiveBufferSize(4 * 1024))
      .requestHandler(io.vertx.core.http.HttpServerRequest::pause)
      .listen(0, "localhost")
      .compose(stalled -> {
        S3ClientOptions options = options(stalled.actualPort(), false);
        options.getHttpClientOptions().setSendBufferSize(64 * 1024);
        Transport transport = new Transport(vertx, ClientConfig.from(options));
        ScriptedReadStream body = pausedSource();
        Transport.StreamedExchange exchange = transport.executeStreamed(ContextSupport.capture(vertx),
          S3Request.object(HttpMethod.PUT, "bucket", "k", List.of(), null).withPayloadHash(S3SignatureV4.UNSIGNED_PAYLOAD),
          body, 8 * 1024 * 1024);
        body.whenResumed()
          .compose(v -> body.emit(Buffer.buffer(new byte[1024 * 1024])))
          .onComplete(ar -> exchange.reset(new S3ClientException("closing", null)));
        return exchange.response
          .transform(ar -> transport.close())
          .onSuccess(v -> testContext.verify(() -> assertInstanceOf(S3ClientException.class, exchange.response.cause())))
          .eventually(stalled::close);
      })
      .onComplete(testContext.succeedingThenComplete());
  }

  private ScriptedReadStream pausedSource() {
    ScriptedReadStream body = new ScriptedReadStream(vertx.getOrCreateContext());
    body.pause();
    return body;
  }

  private Transport.StreamedExchange streamed(ScriptedReadStream body, long length) {
    return streamed(body, length, false);
  }

  /** A streamed PutObject; with {@code inUpload}, a request of an upload's own (a part). */
  private Transport.StreamedExchange streamed(ScriptedReadStream body, long length, boolean inUpload) {
    Transport transport = new Transport(vertx, ClientConfig.from(options(http.actualPort(), false)));
    S3Request request = S3Request.object(HttpMethod.PUT, "bucket", "k", java.util.List.of(), null)
      .withPayloadHash(S3SignatureV4.UNSIGNED_PAYLOAD);
    return transport.executeStreamed(ContextSupport.capture(vertx), inUpload ? request.inUpload() : request, body, length);
  }

  // --- objects: wire format, size limits, streams ---------------------------------------------------

  @Test
  void listObjectsSendsASortedEncodedQueryAndDecodesTheResult(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>"
      + "<Contents><Key>a+b/%D9%85%D9%84%D9%81.txt</Key><Size>5</Size></Contents>"
      + "<CommonPrefixes><Prefix>a+b/sub%2B/</Prefix></CommonPrefixes>"
      + "<NextContinuationToken>next+/=</NextContinuationToken></ListBucketResult>"));
    S3ListObjectsOptions list = new S3ListObjectsOptions().setPrefix("a b/").setDelimiter("/").setMaxKeys(3)
      .setContinuationToken("t+/=").setStartAfter("a b/0");
    client.listObjects("bucket", list).eventually(client::close).onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      Captured c = last.get();
      assertEquals(HttpMethod.GET, c.method);
      assertEquals("/bucket?continuation-token=t%2B%2F%3D&delimiter=%2F&encoding-type=url&list-type=2&max-keys=3"
        + "&prefix=a%20b%2F&start-after=a%20b%2F0", c.uri);
      assertEquals("a b/\u0645\u0644\u0641.txt", result.getObjects().get(0).getKey());
      assertEquals(List.of("a b/sub+/"), result.getCommonPrefixes());
      assertTrue(result.isTruncated());
      assertEquals("next+/=", result.getNextContinuationToken());
      testContext.completeNow();
    })));
  }

  @Test
  void truncatedListWithoutContinuationTokenFails(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>"
      + "<Contents><Key>k</Key><Size>1</Size></Contents></ListBucketResult>"));
    client.listObjects("bucket", null).eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "a read");
      assertEquals("ListObjectsV2 response is truncated but has no continuation token", e.getMessage());
      testContext.completeNow();
    })));
  }

  @Test
  void invalidListResponseIsAClientError(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "<ListBucketResult><EncodingType>url</EncodingType><Contents><Key>%zz</Key>"
      + "</Contents></ListBucketResult>"));
    client.listObjects("bucket", null).eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "a read");
      assertTrue(e.getMessage().startsWith("Invalid ListObjectsV2 response"), e.getMessage());
      assertEquals("/bucket?encoding-type=url&list-type=2", last.get().uri);
      testContext.completeNow();
    })));
  }

  @Test
  void putObjectSendsContentTypeAndMetadataAndReturnsTheEtag(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "").header("ETag", "\"abc123\""));
    S3PutObjectOptions put = new S3PutObjectOptions().setContentType("text/plain; charset=utf-8")
      .setUserMetadata(Map.of("Owner-Id", "42"));
    client.putObject("bucket", "dir/a b.txt", Buffer.buffer("hello"), put).eventually(client::close)
      .onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
        assertEquals("\"abc123\"", etag);
        Captured c = last.get();
        assertEquals(HttpMethod.PUT, c.method);
        assertEquals("/bucket/dir/a%20b.txt", c.uri);
        assertEquals("hello", c.body.toString());
        assertEquals("5", c.headers.get("Content-Length"));
        assertEquals("text/plain; charset=utf-8", c.headers.get("Content-Type"));
        assertEquals("42", c.headers.get("x-amz-meta-owner-id"));
        assertTrue(c.headers.get("Authorization").contains(
          "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-meta-owner-id,"), c.headers.get("Authorization"));
        testContext.completeNow();
      })));
  }

  @Test
  void invalidMetadataFailsWithoutAnyRequest(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    S3PutObjectOptions put = new S3PutObjectOptions().setUserMetadata(Map.of("name", "caf\u00e9"));
    client.putObject("bucket", "key", Buffer.buffer("x"), put).eventually(client::close)
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertInstanceOf(S3ClientException.class, e);
        assertTrue(e.getMessage().startsWith("Invalid value for metadata \"name\""), e.getMessage());
        assertEquals(0, requests.get());
        testContext.completeNow();
      })));
  }

  @Test
  void getObjectOverTheLimitWithContentLengthFailsBeforeReadingTheBody(VertxTestContext testContext) {
    S3ClientOptions options = options(http.actualPort(), false).setMaxBufferedObjectSize(1024);
    S3Client client = S3Client.create(vertx, options);
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[2048])));
    client.getObject("bucket", "big").eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "a read");
      assertEquals("The object is larger than the getObject limit of 1024 bytes (2048 bytes): use getObjectStream, "
        + "or raise S3ClientOptions.maxBufferedObjectSize", e.getMessage());
      testContext.completeNow();
    })));
  }

  @Test
  void getObjectFailsOnTheAnnouncedLengthWithoutWaitingForTheBody(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false).setMaxBufferedObjectSize(1024));
    responder.set(c -> new Stub(200, "").header("Content-Length", "1000000").headersOnly());
    client.getObject("bucket", "big").eventually(client::close).onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertTrue(e.getMessage().startsWith("The object is larger than the getObject limit of 1024 bytes (1000000 bytes)"),
        e.getMessage());
      testContext.completeNow();
    })));
  }

  /**
   * The consumer attaches only once the stub can't write any more: the paused stream has made the
   * client stop reading with data already received and pending. Nothing may be lost.
   */
  @Test
  void streamIsHandedOutPausedSoALateConsumerLosesNothing(VertxTestContext testContext) {
    Promise<Void> backedUp = Promise.promise();
    AtomicInteger chunksWritten = new AtomicInteger();
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "").fillUntilBackpressure(backedUp, chunksWritten));
    client.getObjectStream("bucket", "late").compose(stream -> {
      io.vertx.core.Context streamContext = vertx.getOrCreateContext();
      Promise<java.util.List<Buffer>> collected = Promise.promise();
      backedUp.future().onComplete(ar -> streamContext.runOnContext(x -> {
        if (ar.failed()) {
          collected.fail(ar.cause());
        } else {
          stream.collect(java.util.stream.Collectors.toList()).onComplete(collected);
        }
      }));
      return collected.future();
    }).eventually(client::close).onComplete(testContext.succeeding(chunks -> testContext.verify(() -> {
      Buffer all = Buffer.buffer();
      chunks.forEach(all::appendBuffer);
      Random random = new Random(BACKPRESSURE_SEED);
      Buffer expected = Buffer.buffer();
      for (int i = 0; i < chunksWritten.get(); i++) {
        expected.appendBuffer(backpressureChunk(random));
      }
      assertTrue(chunksWritten.get() > CHUNKS_AFTER_DRAIN, "the stub must have backed up first");
      assertEquals(expected.length(), all.length());
      assertEquals(expected, all);
      testContext.completeNow();
    })));
  }

  /**
   * The stub sends the whole response at once, so the end may reach the client before or after it
   * abandons the download. Either way the limit error wins and the client keeps working. (Whether
   * the connection is closed depends on that order, so it is checked by the next test, where the
   * order is fixed.)
   */
  @Test
  void getObjectOverTheLimitWithoutContentLengthIsAbandonedAtTheLimit(VertxTestContext testContext) {
    S3ClientOptions options = options(http.actualPort(), false).setMaxBufferedObjectSize(10_000);
    S3Client client = S3Client.create(vertx, options);
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[64 * 1024])).chunked());
    client.getObject("bucket", "big")
      .transform(ar -> {
        testContext.verify(() -> {
          assertTrue(ar.failed());
          assertEquals("The object is larger than the getObject limit of 10000 bytes: use getObjectStream, "
            + "or raise S3ClientOptions.maxBufferedObjectSize", ar.cause().getMessage());
        });
        responder.set(c -> new Stub(200, "small"));
        return client.getObject("bucket", "small");
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(body -> testContext.verify(() -> {
        assertEquals("small", body.toString());
        testContext.completeNow();
      })));
  }

  /**
   * The stub sends more than the limit and withholds the end until the client closes the
   * connection, so the client always abandons the download while it is in flight.
   */
  @Test
  void getObjectOverTheLimitWithTheEndWithheldClosesTheConnection(VertxTestContext testContext) {
    S3ClientOptions options = options(http.actualPort(), false).setMaxBufferedObjectSize(10_000);
    S3Client client = S3Client.create(vertx, options);
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[64 * 1024])).chunked().withholdEnd());
    client.getObject("bucket", "big")
      .transform(ar -> {
        testContext.verify(() -> {
          assertTrue(ar.failed());
          assertEquals("The object is larger than the getObject limit of 10000 bytes: use getObjectStream, "
            + "or raise S3ClientOptions.maxBufferedObjectSize", ar.cause().getMessage());
        });
        responder.set(c -> new Stub(200, "small"));
        // the abandoned download's connection is closed (the end never comes otherwise), and the
        // client still works
        return connectionClosed().compose(v -> client.getObject("bucket", "small"));
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(body -> testContext.verify(() -> {
        assertEquals("small", body.toString());
        testContext.completeNow();
      })));
  }

  @Test
  void getObjectAtTheLimitSucceeds(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false).setMaxBufferedObjectSize(1024));
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[1024])).chunked());
    client.getObject("bucket", "exact").eventually(client::close).onComplete(testContext.succeeding(body -> testContext.verify(() -> {
      assertEquals(1024, body.length());
      testContext.completeNow();
    })));
  }

  @Test
  void xmlResultsOverTheInternalLimitFail(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[Transport.MAX_BUFFERED_RESPONSE_SIZE + 1])));
    expectFailure(testContext, e -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "a read");
      assertEquals("The response body exceeds the limit of 4194304 bytes (Content-Length 4194305)", e.getMessage());
    });
  }

  /** The result of a write over the limit can't be read: the write may have been applied. */
  @Test
  void aWriteWhoseResultIsOverTheLimitLeavesTheOutcomeUnknown(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[Transport.MAX_BUFFERED_RESPONSE_SIZE + 1])));
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    client.copyObject("bucket", "source", "bucket", "key").eventually(client::close)
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertTrue(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), e::toString);
        assertTrue(e.getMessage().startsWith("The response body exceeds the limit"), e.getMessage());
        testContext.completeNow();
      })));
  }

  @Test
  void errorBodiesOverTheInternalLimitAreTruncated(VertxTestContext testContext) {
    byte[] huge = new byte[Transport.MAX_BUFFERED_RESPONSE_SIZE + 100_000];
    java.util.Arrays.fill(huge, (byte) 'x');
    // the end is withheld, so the only way the exchange finishes is the client closing the connection
    responder.set(c -> new Stub(500, Buffer.buffer(huge)).chunked().withholdEnd());
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    client.listBuckets()
      .transform(ar -> {
        testContext.verify(() -> {
          S3ServiceException service = assertInstanceOf(S3ServiceException.class, ar.cause());
          assertEquals(500, service.getStatusCode());
          assertNull(service.getErrorCode());
          assertTrue(service.getMessage().length() < 1000, "only an excerpt is kept: " + service.getMessage().length());
        });
        return connectionClosed(); // the rest of the body is not read: the connection is closed
      })
      .eventually(client::close)
      .onComplete(testContext.succeedingThenComplete());
  }

  @Test
  void headObjectReadsMetadataAndIgnoresTheContentLengthOfHeadResponses(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "")
      .header("Content-Length", "10737418240") // 10 GiB object: far over every buffering limit
      .header("Content-Type", "video/mp4")
      .header("ETag", "\"e\"")
      .header("Last-Modified", "Fri, 20 Nov 2026 10:15:30 GMT")
      .header("X-Amz-Meta-Camera", "front"));
    client.headObject("bucket", "movie.mp4").eventually(client::close).onComplete(testContext.succeeding(m -> testContext.verify(() -> {
      assertEquals(HttpMethod.HEAD, last.get().method);
      assertEquals(10737418240L, m.getContentLength());
      assertEquals("video/mp4", m.getContentType());
      assertEquals("\"e\"", m.getEtag());
      assertEquals(java.time.Instant.parse("2026-11-20T10:15:30Z"), m.getLastModified());
      assertEquals(Map.of("camera", "front"), m.getUserMetadata());
      testContext.completeNow();
    })));
  }

  @Test
  void getObjectStreamErrorFailsBeforeAnyBody(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(404, "<Error><Code>NoSuchKey</Code><Message>gone</Message></Error>"));
    client.getObjectStream("bucket", "missing").eventually(client::close)
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertEquals("NoSuchKey", assertInstanceOf(S3ServiceException.class, e).getErrorCode());
        testContext.completeNow();
      })));
  }

  @Test
  void getObjectStreamSendsTheRangeAndReportsItsLength(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(206, "234").header("Content-Range", "bytes 2-4/10"));
    client.getObjectStream("bucket", "digits", "bytes=2-4")
      .compose(stream -> {
        testContext.verify(() -> assertEquals(3, stream.metadata().getContentLength()));
        return stream.collect(java.util.stream.Collectors.toList());
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(chunks -> testContext.verify(() -> {
        assertEquals("bytes=2-4", last.get().headers.get("Range"));
        assertTrue(last.get().headers.get("Authorization").contains(";range;"), last.get().headers.get("Authorization"));
        assertEquals("234", chunks.stream().map(Buffer::toString).collect(java.util.stream.Collectors.joining()));
        testContext.completeNow();
      })));
  }

  @Test
  void malformedRangeFailsWithoutAnyRequest(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    client.getObjectStream("bucket", "key", "0-99").eventually(client::close)
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertInstanceOf(S3ClientException.class, e);
        assertTrue(e.getMessage().startsWith("Invalid range \"0-99\""), e.getMessage());
        assertEquals(0, requests.get());
        testContext.completeNow();
      })));
  }

  // --- range metadata and the checks of a 206 ----------------------------------------------------

  /** The object of the range tests: 10 bytes. */
  private static final String DIGITS = "0123456789";

  /**
   * The range, as sent, the Content-Range of the 206, its first and last byte, and the object's
   * size.
   */
  static Stream<Arguments> rangeForms() {
    return Stream.of(
      Arguments.of("bytes=2-4", "bytes=2-4", "bytes 2-4/10", 2L, 4L, 10L),
      Arguments.of("bytes=5-99", "bytes=5-99", "bytes 5-9/10", 5L, 9L, 10L),
      Arguments.of("bytes=7-", "bytes=7-", "bytes 7-9/10", 7L, 9L, 10L),
      Arguments.of("bytes=-3", "bytes=-3", "bytes 7-9/10", 7L, 9L, 10L),
      Arguments.of("bytes=-30", "bytes=-30", "bytes 0-9/10", 0L, 9L, 10L),
      Arguments.of("Bytes=2-4", "bytes=2-4", "bytes 2-4/10", 2L, 4L, 10L),
      Arguments.of("BYTES=-3", "bytes=-3", "Bytes 7-9/10", 7L, 9L, 10L),
      Arguments.of("bytes=2-4", "bytes=2-4", "bytes 2-4/*", 2L, 4L, -1L),
      Arguments.of("bytes=5-99", "bytes=5-99", "bytes 5-9/*", 5L, 9L, -1L),
      Arguments.of("bytes=7-", "bytes=7-", "bytes 7-9/*", 7L, 9L, -1L),
      Arguments.of("bytes=-3", "bytes=-3", "bytes 7-9/*", 7L, 9L, -1L),
      Arguments.of("bytes=-30", "bytes=-30", "bytes 0-9/*", 0L, 9L, -1L));
  }

  /**
   * Every range form, its end clamped to the object or not, and the object's size given or not
   * ({@code /*}): the range is sent with its unit in lowercase, and the metadata gives the range
   * the 206 carries before the body is read.
   */
  @ParameterizedTest
  @MethodSource("rangeForms")
  void aRangedStreamReportsTheRangeOfThe206(String range, String sent, String contentRange, long rangeStart,
                                           long rangeEnd, long objectSize, VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    String body = DIGITS.substring((int) rangeStart, (int) rangeEnd + 1);
    responder.set(c -> new Stub(206, body).header("Content-Range", contentRange).header("Accept-Ranges", "bytes"));
    client.getObjectStream("bucket", "digits", range)
      .compose(stream -> {
        testContext.verify(() -> {
          S3ObjectMetadata metadata = stream.metadata();
          assertEquals(206, metadata.getStatusCode());
          assertEquals(rangeStart, metadata.getRangeStart());
          assertEquals(rangeEnd, metadata.getRangeEnd());
          assertEquals(objectSize, metadata.getObjectSize());
          assertEquals(body.length(), metadata.getContentLength());
          assertEquals("bytes", metadata.getAcceptRanges());
        });
        return text(stream);
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(text -> testContext.verify(() -> {
        assertEquals(sent, last.get().headers.get("Range"));
        assertEquals(body, text);
        testContext.completeNow();
      })));
  }

  /** A server may answer a range with the whole object (RFC 9110): it is passed on as such. */
  @Test
  void a200ToARangeIsPassedOnWithTheWholeObject(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, DIGITS).header("Accept-Ranges", "none"));
    client.getObjectStream("bucket", "digits", "bytes=2-4")
      .compose(stream -> {
        testContext.verify(() -> assertWholeObject(stream.metadata(), 10, "none"));
        return text(stream);
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(text -> testContext.verify(() -> {
        assertEquals("bytes=2-4", last.get().headers.get("Range"));
        assertEquals(DIGITS, text);
        testContext.completeNow();
      })));
  }

  @Test
  void aWholeObjectReportsItsSize(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, DIGITS).header("Accept-Ranges", "bytes"));
    client.getObjectStream("bucket", "digits")
      .compose(stream -> {
        testContext.verify(() -> assertWholeObject(stream.metadata(), 10, "bytes"));
        return text(stream);
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(text -> testContext.verify(() -> {
        assertNull(last.get().headers.get("Range"));
        assertEquals(DIGITS, text);
        testContext.completeNow();
      })));
  }

  /** Without a Content-Length (a chunked body), the object's size is unknown. */
  @Test
  void aWholeObjectWithoutContentLengthHasAnUnknownSize(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, Buffer.buffer(DIGITS)).chunked());
    client.getObjectStream("bucket", "digits")
      .compose(stream -> {
        testContext.verify(() -> assertWholeObject(stream.metadata(), -1, null));
        return text(stream);
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(text -> testContext.verify(() -> {
        assertEquals(DIGITS, text);
        testContext.completeNow();
      })));
  }

  private static void assertWholeObject(S3ObjectMetadata metadata, long size, String acceptRanges) {
    assertEquals(200, metadata.getStatusCode());
    assertEquals(-1, metadata.getRangeStart());
    assertEquals(-1, metadata.getRangeEnd());
    assertEquals(size, metadata.getObjectSize());
    assertEquals(size, metadata.getContentLength());
    assertEquals(acceptRanges, metadata.getAcceptRanges());
  }

  /** A range outside the object: the 416 stays an S3ServiceException, with its status and code. */
  @Test
  void aRangeOutsideTheObjectFailsWithInvalidRange(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(416, "<Error><Code>InvalidRange</Code><Message>The requested range is not satisfiable"
      + "</Message><ActualObjectSize>10</ActualObjectSize><RangeRequested>bytes=20-</RangeRequested></Error>"));
    client.getObjectStream("bucket", "digits", "bytes=20-").eventually(client::close)
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ServiceException service = assertInstanceOf(S3ServiceException.class, e);
        assertEquals(416, service.getStatusCode());
        assertEquals("InvalidRange", service.getErrorCode());
        assertEquals(Map.of("ActualObjectSize", "10", "RangeRequested", "bytes=20-"), service.getDetails());
        testContext.completeNow();
      })));
  }

  /**
   * The Content-Range and body of a 206 to bytes=2-4, whether it is chunked, and why it is
   * rejected.
   */
  static Stream<Arguments> rejected206s() {
    return Stream.of(
      Arguments.of("bytes 2--4/10", "234", false,
        "Content-Range \"bytes 2--4/10\" is not bytes first-last/size or bytes first-last/*"),
      Arguments.of("bytes\t2-4/10", "234", false,
        "Content-Range \"bytes?2-4/10\" is not bytes first-last/size or bytes first-last/*"),
      Arguments.of("bytes */10", "234", false,
        "Content-Range \"bytes */10\" is not bytes first-last/size or bytes first-last/*"),
      Arguments.of("bytes 2-10/10", "23456789", false,
        "Content-Range \"bytes 2-10/10\": the last byte is past the end of the object"),
      Arguments.of("bytes 2-4/10", "23", false, "Content-Length 2 doesn't match the 3 bytes of Content-Range \"bytes 2-4/10\""),
      Arguments.of("bytes 2-4/10", "234", true, "no Content-Length for the 3 bytes of Content-Range \"bytes 2-4/10\""),
      Arguments.of("bytes 1-3/10", "123", false, "Content-Range \"bytes 1-3/10\" should be \"bytes 2-4/10\""),
      Arguments.of("bytes 2-5/*", "2345", false, "Content-Range \"bytes 2-5/*\" should end at byte 4 at the latest"));
  }

  /**
   * A 206 that fails a check fails the read with an S3ClientException whose outcome is known, and
   * its connection is released. The stub sends the whole response at once, so the client rejects
   * it while it arrives or after it has ended, depending on timing: with a pool of one connection,
   * the next read gets a connection either way.
   */
  @ParameterizedTest
  @MethodSource("rejected206s")
  void aRejected206FailsTheReadAndReleasesItsConnection(String contentRange, String body, boolean chunked,
                                                       String reason, VertxTestContext testContext) {
    S3ClientOptions options = options(http.actualPort(), false);
    options.getPoolOptions().setHttp1MaxSize(1);
    S3Client client = S3Client.create(vertx, options);
    responder.set(c -> (chunked ? new Stub(206, Buffer.buffer(body)).chunked() : new Stub(206, body))
      .header("Content-Range", contentRange));
    client.getObjectStream("bucket", "digits", "bytes=2-4")
      .transform(ar -> {
        testContext.verify(() -> {
          assertTrue(ar.failed(), "the 206 was accepted");
          assertFalse(assertInstanceOf(S3ClientException.class, ar.cause()).isOutcomeUnknown(), "a read");
          assertEquals("Invalid 206 response to the range \"bytes=2-4\": " + reason, ar.cause().getMessage());
        });
        responder.set(c -> new Stub(200, "small"));
        return client.getObject("bucket", "small");
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(small -> testContext.verify(() -> {
        assertEquals("small", small.toString());
        testContext.completeNow();
      })));
  }

  /**
   * The stub withholds the end of the body, so the client always rejects the 206 while it arrives:
   * the connection is closed, and the client keeps working. Silo answers a suffix range on an
   * empty object with this Content-Range.
   */
  @Test
  void aRejected206StillArrivingClosesItsConnection(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(206, Buffer.buffer("x")).chunked().withholdEnd().header("Content-Range", "bytes 0--1/0"));
    client.getObjectStream("bucket", "empty", "bytes=-1")
      .transform(ar -> {
        testContext.verify(() -> {
          assertTrue(ar.failed(), "the 206 was accepted");
          assertEquals("Invalid 206 response to the range \"bytes=-1\": Content-Range \"bytes 0--1/0\" is not "
            + "bytes first-last/size or bytes first-last/*", ar.cause().getMessage());
        });
        responder.set(c -> new Stub(200, "small"));
        return connectionClosed().compose(v -> client.getObject("bucket", "small"));
      })
      .eventually(client::close)
      .onComplete(testContext.succeeding(small -> testContext.verify(() -> {
        assertEquals("small", small.toString());
        testContext.completeNow();
      })));
  }

  /** S3 sends a 206 only for a range: one to a read without a range isn't the whole object. */
  @Test
  void a206ToAReadWithoutARangeIsRejected(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(206, "234").header("Content-Range", "bytes 2-4/10"));
    client.getObjectStream("bucket", "digits")
      .transform(ar -> {
        testContext.verify(() -> {
          assertTrue(ar.failed(), "the stream's 206 was accepted");
          assertFalse(assertInstanceOf(S3ClientException.class, ar.cause()).isOutcomeUnknown(), "a read");
          assertEquals("Invalid 206 response: the request has no range", ar.cause().getMessage());
          assertNull(last.get().headers.get("Range"));
        });
        return client.getObject("bucket", "digits");
      })
      .eventually(client::close)
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "a read");
        assertEquals("Invalid 206 response: the request has no range", e.getMessage());
        assertNull(last.get().headers.get("Range"));
        testContext.completeNow();
      })));
  }

  /** A rejection's message keeps only printable US-ASCII: anything else becomes {@code ?}. */
  @Test
  void aRejectionShowsOnlyPrintableAscii() {
    assertEquals("bytes ?-?/10 caf?", Transport.printable("bytes \t-\u0001/10 caf\u00e9"));
  }

  /** A rejected response is abandoned before any handler is attached: nothing is logged. */
  @Test
  void rejectingAResponseLogsNothing(VertxTestContext testContext) {
    responder.set(c -> new Stub(206, "").header("Content-Length", "1000000").headersOnly());
    Transport transport = transport(options(http.actualPort(), false));
    expectNothingLogged(testContext, (caller, response) -> {
        Future<Void> rejected = transport.reject(caller, response, "rejected");
        return transport.close().transform(closed -> rejected);
      },
      outcome -> {
        assertFalse(assertInstanceOf(S3ClientException.class, outcome.cause()).isOutcomeUnknown(), "a read");
        assertEquals("rejected", outcome.cause().getMessage());
      });
  }

  @Test
  void headObjectSetsOnlyAcceptRangesOfTheRangeMetadata(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "").header("Content-Length", "10").header("Accept-Ranges", "bytes"));
    client.headObject("bucket", "digits").eventually(client::close).onComplete(testContext.succeeding(m -> testContext.verify(() -> {
      assertEquals("bytes", m.getAcceptRanges());
      assertEquals(10, m.getContentLength());
      assertEquals(-1, m.getStatusCode());
      assertEquals(-1, m.getRangeStart());
      assertEquals(-1, m.getRangeEnd());
      assertEquals(-1, m.getObjectSize());
      testContext.completeNow();
    })));
  }

  /** Reads {@code stream} to its end, as text. */
  private static Future<String> text(S3ObjectStream stream) {
    return stream.collect(Collector.of(Buffer::buffer, Buffer::appendBuffer, Buffer::appendBuffer)).map(Buffer::toString);
  }

  /**
   * One pooled connection and room for one waiter. While the stream holds the connection, of two
   * more requests one has to wait and the other is rejected at once: that rejection proves the
   * connection is held, and only then is the stream cancelled. The waiting request must then get
   * the released connection; the stub records that it arrived after the cancel. A request that
   * succeeds before the cancel fails the test at once. The final check runs after every task
   * already queued on the stream's context, including the cancellation failure.
   */
  @Test
  void cancelReleasesThePooledConnection(VertxTestContext testContext) {
    S3ClientOptions options = options(http.actualPort(), false);
    options.getPoolOptions().setHttp1MaxSize(1).setMaxWaitQueueSize(1);
    S3Client client = S3Client.create(vertx, options);
    java.util.concurrent.atomic.AtomicBoolean cancelIssued = new java.util.concurrent.atomic.AtomicBoolean();
    AtomicReference<Boolean> waiterAfterCancel = new AtomicReference<>();
    responder.set(c -> {
      if (c.uri.endsWith("/big")) {
        return new Stub(200, Buffer.buffer(new byte[8 * 1024 * 1024]));
      }
      waiterAfterCancel.set(cancelIssued.get());
      return new Stub(200, LIST_BUCKETS);
    });
    List<Throwable> errors = new java.util.concurrent.CopyOnWriteArrayList<>();
    AtomicInteger ends = new AtomicInteger();
    List<Throwable> rejections = new java.util.concurrent.CopyOnWriteArrayList<>();
    client.getObjectStream("bucket", "big").compose(stream -> {
      stream.exceptionHandler(errors::add).endHandler(v -> ends.incrementAndGet());
      Promise<Void> oneRejected = Promise.promise();
      Promise<Void> waiterServed = Promise.promise();
      for (int i = 0; i < 2; i++) {
        client.listBuckets().onComplete(ar -> {
          if (ar.failed()) {
            rejections.add(ar.cause());
            oneRejected.tryComplete();
          } else if (!cancelIssued.get()) {
            testContext.failNow(new AssertionError("a request succeeded while the stream held the only connection"));
          } else {
            waiterServed.tryComplete();
          }
        });
      }
      return oneRejected.future()
        .compose(v -> {
          cancelIssued.set(true);
          return stream.cancel();
        })
        .compose(v -> waiterServed.future());
    }).compose(v -> afterQueuedTasks()).eventually(client::close).onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      assertEquals(1, rejections.size(), rejections.toString());
      assertInstanceOf(io.vertx.core.http.ConnectionPoolTooBusyException.class, rejections.get(0).getCause(),
        rejections.get(0).toString());
      assertEquals(Boolean.TRUE, waiterAfterCancel.get(), "the waiting request was sent before the cancel");
      assertEquals(1, errors.size(), errors.toString());
      assertEquals("The object stream was cancelled", errors.get(0).getMessage());
      assertFalse(assertInstanceOf(S3ClientException.class, errors.get(0)).isOutcomeUnknown(), "a read");
      assertEquals(0, ends.get());
      testContext.completeNow();
    })));
  }

  /**
   * {@code cancel()} never delivers the cancellation from inside itself, on any caller kind,
   * whether the stream is cancelled paused, right after its head, or from its data handler: the
   * exception handler runs once, on the stream's context, after {@code cancel()} has returned. On
   * an event loop, Vert.x reports the reset that the cancel causes inside {@code cancel()}, and
   * the stream ignores it. The client has one pooled connection, and the calls are counted after a
   * second request on it: the cancelled connection is closed by then, so every event the cancel
   * caused has been delivered.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cancelDeliversTheCancellationAfterItReturnsOnAnEventLoop(boolean fromTheDataHandler,
                                                                VertxTestContext testContext) {
    cancelDeliversTheCancellationAfterItReturns(ThreadingModel.EVENT_LOOP, fromTheDataHandler, testContext);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cancelDeliversTheCancellationAfterItReturnsOnAWorker(boolean fromTheDataHandler,
                                                            VertxTestContext testContext) {
    cancelDeliversTheCancellationAfterItReturns(ThreadingModel.WORKER, fromTheDataHandler, testContext);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Tag("virtual-threads")
  void cancelDeliversTheCancellationAfterItReturnsOnAVirtualThread(boolean fromTheDataHandler,
                                                                   VertxTestContext testContext) {
    cancelDeliversTheCancellationAfterItReturns(ThreadingModel.VIRTUAL_THREAD, fromTheDataHandler, testContext);
  }

  private void cancelDeliversTheCancellationAfterItReturns(ThreadingModel threadingModel, boolean fromTheDataHandler,
                                                           VertxTestContext testContext) {
    responder.set(c -> c.uri.endsWith("/never-ends")
      ? new Stub(200, Buffer.buffer(new byte[64 * 1024])).chunked().withholdEnd()
      : new Stub(200, LIST_BUCKETS));
    S3ClientOptions options = options(http.actualPort(), false);
    options.getPoolOptions().setHttp1MaxSize(1);
    AtomicBoolean inCancel = new AtomicBoolean();
    List<String> calls = new CopyOnWriteArrayList<>();
    List<Throwable> failures = new CopyOnWriteArrayList<>();
    AtomicInteger ends = new AtomicInteger();
    Promise<Void> done = Promise.promise();
    vertx.deployVerticle(new VerticleBase() {
      @Override
      public Future<?> start() throws Exception {
        S3Client client = S3Client.create(vertx, options);
        client.getObjectStream("bucket", "never-ends")
          .compose(stream -> {
            Promise<Void> delivered = Promise.promise();
            Promise<Void> cancelled = Promise.promise();
            stream.endHandler(v -> ends.incrementAndGet());
            stream.exceptionHandler(failure -> {
              calls.add((inCancel.get() ? "inside cancel()" : "after cancel() returned")
                + (Vertx.currentContext() == context ? "" : ", on another context"));
              failures.add(failure);
              delivered.tryComplete();
            });
            Runnable cancel = () -> {
              inCancel.set(true);
              try {
                stream.cancel().onComplete(cancelled);
              } finally {
                inCancel.set(false);
              }
            };
            if (fromTheDataHandler) {
              AtomicBoolean cancelling = new AtomicBoolean();
              stream.handler(chunk -> {
                if (!cancelling.getAndSet(true)) {
                  cancel.run();
                }
              });
              stream.resume();
            } else {
              cancel.run(); // paused, as handed out
            }
            return Future.all(delivered.future(), cancelled.future());
          })
          // on the only pooled connection, so once the cancelled one is closed
          .compose(both -> client.listBuckets())
          .eventually(client::close)
          .<Void>mapEmpty()
          .onComplete(done);
        return super.start();
      }
    }, new DeploymentOptions().setThreadingModel(threadingModel))
      .compose(id -> done.future().eventually(() -> vertx.undeploy(id)))
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertEquals(List.of("after cancel() returned"), calls, "the exception handler's calls");
        S3ClientException cancellation = assertInstanceOf(S3ClientException.class, failures.get(0));
        assertEquals("The object stream was cancelled", cancellation.getMessage());
        assertFalse(cancellation.isOutcomeUnknown(), "a read");
        assertEquals(0, ends.get(), "end events");
        testContext.completeNow();
      })));
  }

  /**
   * The manual's pattern for serving an object as an HTTP response: when the HTTP client goes
   * away, the response's close handler cancels the stream, which closes the S3 connection and fails
   * {@code send}. The stub sends part of the object and then nothing more, so {@code send} alone
   * would never notice the disconnect (it only fails when a write fails): without the cancel, the
   * S3 connection would stay open and the test would never finish.
   */
  @Test
  void sendingToAnHttpResponseCancelsTheStreamWhenTheClientDisconnects(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[64 * 1024])).chunked().withholdEnd());
    Promise<Void> sendFailed = Promise.promise();
    io.vertx.core.net.NetClient browser = vertx.createNetClient();
    vertx.createHttpServer()
      .requestHandler(request -> client.getObjectStream("bucket", "video").onSuccess(stream -> {
        HttpServerResponse response = request.response();
        response.closeHandler(v -> stream.cancel());
        response.send(stream).onFailure(err -> {
          sendFailed.tryComplete();
          stream.cancel();
        });
      }))
      .listen(0, "localhost")
      .compose(app -> browser.connect(app.actualPort(), "localhost")
        .compose(socket -> {
          // the HTTP client reads the first bytes of the response, then disconnects
          socket.handler(data -> socket.close());
          return socket.write("GET /video HTTP/1.1\r\nHost: localhost\r\n\r\n");
        })
        .compose(v -> sendFailed.future())
        .compose(v -> connectionClosed())
        .eventually(app::close))
      .eventually(browser::close)
      .eventually(client::close)
      .onComplete(testContext.succeedingThenComplete());
  }

  @Test
  void cancelAfterTheEndIsANoOp(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "tiny"));
    List<Throwable> errors = new java.util.concurrent.CopyOnWriteArrayList<>();
    client.getObjectStream("bucket", "tiny").compose(stream -> {
      stream.exceptionHandler(errors::add);
      return stream.collect(java.util.stream.Collectors.toList()).compose(chunks -> stream.cancel());
    }).eventually(client::close).onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      assertTrue(errors.isEmpty(), errors.toString());
      testContext.completeNow();
    })));
  }

  /**
   * A consumer started once an object stream is over fails at once instead of waiting for an event
   * that never comes: after the end, with "The object stream has already ended"; after a
   * cancellation already delivered to an exception handler, with the cancellation. That holds for
   * {@code collect}, {@code pipeTo} and a pipe's {@code to}, whose Futures have already failed, and
   * for a blocking stream, read on a plain thread.
   */
  @Test
  void aConsumerStartedOnceTheStreamIsOverFailsAtOnce(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    responder.set(c -> new Stub(200, "tiny"));
    List<Throwable> reported = new java.util.concurrent.CopyOnWriteArrayList<>();
    Promise<Void> cancellationReported = Promise.promise();
    client.getObjectStream("bucket", "ended")
      .compose(ended -> ended.collect(java.util.stream.Collectors.counting()).map(ended))
      .compose(ended -> client.getObjectStream("bucket", "cancelled").compose(cancelled -> {
        cancelled.exceptionHandler(e -> {
          reported.add(e);
          cancellationReported.tryComplete();
        });
        return cancelled.cancel().compose(v -> cancellationReported.future())
          .map(v -> java.util.Arrays.asList(ended, cancelled));
      }))
      .eventually(client::close)
      .onComplete(testContext.succeeding(streams -> testContext.verify(() -> {
        assertEquals(1, reported.size(), "the cancellation was delivered");
        assertOverForEveryConsumer(streams.get(0), "The object stream has already ended");
        assertOverForEveryConsumer(streams.get(1), "The object stream was cancelled");
        testContext.completeNow();
      })));
  }

  private static void assertOverForEveryConsumer(S3ObjectStream stream, String failure) throws Exception {
    List<Future<?>> consumers = java.util.Arrays.asList(
      stream.collect(java.util.stream.Collectors.counting()),
      stream.pipeTo(new Discard()),
      stream.pipe().to(new Discard()));
    for (Future<?> consumer : consumers) {
      assertTrue(consumer.isComplete(), "failed at once");
      S3ClientException cause = assertInstanceOf(S3ClientException.class, consumer.cause());
      assertEquals(failure, cause.getMessage());
      assertFalse(cause.isOutcomeUnknown(), "a read");
    }
    java.util.concurrent.FutureTask<Throwable> read = new java.util.concurrent.FutureTask<>(() -> {
      try {
        stream.blockingStream().count();
        return null;
      } catch (RuntimeException e) {
        return e;
      }
    });
    Thread reader = new Thread(read, "blocking-reader");
    reader.setDaemon(true);
    reader.start();
    // The timeout only turns a hang into a failure
    S3ClientException blocking = assertInstanceOf(S3ClientException.class, read.get(10, TimeUnit.SECONDS));
    assertEquals(failure, blocking.getMessage());
  }

  /** A destination that takes everything. */
  private static final class Discard implements io.vertx.core.streams.WriteStream<Buffer> {
    @Override
    public io.vertx.core.streams.WriteStream<Buffer> exceptionHandler(io.vertx.core.Handler<Throwable> handler) {
      return this;
    }

    @Override
    public Future<Void> write(Buffer data) {
      return Future.succeededFuture();
    }

    @Override
    public Future<Void> end() {
      return Future.succeededFuture();
    }

    @Override
    public io.vertx.core.streams.WriteStream<Buffer> setWriteQueueMaxSize(int maxSize) {
      return this;
    }

    @Override
    public boolean writeQueueFull() {
      return false;
    }

    @Override
    public io.vertx.core.streams.WriteStream<Buffer> drainHandler(io.vertx.core.Handler<Void> handler) {
      return this;
    }
  }

  /**
   * A blocking stream reads an object stream as {@code getObjectStream} hands it out, paused, to
   * its end, as Vert.x's own blocking stream wouldn't (see the control below):
   * {@code blockingStream()} resumes the stream, as {@code collect} does (owner decision,
   * 2026-12-14). Vert.x allows a blocking stream only on a non-Vert.x thread and on a Vert.x
   * virtual thread, the two callers here: on an event loop or a worker, its iterator throws
   * {@code IllegalStateException} when it has to wait. The object, 256 KiB, comes in at least 32
   * chunks, of at most 8 KiB each (Vert.x's default).
   */
  @Test
  void aBlockingStreamReadsAnObjectStreamAsHandedOutOnANonVertxThread(VertxTestContext testContext) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    Buffer object = blockingStreamObject();
    responder.set(c -> new Stub(200, object));
    Promise<Buffer> read = Promise.promise();
    Thread caller = new Thread(() -> {
      try {
        // The timeout only turns a hang into a failure
        S3ObjectStream stream = client.getObjectStream("bucket", "object").await(10, TimeUnit.SECONDS);
        read.complete(readToTheEnd(stream.blockingStream()));
      } catch (Throwable e) {
        read.fail(e);
      }
    }, "non-vertx-caller");
    caller.setDaemon(true);
    caller.start();
    read.future().eventually(client::close).onComplete(testContext.succeeding(all -> testContext.verify(() -> {
      assertEquals(object, all);
      testContext.completeNow();
    })));
  }

  @Test
  @Tag("virtual-threads")
  void aBlockingStreamReadsAnObjectStreamAsHandedOutOnAVirtualThread(VertxTestContext testContext) {
    S3ClientOptions options = options(http.actualPort(), false);
    Buffer object = blockingStreamObject();
    responder.set(c -> new Stub(200, object));
    AtomicReference<Buffer> read = new AtomicReference<>();
    List<String> contexts = new CopyOnWriteArrayList<>();
    vertx.deployVerticle(new VerticleBase() {
      @Override
      public Future<?> start() throws Exception {
        S3Client client = S3Client.create(vertx, options);
        try {
          read.set(readToTheEnd(client.getObjectStream("bucket", "object").await().blockingStream()));
          if (Vertx.currentContext() != context) {
            contexts.add("another context once read");
          }
        } finally {
          client.close().await();
        }
        return super.start();
      }
    }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD))
      .compose(id -> vertx.undeploy(id))
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertEquals(object, read.get());
        assertEquals(List.of(), contexts, "the reader stays on its verticle's context");
        testContext.completeNow();
      })));
  }

  /**
   * The control for the two tests above: Vert.x's own blocking stream ({@code ReadStream}'s
   * default {@code blockingStream()}, here over a wrapper that leaves it as it is) resumes only a
   * stream it has paused itself, so over an object stream as {@code getObjectStream} hands it out,
   * it waits. Its reader, a plain thread, waits in Vert.x's iterator, which has set the stream's
   * handlers but has neither resumed the stream nor fetched from it, so nothing can wake it; only
   * once the test resumes the stream does the reader get the whole object. The test waits for the
   * reader to wait there, an event, never for a time. It names Vert.x's iterator
   * ({@code ReadStreamIterator.awaitProgress} in Vert.x 5.2.5): if Vert.x renamed it, or started
   * resuming the stream, the control would fail, and the override would need a second look.
   */
  @Test
  void vertxsOwnBlockingStreamWaitsUntilAPausedObjectStreamIsResumed() throws Exception {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    Buffer object = blockingStreamObject();
    responder.set(c -> new Stub(200, object));
    try {
      // The timeouts only turn a hang into a failure
      S3ObjectStream stream = client.getObjectStream("bucket", "object").await(10, TimeUnit.SECONDS);
      List<String> asked = new CopyOnWriteArrayList<>();
      io.vertx.core.streams.ReadStream<Buffer> asVertxSeesIt = new WithVertxsBlockingStream(stream, asked);
      Promise<Buffer> read = Promise.promise();
      Thread reader = new Thread(() -> {
        try {
          read.complete(readToTheEnd(asVertxSeesIt.blockingStream()));
        } catch (Throwable e) {
          read.fail(e);
        }
      }, "blocking-reader");
      reader.setDaemon(true);
      reader.start();
      awaitWaitingInVertxsIterator(reader);
      assertEquals(List.of(), asked, "Vert.x's iterator neither resumed the stream nor fetched from it");
      assertFalse(read.future().isComplete(), "nothing read");
      stream.resume();
      assertEquals(object, read.future().await(10, TimeUnit.SECONDS));
    } finally {
      client.close().await(10, TimeUnit.SECONDS);
    }
  }

  /** 256 KiB of random bytes, fixed by the seed. */
  private static Buffer blockingStreamObject() {
    byte[] bytes = new byte[256 * 1024];
    new Random(14).nextBytes(bytes);
    return Buffer.buffer(bytes);
  }

  private static Buffer readToTheEnd(Stream<Buffer> blocking) {
    Buffer all = Buffer.buffer();
    blocking.forEach(all::appendBuffer);
    return all;
  }

  /**
   * Waits until {@code reader} waits in Vert.x's blocking iterator, which it leaves only once the
   * stream emits; the deadline only turns a hang into a failure.
   */
  private static void awaitWaitingInVertxsIterator(Thread reader) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!waitingInVertxsIterator(reader)) {
      assertTrue(reader.isAlive(), "the reader ended without waiting in Vert.x's iterator");
      assertTrue(System.nanoTime() < deadline, "the reader never waited in Vert.x's iterator");
      Thread.sleep(1);
    }
  }

  /**
   * Whether {@code reader} is inside Vert.x's wait for the stream to emit and parked: once inside,
   * it stays there until the stream emits.
   */
  private static boolean waitingInVertxsIterator(Thread reader) {
    boolean inside = false;
    for (StackTraceElement frame : reader.getStackTrace()) {
      inside |= frame.getClassName().equals("io.vertx.core.internal.streams.ReadStreamIterator")
        && frame.getMethodName().equals("awaitProgress");
    }
    return inside && reader.getState() == Thread.State.WAITING;
  }

  /**
   * An object stream seen as a plain {@code ReadStream}, so its {@code blockingStream()} is
   * Vert.x's own; records every {@code resume} and {@code fetch} it is asked for.
   */
  private static final class WithVertxsBlockingStream implements io.vertx.core.streams.ReadStream<Buffer> {
    private final S3ObjectStream stream;
    private final List<String> asked;

    WithVertxsBlockingStream(S3ObjectStream stream, List<String> asked) {
      this.stream = stream;
      this.asked = asked;
    }

    @Override
    public io.vertx.core.streams.ReadStream<Buffer> exceptionHandler(io.vertx.core.Handler<Throwable> handler) {
      stream.exceptionHandler(handler);
      return this;
    }

    @Override
    public io.vertx.core.streams.ReadStream<Buffer> handler(io.vertx.core.Handler<Buffer> handler) {
      stream.handler(handler);
      return this;
    }

    @Override
    public io.vertx.core.streams.ReadStream<Buffer> pause() {
      stream.pause();
      return this;
    }

    @Override
    public io.vertx.core.streams.ReadStream<Buffer> resume() {
      asked.add("resume");
      stream.resume();
      return this;
    }

    @Override
    public io.vertx.core.streams.ReadStream<Buffer> fetch(long amount) {
      asked.add("fetch " + amount);
      stream.fetch(amount);
      return this;
    }

    @Override
    public io.vertx.core.streams.ReadStream<Buffer> endHandler(io.vertx.core.Handler<Void> endHandler) {
      stream.endHandler(endHandler);
      return this;
    }
  }

  /**
   * When the connection of a paused object stream closes while Vert.x holds body messages on the
   * connection for it, nothing leaks: paranoid leak detection reports nothing. Vert.x 5.2.5 hands
   * the messages it holds to the stream when the connection closes, copying their data (Vert.x
   * issue #6660, fixed in Vert.x 5.2.5); 5.2.4 released them unread, and 5.2.3 leaked them (Vert.x
   * issue #6589, fixed in Vert.x 5.2.4). The stub sends the 20-byte body, then closes the
   * connection, with the response cut off or ended:
   * <ul>
   *   <li>Cut off: the stream fails, while paused.</li>
   *   <li>Ended: nothing fails, and once resumed, the stream delivers the whole body and its end.
   *   With Vert.x 5.2.4, it failed with "Connection was closed", since Vert.x released the
   *   messages it held, the end included (checked 2026-12-17): the control that the connection
   *   holds messages when it closes.</li>
   * </ul>
   * Nothing depends on timing:
   * <ul>
   *   <li>The client's maximum chunk size is 1 byte, so each byte of the body is a message of its
   *   own, however the bytes arrive.</li>
   *   <li>The stream is paused from the head on, so its queue takes the first 16 messages, up to its
   *   high-water mark, and then Vert.x pauses the connection, which holds the other 4, and the end
   *   of an ended response.</li>
   *   <li>Vert.x stops reading from a paused connection only once 8 messages are held, so this one
   *   reads on, past the body to the stub's close (TCP keeps the order), and closes holding 4 or 5
   *   messages.</li>
   *   <li>The stream is resumed only once Vert.x has reported the connection closed, through its
   *   metrics SPI ({@link ConnectionCount}), by which time it has handed over or released the
   *   messages it held.</li>
   * </ul>
   * The client runs on a {@code Vertx} of its own, closed before the leak check, so nothing that
   * could hold the messages is still reachable.
   */
  @ParameterizedTest(name = "response ended before the close: {0}")
  @ValueSource(booleans = {false, true})
  void aPausedObjectStreamLeaksNothingWhenItsConnectionCloses(boolean ended) throws Exception {
    NettyLeaks.install();
    Class<?> detector = Class.forName("io.netty.util.ResourceLeakDetector");
    assertEquals("PARANOID", String.valueOf(detector.getMethod("getLevel").invoke(null)));
    // Anything pending is another test's leak: fail with it rather than take it for this one's
    assertEquals("", NettyLeaks.collect(), "leaks reported before the test");
    PausedStream stream = aPausedStreamWhoseConnectionCloses(ended);
    if (ended) {
      assertNull(stream.failure, "no failure");
      assertEquals(20, stream.bytes, "the whole body");
      assertTrue(stream.ended, "the end");
    } else {
      assertFalse(assertInstanceOf(S3ClientException.class, stream.failure).isOutcomeUnknown(), "a read");
      assertEquals("The object stream failed: Connection was closed", stream.failure.getMessage());
    }
    assertEquals("", NettyLeaks.collect(), "leaks reported once the connection closed");
  }

  /**
   * Gets a 20-byte object as a stream, from a client on its own {@code Vertx} with a maximum chunk
   * size of 1 byte; the stub sends the body in one chunk, ends the response if {@code ended}, then
   * closes the connection. Once Vert.x has reported the connection closed, resumes the stream if
   * the response ended, and returns what the stream delivered once it has ended or failed, and that
   * {@code Vertx} is closed.
   */
  private PausedStream aPausedStreamWhoseConnectionCloses(boolean ended) throws Exception {
    responder.set(c -> ended ? new Stub(200, Buffer.buffer(new byte[20])).chunked().endThenClose()
      : new Stub(200, Buffer.buffer(new byte[20])).chunked().thenClose());
    S3ClientOptions options = options(http.actualPort(), false);
    options.getHttpClientOptions().setMaxChunkSize(1);
    ConnectionCount connections = new ConnectionCount();
    Vertx own = Vertx.builder().with(new VertxOptions().setMetricsOptions(new MetricsOptions().setEnabled(true)))
      .withMetrics(connections).build();
    try {
      S3Client client = S3Client.create(own, options);
      PausedStream paused = new PausedStream();
      Promise<Void> over = Promise.promise();
      Promise<Context> opened = Promise.promise();
      client.getObjectStream("bucket", "key").onComplete(ar -> {
        if (ar.failed()) {
          over.tryFail(ar.cause());
          opened.tryFail(ar.cause());
          return;
        }
        paused.stream = ar.result();
        paused.stream.handler(chunk -> paused.bytes += chunk.length());
        paused.stream.endHandler(v -> {
          paused.ended = true;
          over.tryComplete();
        });
        paused.stream.exceptionHandler(e -> {
          paused.failure = e;
          over.tryComplete();
        });
        opened.complete(Vertx.currentContext());
      });
      Context context = await(opened.future());
      await(connections.closed(1));
      if (ended) {
        context.runOnContext(v -> paused.stream.resume());
      }
      await(over.future());
      await(client.close());
      return paused;
    } finally {
      await(own.close());
    }
  }

  /** What a paused object stream delivered, set on its context. */
  private static final class PausedStream {
    S3ObjectStream stream;
    int bytes;
    boolean ended;
    Throwable failure;
  }

  // --- an object stream open when its client closes: one failure, the connection closed ----------
  // Each stream is opened against a stub that sends the head and withholds the body, and is left
  // paused, or flowing with no data arriving.

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void closingTheClientFailsAnOpenObjectStreamOnceAndClosesItsConnection(boolean flowing,
                                                                          VertxTestContext testContext) {
    responder.set(c -> new Stub(200, "").header("Content-Length", "1000000").headersOnly());
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    StreamEvents events = new StreamEvents();
    client.getObjectStream("bucket", "key")
      .compose(stream -> {
        events.watch(stream, flowing);
        return client.close();
      })
      .compose(v -> connectionClosed())
      .compose(v -> events.settled.future())
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        events.assertFailedOnce();
        testContext.completeNow();
      })));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void undeployFailsAnOpenObjectStreamOnceOnAnEventLoop(boolean flowing, VertxTestContext testContext) {
    undeployFailsAnOpenObjectStreamOnce(ThreadingModel.EVENT_LOOP, flowing, testContext);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void undeployFailsAnOpenObjectStreamOnceOnAWorker(boolean flowing, VertxTestContext testContext) {
    undeployFailsAnOpenObjectStreamOnce(ThreadingModel.WORKER, flowing, testContext);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Tag("virtual-threads")
  void undeployFailsAnOpenObjectStreamOnceOnAVirtualThread(boolean flowing, VertxTestContext testContext) {
    undeployFailsAnOpenObjectStreamOnce(ThreadingModel.VIRTUAL_THREAD, flowing, testContext);
  }

  /**
   * Undeploying the verticle that created the client, with an object stream open: the stream
   * fails once, on its context, and its connection is closed.
   */
  private void undeployFailsAnOpenObjectStreamOnce(ThreadingModel threadingModel, boolean flowing,
                                                   VertxTestContext testContext) {
    responder.set(c -> new Stub(200, "").header("Content-Length", "1000000").headersOnly());
    StreamEvents events = new StreamEvents();
    vertx.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> start() {
          S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
          return client.getObjectStream("bucket", "key").onSuccess(stream -> events.watch(stream, flowing));
        }
      }, new DeploymentOptions().setThreadingModel(threadingModel))
      .compose(vertx::undeploy)
      .compose(v -> connectionClosed())
      .compose(v -> events.settled.future())
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        events.assertFailedOnce();
        testContext.completeNow();
      })));
  }

  /**
   * Closing Vert.x with an object stream open, the client created outside any verticle: the
   * stream fails once and its connection is closed. Checked once {@code Vertx.close()} has
   * completed, on its own thread: the closed instance runs nothing more, so the count is final.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void closingVertxFailsAnOpenObjectStreamOnceAndClosesItsConnection(boolean flowing,
                                                                      VertxTestContext testContext) {
    responder.set(c -> new Stub(200, "").header("Content-Length", "1000000").headersOnly());
    Vertx other = Vertx.vertx();
    S3Client client = S3Client.create(other, options(http.actualPort(), false));
    StreamEvents events = new StreamEvents();
    client.getObjectStream("bucket", "key").onComplete(opened -> {
      if (opened.succeeded()) {
        events.watch(opened.result(), flowing);
      }
      other.close().onComplete(closed -> {
        testContext.verify(() -> {
          assertTrue(opened.succeeded(), "the stream was opened");
          assertTrue(closed.succeeded(), "Vert.x closed");
        });
        connectionClosed().onComplete(testContext.succeeding(v -> testContext.verify(() -> {
          events.assertFailedOnce();
          testContext.completeNow();
        })));
      });
    });
  }

  /** The events of an object stream, counted on its context. */
  private static final class StreamEvents {
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final AtomicInteger ends = new AtomicInteger();
    final AtomicInteger chunks = new AtomicInteger();
    /** Completes after the first failure and every task its context had queued by then. */
    final Promise<Void> settled = Promise.promise();

    /** Watches {@code stream}, which stays paused unless {@code flowing}. */
    void watch(S3ObjectStream stream, boolean flowing) {
      stream.endHandler(v -> ends.incrementAndGet());
      stream.exceptionHandler(e -> {
        failures.add(e);
        Vertx.currentContext().runOnContext(v -> settled.tryComplete());
      });
      if (flowing) {
        stream.handler(chunk -> chunks.incrementAndGet()).resume();
      }
    }

    void assertFailedOnce() {
      assertEquals(1, failures.size(), () -> "one failure: " + failures);
      assertEquals(0, ends.get(), "no end");
      assertEquals(0, chunks.get(), "no data");
      assertFalse(assertInstanceOf(S3ClientException.class, failures.get(0)).isOutcomeUnknown(), "a read");
    }
  }

  // --- intentional cancellations log nothing ---------------------------------------------------------

  /**
   * The control for the tests below: Vert.x logs the reset of a response that has no exception
   * handler at SEVERE, and the capture sees it. Without it, "nothing logged" could pass with a
   * capture that sees nothing.
   */
  @Test
  void captureSeesVertxLogTheResetOfAResponseWithoutHandlers(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, "").header("Content-Length", "1000000").headersOnly());
    VertxLogCapture capture = VertxLogCapture.start();
    rawExchange((caller, response) -> response.request().cancel().<Void>mapEmpty())
      .eventually(() -> { capture.close(); return Future.succeededFuture(); })
      .onComplete(testContext.succeeding(outcome -> testContext.verify(() -> {
        assertTrue(capture.logged().contains("SEVERE: Stream reset: 8"), capture.logged());
        testContext.completeNow();
      })));
  }

  /** A body announced over the limit is abandoned before any handler is attached: nothing is logged. */
  @Test
  void abandoningABodyOnItsAnnouncedLengthLogsNothing(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, "").header("Content-Length", "1000000").headersOnly());
    expectNothingLogged(testContext, (caller, response) ->
      Transport.readBody(caller, response, 1024, length -> new S3ClientException("too large: " + length, null)),
      outcome -> assertEquals("too large: 1000000", outcome.cause().getMessage()));
  }

  @Test
  void abandoningABodyAtTheLimitLogsNothing(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[64 * 1024])).chunked().withholdEnd());
    expectNothingLogged(testContext, (caller, response) ->
      Transport.readBody(caller, response, 10_000, length -> new S3ClientException("too large", null)),
      outcome -> assertEquals("too large", outcome.cause().getMessage()));
  }

  @Test
  void truncatingAnErrorBodyLogsNothing(VertxTestContext testContext) {
    responder.set(c -> new Stub(500, Buffer.buffer(new byte[64 * 1024])).chunked().withholdEnd());
    expectNothingLogged(testContext, (caller, response) -> Transport.readBody(caller, response, 10_000, null),
      outcome -> assertEquals(10_000, outcome.result().length()));
  }

  @Test
  void cancellingAnObjectStreamLogsNothing(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[64 * 1024])).chunked().withholdEnd());
    expectNothingLogged(testContext, (caller, response) ->
      new ObjectStreamImpl(vertx, caller, response, ObjectRequests.metadata(response.headers())).cancel(),
      outcome -> assertTrue(outcome.succeeded()));
  }

  /** A real failure, before the outcome is decided, still fails the Future (and the log is left alone). */
  @Test
  void aConnectionLostWhileReadingStillFailsTheBody(VertxTestContext testContext) {
    responder.set(c -> new Stub(200, Buffer.buffer(new byte[16 * 1024])).chunked().withholdEnd().thenClose());
    rawExchange((caller, response) -> Transport.readBody(caller, response, 1024 * 1024, null))
      .onComplete(testContext.succeeding(outcome -> testContext.verify(() -> {
        assertTrue(outcome.failed(), "the body was read despite the lost connection");
        assertInstanceOf(io.vertx.core.http.HttpClosedException.class, outcome.cause());
        testContext.completeNow();
      })));
  }

  private <T> void expectNothingLogged(VertxTestContext testContext,
                                       java.util.function.BiFunction<ContextSupport.Caller, io.vertx.core.http.HttpClientResponse, Future<T>> use,
                                       java.util.function.Consumer<io.vertx.core.AsyncResult<T>> check) {
    VertxLogCapture capture = VertxLogCapture.start();
    rawExchange(use)
      .eventually(() -> { capture.close(); return Future.succeededFuture(); })
      .onComplete(testContext.succeeding(outcome -> testContext.verify(() -> {
        check.accept(outcome);
        assertEquals("", capture.logged());
        testContext.completeNow();
      })));
  }

  /**
   * On one context: sends a GET to the stub with a plain {@code HttpClient}, and hands the response,
   * unread, to {@code use} in the task that delivers it. Completes with {@code use}'s outcome once
   * the response has ended or been reset, plus one more task on that context: Vert.x logs an
   * unhandled reset in the task that fails the response's end, so by then it would have.
   */
  private <T> Future<io.vertx.core.AsyncResult<T>> rawExchange(
      java.util.function.BiFunction<ContextSupport.Caller, io.vertx.core.http.HttpClientResponse, Future<T>> use) {
    Promise<io.vertx.core.AsyncResult<T>> done = Promise.promise();
    io.vertx.core.Context context = vertx.getOrCreateContext();
    context.runOnContext(v -> {
      ContextSupport.Caller caller = ContextSupport.capture(vertx);
      io.vertx.core.http.HttpClient client = vertx.createHttpClient();
      client.request(HttpMethod.GET, http.actualPort(), "localhost", "/bucket/key")
        .compose(io.vertx.core.http.HttpClientRequest::send)
        .onComplete(ar -> {
          if (ar.failed()) {
            done.fail(ar.cause());
            return;
          }
          io.vertx.core.http.HttpClientResponse response = ar.result();
          use.apply(caller, response).onComplete(outcome -> response.end().onComplete(end ->
            context.runOnContext(w -> client.close().onComplete(closed -> done.complete(outcome)))));
        });
    });
    return done.future();
  }

  // --- helpers ---------------------------------------------------------------------------------------

  private void expectFailure(VertxTestContext testContext, java.util.function.Consumer<Throwable> check) {
    S3Client client = S3Client.create(vertx, options(http.actualPort(), false));
    client.listBuckets().eventually(client::close)
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        check.accept(e);
        testContext.completeNow();
      })));
  }

  /** Completes after every task already queued on the current context has run. */
  private Future<Void> afterQueuedTasks() {
    Promise<Void> promise = Promise.promise();
    vertx.getOrCreateContext().runOnContext(v -> promise.complete());
    return promise.future();
  }

  /** Succeeds once the stub has seen a connection close; no timer involved. */
  private Future<Void> connectionClosed() {
    return connectionClosed.get().future();
  }

  /** Waits on the test's own thread; the timeout only turns a hang into a failure. */
  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  private Transport transport(S3ClientOptions options) {
    return new Transport(vertx, ClientConfig.from(options));
  }

  private static S3ClientOptions options(int port, boolean tls) {
    S3ClientOptions options = new S3ClientOptions()
      .setEndpoint((tls ? "https" : "http") + "://localhost:" + port)
      .setRegion("test-west-1")
      .setCredentials(new S3Credentials("AKIDEXAMPLE", "secret"));
    if (tls) {
      options.getHttpClientOptions().setTrustOptions(new PemTrustOptions().addCertPath("tls/test-only-silo-selfsigned.crt"));
    }
    return options;
  }

  private static final class Captured {
    final HttpMethod method;
    final String uri;
    final MultiMap headers;
    final Buffer body;

    Captured(HttpMethod method, String uri, MultiMap headers, Buffer body) {
      this.method = method;
      this.uri = uri;
      this.headers = headers;
      this.body = body;
    }
  }

  private static final class Stub {
    final int status;
    final String body;
    final Map<String, String> headers = new java.util.LinkedHashMap<>();

    Buffer raw;
    boolean chunked;

    Stub(int status, String body) {
      this.status = status;
      this.body = body;
    }

    Stub(int status, Buffer raw) {
      this(status, "");
      this.raw = raw;
    }

    boolean headersOnly;

    /** Sends the status and headers, then never the body. */
    Stub headersOnly() {
      headersOnly = true;
      return this;
    }

    /** Sends the body with chunked transfer encoding, i.e. without Content-Length. */
    Stub chunked() {
      chunked = true;
      return this;
    }

    boolean withholdEnd;
    boolean thenClose;

    /** Closes the connection after the chunks, without ending the response. */
    Stub thenClose() {
      thenClose = true;
      return this;
    }

    boolean endThenClose;
    Future<Void> closeAfter = Future.succeededFuture();

    /** Ends the response after the chunks, then closes the connection once the end is written. */
    Stub endThenClose() {
      endThenClose = true;
      return this;
    }

    /**
     * Ends the response after the chunks, then closes the connection once the end is written and
     * {@code signal} has completed.
     */
    Stub endThenCloseAfter(Future<Void> signal) {
      closeAfter = signal;
      return endThenClose();
    }

    Promise<Void> backedUp;
    AtomicInteger chunksWritten;

    /** Writes until the client stops reading, then signals {@code backedUp}; see fillUntilBackpressure. */
    Stub fillUntilBackpressure(Promise<Void> backedUp, AtomicInteger chunksWritten) {
      this.backedUp = backedUp;
      this.chunksWritten = chunksWritten;
      return this;
    }

    /** With {@link #chunked()}: sends the body but never ends the response. */
    Stub withholdEnd() {
      withholdEnd = true;
      return this;
    }

    boolean closeConnection;

    /** Closes the connection once the whole request is read, instead of responding. */
    Stub closeConnection() {
      closeConnection = true;
      return this;
    }

    boolean withholdResponse;

    /** Reads the whole request, then never responds. */
    Stub withholdResponse() {
      withholdResponse = true;
      return this;
    }

    Stub header(String name, String value) {
      headers.put(name, value);
      return this;
    }
  }
}
