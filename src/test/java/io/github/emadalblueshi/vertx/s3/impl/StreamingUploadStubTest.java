package io.github.emadalblueshi.vertx.s3.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;

import io.github.emadalblueshi.vertx.s3.NettyLeakCheck;
import io.github.emadalblueshi.vertx.s3.S3Client;
import io.github.emadalblueshi.vertx.s3.S3ClientException;
import io.github.emadalblueshi.vertx.s3.S3ClientOptions;
import io.github.emadalblueshi.vertx.s3.S3Credentials;
import io.github.emadalblueshi.vertx.s3.S3PutObjectOptions;
import io.github.emadalblueshi.vertx.s3.S3ServiceException;
import io.github.emadalblueshi.vertx.s3.context.CallerContext;
import io.github.emadalblueshi.vertx.s3.context.CallerKind;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.MultiMap;
import io.vertx.core.Promise;
import io.vertx.core.ThreadingModel;
import io.vertx.core.VerticleBase;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.AsyncFile;
import io.vertx.core.file.OpenOptions;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.metrics.MetricsOptions;
import io.vertx.core.streams.WriteStream;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;

/**
 * Streamed uploads against a local HTTP stub, with 4-byte parts and a {@link ScriptedReadStream}
 * source on its own context: which requests are sent (single PutObject or multipart), when the
 * source is paused and resumed, and how failures abort the upload. The order of events is
 * controlled explicitly: the stub can withhold a reply until the test releases it, and the test
 * waits for the source to be paused or resumed.
 */
@ExtendWith(NettyLeakCheck.class)
@ExtendWith(VertxExtension.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class StreamingUploadStubTest {

  private static final String CREATED = "<InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>";
  private static final String COMPLETED = "<CompleteMultipartUploadResult><ETag>\"etag-final\"</ETag></CompleteMultipartUploadResult>";

  private Vertx vertx;
  private HttpServer http;
  private final AtomicReference<Function<Captured, Future<Reply>>> responder = new AtomicReference<>();
  private final List<Captured> requests = Collections.synchronizedList(new ArrayList<>());
  /** Completed when a request whose description starts with the key arrives. */
  private final Map<String, Promise<Captured>> arrivals = new ConcurrentHashMap<>();

  @BeforeAll
  void startStub(Vertx vertx, VertxTestContext testContext) {
    this.vertx = vertx;
    vertx.createHttpServer().requestHandler(this::handle).listen(0, "localhost")
      .onComplete(testContext.succeeding(server -> {
        http = server;
        testContext.completeNow();
      }));
  }

  @AfterAll
  void stopStub(VertxTestContext testContext) {
    http.close().onComplete(testContext.succeedingThenComplete());
  }

  @BeforeEach
  void reset() {
    requests.clear();
    arrivals.clear();
    responder.set(StreamingUploadStubTest::s3);
  }

  private void handle(HttpServerRequest request) {
    request.body().onSuccess(body -> {
      Captured captured = new Captured(request.method(), request.uri(),
        MultiMap.caseInsensitiveMultiMap().addAll(request.headers()), body);
      requests.add(captured);
      arrivals.forEach((prefix, promise) -> {
        if (captured.describe().startsWith(prefix)) {
          promise.tryComplete(captured);
        }
      });
      responder.get().apply(captured).onSuccess(reply -> {
        if (reply.closeConnection) {
          request.connection().close();
          return;
        }
        reply.headers.forEach(request.response()::putHeader);
        request.response().setStatusCode(reply.status).end(reply.body);
      });
    });
  }

  /** A well-behaved S3: answers every request at once. */
  private static Future<Reply> s3(Captured c) {
    if (c.method == HttpMethod.POST && c.uri.endsWith("?uploads=")) {
      return Future.succeededFuture(new Reply(200, CREATED));
    }
    if (c.method == HttpMethod.PUT && c.uri.contains("partNumber=")) {
      return Future.succeededFuture(new Reply(200, "").header("ETag", "\"etag-" + c.query("partNumber") + "\""));
    }
    if (c.method == HttpMethod.POST && c.uri.contains("uploadId=")) {
      return Future.succeededFuture(new Reply(200, COMPLETED));
    }
    if (c.method == HttpMethod.DELETE) {
      return Future.succeededFuture(new Reply(204, ""));
    }
    if (c.method == HttpMethod.PUT) {
      return Future.succeededFuture(new Reply(200, "").header("ETag", "\"etag-single\""));
    }
    return Future.succeededFuture(new Reply(500, "unexpected request"));
  }

  // --- single PutObject or multipart ---------------------------------------------------------------

  @Test
  void emptyStreamIsOneEmptyPutObject(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.end();
    upload.onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
      assertEquals("\"etag-single\"", etag);
      assertEquals(List.of("PUT /bucket/k "), descriptions());
      assertEquals("0", requests.get(0).headers.get("Content-Length"));
      testContext.completeNow();
    })));
  }

  @Test
  void streamWithinOnePartIsOnePutObjectWithItsHashAndOptions(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, new S3PutObjectOptions().setContentType("text/plain"), 4);
    source.emit("ab").compose(v -> source.emit("c")).compose(v -> source.end());
    upload.onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
      assertEquals(List.of("PUT /bucket/k abc"), descriptions());
      assertEquals("text/plain", requests.get(0).headers.get("Content-Type"));
      // Over plain HTTP the body is signed with its SHA-256, computed as the chunks arrived
      assertEquals(HashUtil.sha256Hex("abc".getBytes()), requests.get(0).headers.get("x-amz-content-sha256"));
      testContext.completeNow();
    })));
  }

  /** A full part is only shipped when more bytes follow: exactly one part's worth is still a single PutObject. */
  @Test
  void exactlyOnePartIsOnePutObject(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.emit("abcd").compose(v -> source.end());
    upload.onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
      assertEquals(List.of("PUT /bucket/k abcd"), descriptions());
      testContext.completeNow();
    })));
  }

  @Test
  void onePartAndOneByteIsAMultipartUpload(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, new S3PutObjectOptions().setContentType("video/mp4"), 4);
    source.emit("abcd").compose(v -> source.emit("e")).compose(v -> source.end());
    upload.onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
      assertEquals("\"etag-final\"", etag);
      assertEquals(List.of("POST /bucket/k?uploads= ", "PUT /bucket/k?partNumber=1&uploadId=up-1 abcd",
        "PUT /bucket/k?partNumber=2&uploadId=up-1 e", "POST /bucket/k?uploadId=up-1 "), descriptionsWithoutBodies(3));
      assertEquals("video/mp4", requests.get(0).headers.get("Content-Type"));
      assertEquals(HashUtil.sha256Hex("abcd".getBytes()), requests.get(1).headers.get("x-amz-content-sha256"));
      String complete = requests.get(3).body.toString();
      assertTrue(complete.contains("<Part><PartNumber>1</PartNumber><ETag>\"etag-1\"</ETag></Part>"
        + "<Part><PartNumber>2</PartNumber><ETag>\"etag-2\"</ETag></Part>"), complete);
      testContext.completeNow();
    })));
  }

  /** An exact multiple of the part size, even in one chunk, gives full parts and no empty last part. */
  @Test
  void exactMultipleOfThePartSizeHasNoEmptyPart(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.emit("abcdefgh").compose(v -> source.end());
    upload.onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
      assertEquals(List.of("POST /bucket/k?uploads= ", "PUT /bucket/k?partNumber=1&uploadId=up-1 abcd",
        "PUT /bucket/k?partNumber=2&uploadId=up-1 efgh", "POST /bucket/k?uploadId=up-1 "), descriptionsWithoutBodies(3));
      testContext.completeNow();
    })));
  }

  /**
   * An empty buffer brings no byte: one after the first 8 MiB, a whole part, ships nothing, so a
   * stream of exactly 8 MiB is still one PutObject, through the public method and its part size.
   */
  @Test
  void anEightMebibyteStreamFollowedByAnEmptyBufferIsOnePutObject(VertxTestContext testContext) {
    int size = S3ClientImpl.STREAM_PART_SIZE;
    int chunkSize = 1024 * 1024;
    Buffer data = Buffer.buffer(random(size));
    ScriptedReadStream source = source();
    Future<String> upload = client().putObject("bucket", "k", source);
    Future<Void> emitted = Future.succeededFuture();
    for (int start = 0; start < size; start += chunkSize) {
      Buffer chunk = data.slice(start, start + chunkSize);
      emitted = emitted.compose(v -> source.emit(chunk));
    }
    emitted.compose(v -> source.emit(Buffer.buffer())).compose(v -> source.end());
    upload.onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
      assertEquals("\"etag-single\"", etag);
      assertEquals(List.of("PUT /bucket/k "), descriptionsWithoutBodies(0));
      Captured put = requests.get(0);
      assertEquals(Integer.toString(size), put.headers.get("Content-Length"));
      String sha256 = HashUtil.sha256Hex(data.getBytes());
      assertEquals(sha256, put.headers.get("x-amz-content-sha256"), "the signed hash, of the 8 MiB alone");
      assertEquals(sha256, HashUtil.sha256Hex(put.body.getBytes()), "the body, the 8 MiB alone");
      testContext.completeNow();
    })));
  }

  /**
   * Empty buffers bring no bytes, wherever they come: first, within a part, after a chunk split
   * across two parts, and after a full part just before the end. The parts are those of the same
   * bytes without them, and no part is empty.
   */
  @Test
  void emptyBuffersBetweenChunksChangeNothing(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.emit("")
      .compose(v -> source.emit("abc"))
      .compose(v -> source.emit(""))
      .compose(v -> source.emit("de"))
      .compose(v -> source.emit(""))
      .compose(v -> source.emit(""))
      .compose(v -> source.emit("fgh"))
      .compose(v -> source.emit(""))
      .compose(v -> source.end());
    upload.onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
      assertEquals("\"etag-final\"", etag);
      assertEquals(List.of("POST /bucket/k?uploads= ", "PUT /bucket/k?partNumber=1&uploadId=up-1 abcd",
        "PUT /bucket/k?partNumber=2&uploadId=up-1 efgh", "POST /bucket/k?uploadId=up-1 "), descriptionsWithoutBodies(3));
      testContext.completeNow();
    })));
  }

  // --- backpressure --------------------------------------------------------------------------------

  /**
   * One part uploads while the next one fills; once that one is full and another byte arrives, the
   * source is paused until the upload finishes, then resumed.
   */
  @Test
  void sourceIsPausedWhileAFullPartWaitsForTheUploadInFlight(VertxTestContext testContext) {
    Promise<Reply> part1Reply = Promise.promise();
    responder.set(c -> c.describe().startsWith("PUT /bucket/k?partNumber=1&") ? part1Reply.future() : s3(c));
    Future<Captured> part1Sent = arrival("PUT /bucket/k?partNumber=1&");
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.whenResumed()
      .compose(v -> source.emit("abcd"))
      .compose(v -> source.emit("efgh"))
      .compose(v -> part1Sent)
      .compose(v -> {
        testContext.verify(() -> assertFalse(source.isPaused(), "part 1 in flight, part 2 filling: still reading"));
        return source.emit("i");
      })
      .compose(v -> source.whenPaused())
      .compose(v -> {
        testContext.verify(() -> assertEquals(1, partRequests().size(), "part 2 waits for part 1"));
        part1Reply.complete(new Reply(200, "").header("ETag", "\"etag-1\""));
        return source.whenResumed();
      })
      .compose(v -> source.end())
      .compose(v -> upload)
      .onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
        assertEquals(List.of("abcd", "efgh", "i"), partRequests().stream().map(c -> c.body.toString()).collect(Collectors.toList()));
        assertEquals("\"etag-final\"", etag);
        testContext.completeNow();
      })));
  }

  // --- failures ------------------------------------------------------------------------------------

  @Test
  void sourceFailureBeforeTheFirstPartSendsNothing(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    RuntimeException boom = new RuntimeException("source failed");
    source.emit("ab").compose(v -> source.fail(boom));
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertSame(boom, e);
      assertEquals(List.of(), descriptions());
      assertTrue(source.isPaused());
      testContext.completeNow();
    })));
  }

  @Test
  void sourceFailureDuringAMultipartUploadAbortsIt(VertxTestContext testContext) {
    Future<Captured> part1Sent = arrival("PUT /bucket/k?partNumber=1&");
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    RuntimeException boom = new RuntimeException("source failed");
    source.emit("abcd").compose(v -> source.emit("ef")).compose(v -> part1Sent).compose(v -> source.fail(boom));
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertSame(boom, e);
      List<String> sent = descriptionsWithoutBodies(Integer.MAX_VALUE);
      assertEquals("DELETE /bucket/k?uploadId=up-1 ", sent.get(sent.size() - 1));
      assertFalse(sent.stream().anyMatch(d -> d.startsWith("POST /bucket/k?uploadId=")), "never completed: " + sent);
      testContext.completeNow();
    })));
  }

  @Test
  void partFailureAbortsAndAFailedAbortIsAttached(VertxTestContext testContext) {
    responder.set(c -> c.describe().startsWith("PUT /bucket/k?partNumber=2&")
      ? Future.succeededFuture(new Reply(500, "<Error><Code>InternalError</Code><Message>part</Message></Error>"))
      : c.method == HttpMethod.DELETE
        ? Future.succeededFuture(new Reply(500, "<Error><Code>InternalError</Code><Message>abort</Message></Error>"))
        : s3(c));
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.emit("abcd").compose(v -> source.emit("efgh")).compose(v -> source.emit("i"));
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      S3ServiceException part = assertInstanceOf(S3ServiceException.class, e);
      assertEquals("InternalError: part (HTTP 500 Internal Server Error)", part.getMessage());
      assertEquals(1, part.getSuppressed().length);
      assertTrue(part.getSuppressed()[0].getMessage().startsWith("InternalError: abort"), part.getSuppressed()[0].getMessage());
      assertTrue(descriptions().contains("DELETE /bucket/k?uploadId=up-1 "), descriptions().toString());
      testContext.completeNow();
    })));
  }

  /** An error inside the 200 response of CompleteMultipartUpload also aborts the upload. */
  @Test
  void completionFailureAborts(VertxTestContext testContext) {
    responder.set(c -> c.method == HttpMethod.POST && c.uri.contains("uploadId=")
      ? Future.succeededFuture(new Reply(200, "<Error><Code>InternalError</Code><Message>late</Message></Error>"))
      : s3(c));
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.emit("abcde").compose(v -> source.end());
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertEquals(200, assertInstanceOf(S3ServiceException.class, e).getStatusCode());
      List<String> sent = descriptionsWithoutBodies(Integer.MAX_VALUE);
      assertEquals("DELETE /bucket/k?uploadId=up-1 ", sent.get(sent.size() - 1));
      testContext.completeNow();
    })));
  }

  // --- the source's handlers: cleared once the upload ends, as Vert.x's pipe clears them ---------

  @Test
  void anUploadClearsTheHandlersItSetOnItsSourceOnceItSucceeds(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.whenResumed().onComplete(testContext.succeeding(v -> {
      testContext.verify(() -> assertTrue(source.handlersSet(), "the upload reads through its handlers"));
      source.emit("abcd").compose(x -> source.emit("e")).compose(x -> source.end());
    }));
    upload.onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
      assertEquals("\"etag-final\"", etag);
      assertTrue(source.handlersCleared(), "the upload has ended: its handlers are cleared");
      testContext.completeNow();
    })));
  }

  @Test
  void aFailedUploadClearsTheHandlersItSetOnItsSource(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    RuntimeException boom = new RuntimeException("source failed");
    source.whenResumed().onComplete(testContext.succeeding(v -> {
      testContext.verify(() -> assertTrue(source.handlersSet(), "the upload reads through its handlers"));
      source.emit("ab").compose(x -> source.fail(boom));
    }));
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertSame(boom, e);
      assertTrue(source.handlersCleared(), "the upload has failed: its handlers are cleared");
      testContext.completeNow();
    })));
  }

  /** The control: Vert.x's own pipe, which the upload follows, clears its source's handlers too. */
  @Test
  void vertxPipeClearsItsSourceHandlersOnceItEnds(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<Void> piped = source.pipeTo(new Sink());
    source.whenResumed().onComplete(testContext.succeeding(v -> {
      testContext.verify(() -> assertTrue(source.handlersSet(), "the pipe reads through its handlers"));
      source.emit("ab").compose(x -> source.end());
    }));
    piped.onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      assertTrue(source.handlersCleared(), "the pipe has ended: its handlers are cleared");
      testContext.completeNow();
    })));
  }

  // --- the outcome of a failure: S3ClientException.isOutcomeUnknown() ----------------------------

  /** A part answered without an ETag fails the upload, which is aborted: the outcome is known. */
  @Test
  void aPartWithoutAnETagFailsAndAborts(VertxTestContext testContext) {
    responder.set(c -> c.describe().startsWith("PUT /bucket/k?partNumber=1&")
      ? Future.succeededFuture(new Reply(200, "")) : s3(c));
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.emit("abcd").compose(v -> source.emit("e"));
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
      assertEquals("UploadPart response without an ETag (part 1)", failure.getMessage());
      assertFalse(failure.isOutcomeUnknown(), "aborted");
      assertEquals(List.of("POST /bucket/k?uploads= ", "PUT /bucket/k?partNumber=1&uploadId=up-1 ",
        "DELETE /bucket/k?uploadId=up-1 "), descriptionsWithoutBodies(0));
      testContext.completeNow();
    })));
  }

  /** A part lost after sending leaves the outcome known: only the completion stores the object. */
  @Test
  void aPartLostAfterSendingLeavesTheOutcomeKnownAndAborts(VertxTestContext testContext) {
    responder.set(c -> c.describe().startsWith("PUT /bucket/k?partNumber=1&")
      ? Future.succeededFuture(Reply.closeConnection()) : s3(c));
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.emit("abcd").compose(v -> source.emit("e"));
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), e::toString);
      assertTrue(descriptions().contains("DELETE /bucket/k?uploadId=up-1 "), descriptions().toString());
      testContext.completeNow();
    })));
  }

  /** A completion lost once sent leaves the outcome unknown: the object may have been stored. */
  @Test
  void aCompletionLostAfterSendingLeavesTheOutcomeUnknown(VertxTestContext testContext) {
    responder.set(c -> c.method == HttpMethod.POST && c.uri.contains("uploadId=")
      ? Future.succeededFuture(Reply.closeConnection()) : s3(c));
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4);
    source.emit("abcde").compose(v -> source.end());
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
      assertTrue(failure.getMessage().startsWith("S3 request failed: "), failure.getMessage());
      assertTrue(failure.isOutcomeUnknown(), failure::toString);
      testContext.completeNow();
    })));
  }

  /**
   * A streamed upload's single PutObject isn't reset when the client closes: once the close grace
   * (shortened here) has passed, the transport closes, which fails it. Its outcome is unknown: it
   * was sent, and its result never read.
   */
  @Test
  void closingTheClientDuringASentPutObjectLeavesTheOutcomeUnknown(VertxTestContext testContext) {
    responder.set(c -> c.method == HttpMethod.PUT ? Promise.<Reply>promise().future() : s3(c));
    Future<Captured> putSent = arrival("PUT /bucket/k abc");
    S3ClientImpl client = new S3ClientImpl(vertx, stubOptions(), 50);
    ScriptedReadStream source = source();
    Future<String> upload = upload(client, source, null, 4);
    source.emit("abc").compose(v -> source.end());
    putSent
      .compose(v -> client.close())
      .compose(v -> upload.transform(ar -> Future.<Void>succeededFuture()))
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, upload.cause());
        assertTrue(failure.getMessage().startsWith("S3 request failed: "), failure.getMessage());
        assertTrue(failure.isOutcomeUnknown(), "sent, and its result unread");
        testContext.completeNow();
      })));
  }

  /**
   * The upload's own CreateMultipartUpload, lost after sending or answered with an unreadable
   * result, leaves the outcome known: no object without a completion.
   */
  @Test
  void anUploadsCreateLostOrUnreadableLeavesTheOutcomeKnown(VertxTestContext testContext) {
    responder.set(c -> c.method == HttpMethod.POST && c.uri.endsWith("?uploads=")
      ? Future.succeededFuture(Reply.closeConnection()) : s3(c));
    ScriptedReadStream lostSource = source();
    Future<String> lost = upload(client(), lostSource, null, 4);
    lostSource.emit("abcd").compose(v -> lostSource.emit("e"));
    lost.transform(first -> {
      testContext.verify(() -> {
        assertFalse(assertInstanceOf(S3ClientException.class, first.cause()).isOutcomeUnknown(), "lost");
        assertEquals(List.of("POST /bucket/k?uploads= "), descriptions());
      });
      responder.set(c -> c.method == HttpMethod.POST && c.uri.endsWith("?uploads=")
        ? Future.succeededFuture(new Reply(200, "<Unexpected/>")) : s3(c));
      ScriptedReadStream unreadableSource = source();
      Future<String> unreadable = upload(client(), unreadableSource, null, 4);
      unreadableSource.emit("abcd").compose(v -> unreadableSource.emit("e"));
      return unreadable;
    }).onComplete(testContext.failing(e -> testContext.verify(() -> {
      S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
      assertTrue(failure.getMessage().startsWith("Invalid CreateMultipartUpload response: "), failure.getMessage());
      assertFalse(failure.isOutcomeUnknown(), "unreadable");
      testContext.completeNow();
    })));
  }

  @Test
  void streamOverThePartLimitFailsAndAborts(VertxTestContext testContext) {
    ScriptedReadStream source = source();
    Future<String> upload = upload(client(), source, null, 4, 2);
    source.emit("abcdefghijklm");
    upload.onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "aborted");
      assertEquals("A streamed upload is limited to 2 parts of 4 bytes (8 bytes); upload a larger file with putFile",
        e.getMessage());
      assertEquals(2, partRequests().size());
      List<String> sent = descriptionsWithoutBodies(Integer.MAX_VALUE);
      assertEquals("DELETE /bucket/k?uploadId=up-1 ", sent.get(sent.size() - 1));
      assertTrue(source.isPaused());
      testContext.completeNow();
    })));
  }

  /**
   * Closing the client resets a streamed part in flight instead of waiting for it, so the upload is
   * aborted before the transport closes: here the server never answers the part.
   */
  @Test
  void closingTheClientResetsThePartInFlightAndAborts(VertxTestContext testContext) {
    responder.set(c -> c.describe().startsWith("PUT /bucket/k?partNumber=1&") ? Promise.<Reply>promise().future() : s3(c));
    Future<Captured> part1Sent = arrival("PUT /bucket/k?partNumber=1&");
    Future<Captured> abortSent = arrival("DELETE /bucket/k?uploadId=up-1");
    S3Client client = client();
    ScriptedReadStream source = source();
    Future<String> upload = upload(client, source, null, 4);
    source.emit("abcd").compose(v -> source.emit("e")).compose(v -> part1Sent).compose(v -> client.close())
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertTrue(abortSent.succeeded(), "aborted before the close completed");
        assertTrue(upload.failed());
        assertEquals("The S3 client was closed during the upload", upload.cause().getMessage());
        assertFalse(assertInstanceOf(S3ClientException.class, upload.cause()).isOutcomeUnknown(), "aborted");
        assertEquals(0, upload.cause().getSuppressed().length, "the abort succeeded");
        testContext.completeNow();
      })));
  }

  @Test
  void invalidArgumentsLeaveTheStreamPausedAndUnread(VertxTestContext testContext) {
    S3Client client = client();
    ScriptedReadStream source = source();
    client.putObject("Bad_Bucket", "k", source).onComplete(testContext.failing(e -> testContext.verify(() -> {
      assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "nothing sent");
      assertTrue(source.isPaused());
      assertFalse(source.handlerSet(), "never read");
      assertEquals(List.of(), descriptions());
      testContext.completeNow();
    })));
  }

  // --- files: each part streamed from its own file range -----------------------------------------

  @Test
  void smallFileIsOnePutObjectAndEveryHandleIsClosed(VertxTestContext testContext) {
    RecordingOpener opener = new RecordingOpener();
    tempFile("abc")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 2, opener))
      .onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
        assertEquals("\"etag-single\"", etag);
        assertEquals(List.of("PUT /bucket/k abc"), descriptions());
        assertEquals("3", requests.get(0).headers.get("Content-Length"));
        // Over plain HTTP the range is read twice: hashed, then sent
        assertEquals(HashUtil.sha256Hex("abc".getBytes()), requests.get(0).headers.get("x-amz-content-sha256"));
        assertTrue(opener.opened.get() > 1, "a check, then a handle per pass");
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /** The part size comes from the file's length: 10 bytes in at most 2 parts of a multiple of 4 bytes is 8 + 2. */
  @Test
  void largerFileUsesPartsSizedFromItsLength(VertxTestContext testContext) {
    RecordingOpener opener = new RecordingOpener();
    tempFile("abcdefghij")
      .compose(path -> client().putFile("bucket", "k", path, new S3PutObjectOptions().setContentType("video/mp4"), 4, 2, opener))
      .onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
        assertEquals("\"etag-final\"", etag);
        assertEquals(Map.of("1", "abcdefgh", "2", "ij"), partBodies());
        assertEquals("video/mp4", requests.get(0).headers.get("Content-Type"));
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  @Test
  void eachPartHasItsExactLengthAndRangeHash(VertxTestContext testContext) {
    tempFile("abcdefghij")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 3, new RecordingOpener()))
      .onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
        assertEquals(Map.of("1", "abcd", "2", "efgh", "3", "ij"), partBodies());
        for (Captured part : partRequests()) {
          assertEquals(Integer.toString(part.body.length()), part.headers.get("Content-Length"));
          assertEquals(HashUtil.sha256Hex(part.body.getBytes()), part.headers.get("x-amz-content-sha256"));
        }
        String complete = requests.get(requests.size() - 1).body.toString();
        assertTrue(complete.indexOf("<PartNumber>1<") < complete.indexOf("<PartNumber>2<")
          && complete.indexOf("<PartNumber>2<") < complete.indexOf("<PartNumber>3<"), complete);
        testContext.completeNow();
      })));
  }

  /**
   * Two parts stream at once; the third starts only when one of them is done. Parts are launched in
   * one go, each opening its hash handle at once, so the opens are counted deterministically: a
   * check, then a hash and a send handle for each part started.
   */
  @Test
  void atMostTwoPartsAreInFlight(VertxTestContext testContext) {
    RecordingOpener opener = new RecordingOpener();
    Promise<Reply> part1Reply = Promise.promise();
    Promise<Reply> part2Reply = Promise.promise();
    responder.set(c -> c.describe().startsWith("PUT /bucket/k?partNumber=1&") ? part1Reply.future()
      : c.describe().startsWith("PUT /bucket/k?partNumber=2&") ? part2Reply.future() : s3(c));
    Future<Captured> part1Sent = arrival("PUT /bucket/k?partNumber=1&");
    Future<Captured> part2Sent = arrival("PUT /bucket/k?partNumber=2&");
    Future<Captured> part3Sent = arrival("PUT /bucket/k?partNumber=3&");
    Future<String> upload = tempFile("abcdefghijkl")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 3, opener));
    Future.all(part1Sent, part2Sent)
      .compose(v -> {
        testContext.verify(() -> {
          assertFalse(part3Sent.isComplete(), "a third part while two are in flight");
          assertEquals(5, opener.opened.get(), "the check, and a hash and a send handle for parts 1 and 2 only");
        });
        part1Reply.complete(new Reply(200, "").header("ETag", "\"etag-1\""));
        return part3Sent;
      })
      .compose(v -> {
        part2Reply.complete(new Reply(200, "").header("ETag", "\"etag-2\""));
        return upload;
      })
      .onComplete(testContext.succeeding(etag -> testContext.verify(() -> {
        assertEquals(Map.of("1", "abcd", "2", "efgh", "3", "ijkl"), partBodies());
        testContext.completeNow();
      })));
  }

  @Test
  void failedFileUploadAbortsAndClosesEveryHandle(VertxTestContext testContext) {
    responder.set(c -> c.describe().startsWith("PUT /bucket/k?partNumber=2&")
      ? Future.succeededFuture(new Reply(500, "<Error><Code>InternalError</Code><Message>part</Message></Error>"))
      : s3(c));
    RecordingOpener opener = new RecordingOpener();
    tempFile("abcdefghij")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 2, opener))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertEquals(500, assertInstanceOf(S3ServiceException.class, e).getStatusCode());
        assertTrue(descriptions().contains("DELETE /bucket/k?uploadId=up-1 "), descriptions().toString());
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /** A file that shrinks during the upload fails it: a range reads short. */
  @Test
  void shrinkingFileFailsAndAborts(VertxTestContext testContext) {
    RecordingOpener opener = new RecordingOpener() {
      @Override
      public Future<AsyncFile> apply(String path) {
        // The third open is part 2's hash pass: the file shrinks just before
        return opened.get() == 2 ? vertx.fileSystem().truncate(path, 6).compose(v -> super.apply(path)) : super.apply(path);
      }
    };
    tempFile("abcdefghijkl")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 3, opener))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "aborted");
        assertEquals("The file changed during the upload: 4 bytes expected at offset 4, 2 read", e.getMessage());
        assertTrue(descriptions().contains("DELETE /bucket/k?uploadId=up-1 "), descriptions().toString());
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /** Closing the client resets the parts in flight, then aborts the upload. */
  @Test
  void closingTheClientResetsTheFilePartsAndAborts(VertxTestContext testContext) {
    responder.set(c -> c.uri.contains("partNumber=") ? Promise.<Reply>promise().future() : s3(c));
    Future<Captured> part1Sent = arrival("PUT /bucket/k?partNumber=1&");
    Future<Captured> part2Sent = arrival("PUT /bucket/k?partNumber=2&");
    Future<Captured> abortSent = arrival("DELETE /bucket/k?uploadId=up-1");
    RecordingOpener opener = new RecordingOpener();
    S3ClientImpl client = client();
    Future<String> upload = tempFile("abcdefghijkl").compose(path -> client.putFile("bucket", "k", path, null, 4, 3, opener));
    Future.all(part1Sent, part2Sent)
      .compose(v -> client.close())
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertTrue(abortSent.succeeded(), "aborted before the close completed");
        assertTrue(upload.failed());
        assertEquals("The S3 client was closed during the upload", upload.cause().getMessage());
        assertFalse(assertInstanceOf(S3ClientException.class, upload.cause()).isOutcomeUnknown(), "aborted");
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * Closing the client before a file's single PutObject has its whole body written leaves the
   * outcome known: a PUT reset before its Content-Length is met can't be stored. Over plain HTTP
   * the third open is the send handle, after the check and the hash pass; it stops after 1 byte
   * of 3, so the stub never gets the whole request.
   */
  @Test
  void closingTheClientBeforeASinglePutBodyIsWrittenLeavesTheOutcomeKnown(VertxTestContext testContext) {
    StallingOpener opener = new StallingOpener(3);
    S3ClientImpl client = client();
    Future<String> upload = tempFile("abc").compose(path -> client.putFile("bucket", "k", path, null, 4, 2, opener));
    opener.firstByte.future()
      .compose(v -> client.close())
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertTrue(upload.failed());
        S3ClientException failure = assertInstanceOf(S3ClientException.class, upload.cause());
        assertEquals("The S3 client was closed during the upload", failure.getMessage());
        assertFalse(failure.isOutcomeUnknown(), "1 byte of 3 written");
        assertEquals(List.of(), descriptions());
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * Closing the client once a file's single PutObject has its whole body written, while it waits
   * for its response, leaves the outcome unknown: the server may have stored the object.
   */
  @Test
  void closingTheClientOnceASinglePutBodyIsWrittenLeavesTheOutcomeUnknown(VertxTestContext testContext) {
    responder.set(c -> c.method == HttpMethod.PUT ? Promise.<Reply>promise().future() : s3(c));
    Future<Captured> putSent = arrival("PUT /bucket/k abc");
    RecordingOpener opener = new RecordingOpener();
    S3ClientImpl client = client();
    Future<String> upload = tempFile("abc").compose(path -> client.putFile("bucket", "k", path, null, 4, 2, opener));
    putSent
      .compose(v -> client.close())
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertTrue(upload.failed());
        S3ClientException failure = assertInstanceOf(S3ClientException.class, upload.cause());
        assertEquals("The S3 client was closed during the upload", failure.getMessage());
        assertTrue(failure.isOutcomeUnknown(), "sent, and its result unread");
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * An empty file's PutObject isn't reset when the client closes: once the close grace (shortened
   * here) has passed, the transport closes, which fails it. Its outcome is unknown: it was sent,
   * and its result never read.
   */
  @Test
  void closingTheClientDuringAnEmptyFilesSentPutLeavesTheOutcomeUnknown(VertxTestContext testContext) {
    responder.set(c -> c.method == HttpMethod.PUT ? Promise.<Reply>promise().future() : s3(c));
    Future<Captured> putSent = arrival("PUT /bucket/k ");
    RecordingOpener opener = new RecordingOpener();
    S3ClientImpl client = new S3ClientImpl(vertx, stubOptions(), 50);
    Future<String> upload = tempFile("").compose(path -> client.putFile("bucket", "k", path, null, 4, 2, opener));
    putSent
      .compose(v -> client.close())
      .compose(v -> upload.transform(ar -> Future.<Void>succeededFuture()))
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, upload.cause());
        assertTrue(failure.getMessage().startsWith("S3 request failed: "), failure.getMessage());
        assertTrue(failure.isOutcomeUnknown(), "sent, and its result unread");
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * A file that fails before its single PutObject has its whole body written leaves the outcome
   * known: a PUT reset before its Content-Length is met can't be stored. Over plain HTTP the third
   * open is the send handle, after the check and the hash pass; it fails after 1 byte of 3, so the
   * stub never gets the whole request.
   */
  @Test
  void aFileFailingBeforeItsSinglePutBodyIsWrittenLeavesTheOutcomeKnown(VertxTestContext testContext) {
    FailingOpener opener = new FailingOpener(3);
    tempFile("abc")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 2, opener))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
        assertTrue(failure.getMessage().endsWith(" failed: disk failed"), failure.getMessage());
        assertInstanceOf(IOException.class, failure.getCause());
        assertFalse(failure.isOutcomeUnknown(), "1 byte of 3 written");
        assertEquals(List.of(), descriptions());
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * A file that fails once its single PutObject has its whole body written, before the response,
   * leaves the outcome unknown: the server may have stored the object. The send handle (the third
   * open) delivers all 3 bytes, then fails instead of ending, once the stub has the whole request;
   * the stub never answers.
   */
  @Test
  void aFileFailingOnceItsSinglePutBodyIsWrittenLeavesTheOutcomeUnknown(VertxTestContext testContext) {
    responder.set(c -> c.method == HttpMethod.PUT ? Promise.<Reply>promise().future() : s3(c));
    FailingOpener opener = new FailingOpener(3, arrival("PUT /bucket/k abc"));
    tempFile("abc")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 2, opener))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
        assertTrue(failure.getMessage().endsWith(" failed: disk failed"), failure.getMessage());
        assertInstanceOf(IOException.class, failure.getCause());
        assertTrue(failure.isOutcomeUnknown(), "its whole body written, and its result unread");
        assertEquals(List.of("PUT /bucket/k abc"), descriptions());
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * A file that fails while it is hashed, before its single PutObject is sent, leaves the outcome
   * known.
   */
  @Test
  void aFileFailingWhileItIsHashedLeavesTheOutcomeKnown(VertxTestContext testContext) {
    FailingOpener opener = new FailingOpener(2);
    tempFile("abc")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 2, opener))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
        assertTrue(failure.getMessage().endsWith(" failed: disk failed"), failure.getMessage());
        assertFalse(failure.isOutcomeUnknown(), "nothing sent");
        assertEquals(List.of(), descriptions());
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * A file that fails while a part is sent leaves the outcome known: the upload is aborted. The
   * opens are the check, the hash handles of parts 1 and 2, then their send handles, which fail
   * after 1 byte of 4, so the stub never gets a whole part.
   */
  @Test
  void aFileFailingWhileAPartIsSentLeavesTheOutcomeKnownAndAborts(VertxTestContext testContext) {
    FailingOpener opener = new FailingOpener(4);
    tempFile("abcdefghij")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 3, opener))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
        assertTrue(failure.getMessage().endsWith(" failed: disk failed"), failure.getMessage());
        assertFalse(failure.isOutcomeUnknown(), "aborted");
        assertEquals(List.of("POST /bucket/k?uploads= ", "DELETE /bucket/k?uploadId=up-1 "),
          descriptionsWithoutBodies(0));
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * A file that can't be opened for its third part fails the upload with an S3ClientException,
   * and an abort that fails too is attached to that exception as suppressed, not to its cause. The
   * stub holds parts 1 and 2 until both have arrived and the test has deleted the file, so the open
   * of part 3, which waits for a free slot, fails; the abort gets a 500.
   */
  @Test
  void aFileUploadsFailedAbortIsAttachedToTheExceptionItFailsWith(VertxTestContext testContext) {
    Promise<Void> deleted = Promise.promise();
    responder.set(c -> {
      if (c.method == HttpMethod.PUT) {
        return deleted.future().compose(v -> s3(c));
      }
      return c.method == HttpMethod.DELETE
        ? Future.succeededFuture(new Reply(500, "<Error><Code>InternalError</Code><Message>abort</Message></Error>"))
        : s3(c);
    });
    Future<Captured> part1 = arrival("PUT /bucket/k?partNumber=1&");
    Future<Captured> part2 = arrival("PUT /bucket/k?partNumber=2&");
    RecordingOpener opener = new RecordingOpener();
    tempFile("abcdefghij")
      .compose(path -> {
        Future<String> upload = client().putFile("bucket", "k", path, null, 4, 3, opener);
        Future.all(part1, part2).compose(v -> vertx.fileSystem().delete(path)).onComplete(deleted);
        return upload;
      })
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
        assertFalse(failure.isOutcomeUnknown(), "no completion was sent: nothing stored");
        assertEquals(1, failure.getSuppressed().length, "the abort's failure");
        S3ServiceException abort = assertInstanceOf(S3ServiceException.class, failure.getSuppressed()[0]);
        assertEquals(500, abort.getStatusCode());
        assertEquals("InternalError", abort.getErrorCode());
        assertEquals(0, failure.getCause().getSuppressed().length, "attached once, to the failure");
        List<String> sent = descriptionsWithoutBodies(0);
        assertEquals(4, sent.size(), sent::toString);
        assertEquals("POST /bucket/k?uploads= ", sent.get(0));
        // Parts 1 and 2 are sent in parallel, so the stub may see them in either order
        assertEquals(Set.of("PUT /bucket/k?partNumber=1&uploadId=up-1 ", "PUT /bucket/k?partNumber=2&uploadId=up-1 "),
          Set.copyOf(sent.subList(1, 3)));
        assertEquals("DELETE /bucket/k?uploadId=up-1 ", sent.get(3));
        // The check, then a hash and a send handle for parts 1 and 2; the hash open of part 3 failed
        assertEquals(6, opener.opened.get(), "opens");
        assertEquals(5, opener.closed.get(), "every handle opened was closed");
        testContext.completeNow();
      })));
  }

  /**
   * A file part answered without an ETag fails the upload, which is aborted: the outcome is known.
   * Part 1's reply waits until part 2, answered as usual, has arrived, so both parts reach the stub
   * before the upload fails.
   */
  @Test
  void aFilePartWithoutAnETagFailsAndAborts(VertxTestContext testContext) {
    Future<Captured> part2Sent = arrival("PUT /bucket/k?partNumber=2&");
    responder.set(c -> c.describe().startsWith("PUT /bucket/k?partNumber=1&")
      ? part2Sent.map(v -> new Reply(200, "")) : s3(c));
    RecordingOpener opener = new RecordingOpener();
    tempFile("abcdefghij")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 2, opener))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
        assertEquals("UploadPart response without an ETag (part 1)", failure.getMessage());
        assertFalse(failure.isOutcomeUnknown(), "aborted");
        List<String> sent = descriptionsWithoutBodies(0);
        assertEquals(4, sent.size(), sent::toString);
        assertEquals("POST /bucket/k?uploads= ", sent.get(0));
        assertEquals("DELETE /bucket/k?uploadId=up-1 ", sent.get(3));
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * An abort the server never answers holds closing the client for the close grace at most
   * (shortened here): the transport is then closed, which fails the abort, attached to the upload's
   * failure as suppressed. The abort is sent, because a part failed, before the client closes.
   */
  @Test
  void anUnansweredAbortHoldsTheCloseForTheGraceAtMost(VertxTestContext testContext) {
    responder.set(StreamingUploadStubTest::partFailsAndAbortHangs);
    Future<Captured> abortSent = arrival("DELETE /bucket/k?uploadId=up-1");
    RecordingOpener opener = new RecordingOpener();
    S3ClientImpl client = new S3ClientImpl(vertx, stubOptions(), 50);
    Future<String> upload = tempFile("abcdefghijkl").compose(path -> client.putFile("bucket", "k", path, null, 4, 3, opener));
    abortSent
      .compose(v -> client.close())
      .compose(v -> upload.transform(ar -> Future.<Void>succeededFuture()))
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertFailedWithUnfinishedAbort(upload);
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  @Test
  void undeployDuringAnUnansweredAbortCompletesOnAnEventLoop(VertxTestContext testContext) {
    undeployDuringAnUnansweredAbort(ThreadingModel.EVENT_LOOP, testContext);
  }

  @Test
  void undeployDuringAnUnansweredAbortCompletesOnAWorker(VertxTestContext testContext) {
    undeployDuringAnUnansweredAbort(ThreadingModel.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void undeployDuringAnUnansweredAbortCompletesOnAVirtualThread(VertxTestContext testContext) {
    undeployDuringAnUnansweredAbort(ThreadingModel.VIRTUAL_THREAD, testContext);
  }

  /**
   * Undeploying the verticle that created the client while its abort is unanswered completes on
   * every threading model once the close grace (shortened here) has passed: the transport is then
   * closed, which ends the abort, attached to the upload's failure as suppressed.
   */
  private void undeployDuringAnUnansweredAbort(ThreadingModel threadingModel, VertxTestContext testContext) {
    responder.set(StreamingUploadStubTest::partFailsAndAbortHangs);
    Future<Captured> abortSent = arrival("DELETE /bucket/k?uploadId=up-1");
    RecordingOpener opener = new RecordingOpener();
    Promise<String> upload = Promise.promise();
    tempFile("abcdefghijkl")
      .compose(path -> vertx.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> start() throws Exception {
          new S3ClientImpl(vertx, stubOptions(), 50).putFile("bucket", "k", path, null, 4, 3, opener).onComplete(upload);
          return super.start();
        }
      }, new DeploymentOptions().setThreadingModel(threadingModel)))
      .compose(id -> abortSent.compose(v -> vertx.undeploy(id)))
      .compose(v -> upload.future().transform(ar -> Future.<Void>succeededFuture()))
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertFailedWithUnfinishedAbort(upload.future());
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /**
   * Closing the client in a verticle that is then undeployed within the close grace (shortened
   * here) still ends the close at the grace: the grace is a Vert.x {@code Timer}, which the
   * undeploy doesn't cancel. A {@code setTimer} timer would be cancelled with the verticle's
   * context, and the close would wait for the unanswered abort forever. Both calls are made in one
   * task on the verticle's event loop, so the stop and context close that the undeploy queues on
   * that event loop run before the grace timer can, whatever the timing. The undeploy doesn't wait
   * for the close, because an explicit close unregisters the client from its verticle first.
   */
  @Test
  void closingInAVerticleUndeployedWithinTheGraceEndsAtTheGrace(VertxTestContext testContext) {
    long grace = 50;
    responder.set(StreamingUploadStubTest::partFailsAndAbortHangs);
    Future<Captured> abortSent = arrival("DELETE /bucket/k?uploadId=up-1");
    RecordingOpener opener = new RecordingOpener();
    AtomicReference<S3ClientImpl> client = new AtomicReference<>();
    AtomicReference<Context> verticleContext = new AtomicReference<>();
    Promise<String> upload = Promise.promise();
    AtomicLong closeNanos = new AtomicLong();
    tempFile("abcdefghijkl")
      .compose(path -> vertx.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> start() throws Exception {
          verticleContext.set(context);
          client.set(new S3ClientImpl(vertx, stubOptions(), grace));
          client.get().putFile("bucket", "k", path, null, 4, 3, opener).onComplete(upload);
          return super.start();
        }
      }))
      .compose(id -> abortSent.map(sent -> id))
      .compose(id -> {
        Promise<Void> closedAndUndeployed = Promise.promise();
        verticleContext.get().runOnContext(v -> {
          long start = System.nanoTime();
          Future<Void> closed = client.get().close().andThen(ar -> closeNanos.set(System.nanoTime() - start));
          Future<Void> undeployed = vertx.undeploy(id);
          Future.all(closed, undeployed).<Void>mapEmpty().onComplete(closedAndUndeployed);
        });
        return closedAndUndeployed.future();
      })
      .compose(v -> upload.future().transform(ar -> Future.<Void>succeededFuture()))
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        long closeMillis = TimeUnit.NANOSECONDS.toMillis(closeNanos.get());
        assertTrue(closeMillis >= grace, () -> "the close ended at the grace, not after " + closeMillis + " ms");
        assertTrue(client.get().transport().isClosed(), "the transport is closed, with its scope");
        assertFailedWithUnfinishedAbort(upload.future());
        assertEquals(opener.opened.get(), opener.closed.get());
        testContext.completeNow();
      })));
  }

  /** Part 1 fails at once; part 2 and the abort are never answered. */
  private static Future<Reply> partFailsAndAbortHangs(Captured c) {
    if (c.describe().startsWith("PUT /bucket/k?partNumber=1&")) {
      return Future.succeededFuture(new Reply(500, "<Error><Code>InternalError</Code></Error>"));
    }
    return c.method == HttpMethod.DELETE || c.uri.contains("partNumber=") ? Promise.<Reply>promise().future() : s3(c);
  }

  /** The upload failed with part 1's error, and the abort, cut off by the close, is attached to it. */
  private static void assertFailedWithUnfinishedAbort(Future<String> upload) {
    S3ServiceException failure = assertInstanceOf(S3ServiceException.class, upload.cause());
    assertEquals("InternalError", failure.getErrorCode());
    assertEquals(1, failure.getSuppressed().length, "the abort's failure");
    // The abort was sent and its result never read: the multipart upload may still be there
    assertTrue(assertInstanceOf(S3ClientException.class, failure.getSuppressed()[0]).isOutcomeUnknown());
  }

  /**
   * Memory stays at a few chunks: against a server that stops reading, the 64 MiB range is paused
   * long before it has been read, because nothing but the sockets and the write queue hold it.
   * Closing the client then completes, and every file handle is closed. The server is an HTTP
   * server that pauses every request, so the leak check also covers the body it had queued when
   * its connection closes (Vert.x issue #6589, fixed in Vert.x 5.2.4).
   * <p>
   * The socket buffers are fixed, so the client's socket, the server's socket and the paused server
   * hold less than {@link #STALL_HELD} together, and the file is read in chunks of
   * {@link #STALL_CHUNK}, more than that: from the first chunk on, bytes stay queued in the client,
   * whatever the timing. Closing the client resets the request, whose queued bytes are never
   * written here, and closes its connection: {@code close()} completes, with no idle timeout set
   * (Vert.x issue #6614, fixed in Vert.x 5.2.5; with 5.2.4, the connection stayed open, and closing
   * waited for it, until an idle timeout or the server closed it).
   */
  @Test
  void aStalledServerPausesTheFileInsteadOfBuffering(VertxTestContext testContext) {
    int size = 64 * 1024 * 1024;
    RecordingOpener opener = new RecordingOpener(vertx, STALL_CHUNK);
    stalledServer(vertx)
      .compose(server -> tempFile(new byte[size]).compose(path -> {
        S3ClientImpl client = stalledClient(vertx, server.actualPort());
        Future<String> upload = client.putFile("bucket", "k", path, null, 128 * 1024 * 1024, 2, opener);
        return opener.stopped.future()
          .compose(v -> client.close())
          .compose(v -> upload.transform(ar -> Future.<Void>succeededFuture()))
          .onSuccess(v -> testContext.verify(() -> {
            assertTrue(opener.readWhenStopped.get() < size / 2,
              "read " + opener.readWhenStopped.get() + " of " + size + " bytes before pausing");
            assertInstanceOf(S3ClientException.class, upload.cause());
            assertEquals(opener.opened.get(), opener.closed.get(), "file handles closed");
          }))
          .eventually(() -> server.close());
      }))
      .onComplete(testContext.succeedingThenComplete());
  }

  /**
   * Closing the client during an upload stuck on a server that stopped reading completes and
   * releases the upload's connection, counted through Vert.x's metrics SPI, and its file handles.
   * Same server, buffers and chunks as {@link #aStalledServerPausesTheFileInsteadOfBuffering}, and
   * no idle timeout: closing the client closes the connection. Vert.x reports a closed connection
   * to the metrics once Netty reports its channel inactive, which can be after {@code close()} has
   * completed, so the test waits for the report. The metered {@code Vertx} is
   * closed last, and its close Future is listened to directly: it completes on a thread of its own,
   * after the instance's contexts are gone.
   */
  @Test
  void closingTheClientReleasesTheConnectionOfAStalledUpload(VertxTestContext testContext) {
    ConnectionCount connections = new ConnectionCount();
    Vertx metered = Vertx.builder().with(new VertxOptions().setMetricsOptions(new MetricsOptions().setEnabled(true)))
      .withMetrics(connections).build();
    RecordingOpener opener = new RecordingOpener(metered, STALL_CHUNK);
    stalledServer(metered)
      .compose(server -> tempFile(new byte[64 * 1024 * 1024]).compose(path -> {
        S3ClientImpl client = stalledClient(metered, server.actualPort());
        Future<String> upload = client.putFile("bucket", "k", path, null, 128 * 1024 * 1024, 2, opener);
        return opener.stopped.future()
          .compose(v -> client.close())
          .compose(v -> upload.transform(ar -> connections.allClosed.future()))
          .onSuccess(v -> testContext.verify(() -> {
            assertEquals(1, connections.opened.get(), "connections opened");
            assertEquals(0, connections.open.get(), "connections open");
            assertInstanceOf(S3ClientException.class, upload.cause());
            assertEquals(opener.opened.get(), opener.closed.get(), "file handles closed");
          }))
          .eventually(() -> server.close());
      }))
      .onComplete(outcome -> metered.close().onComplete(closed -> {
        if (outcome.failed()) {
          testContext.failNow(outcome.cause());
        } else if (closed.failed()) {
          testContext.failNow(closed.cause());
        } else {
          testContext.completeNow();
        }
      }));
  }

  /**
   * Closing the client while a file's single PutObject is stuck on a server that stopped reading
   * leaves the outcome known, on every kind of caller: its whole body had been handed to the
   * transport when the close started, but the reset fails the write that completed it before it
   * fails the request, so the server never got the body whole. The outcome is decided when the PUT
   * settles, as for every request. The server, buffers and chunks of
   * {@link #aStalledServerPausesTheFileInsteadOfBuffering}, with an 8 MiB file: its first chunk
   * fills the sockets, and the other seven, fewer than the 16 messages after which Vert.x reports
   * its write queue full, stay queued in the client, so the file is never paused, and the close
   * comes once the PUT's send handle has delivered every byte, whatever the timing.
   */
  @Test
  void closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnownOnAnEventLoop(VertxTestContext testContext) {
    closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnown(CallerKind.EVENT_LOOP, testContext);
  }

  @Test
  void closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnownOnAWorker(VertxTestContext testContext) {
    closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnown(CallerKind.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnownOnAVirtualThread(VertxTestContext testContext) {
    closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnown(CallerKind.VIRTUAL_THREAD, testContext);
  }

  @Test
  void closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnownOnANonVertxThread(VertxTestContext testContext) {
    closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnown(CallerKind.NON_VERTX_THREAD, testContext);
  }

  private void closingTheClientWhileASinglePutBodyIsStuckLeavesTheOutcomeKnown(CallerKind kind,
                                                                               VertxTestContext testContext) {
    int size = 8 * 1024 * 1024;
    RecordingOpener opener = new RecordingOpener(vertx, STALL_CHUNK, size);
    stalledServer(vertx)
      .compose(server -> tempFile(new byte[size])
        .compose(path -> CallerContext.deploy(vertx, kind).compose(caller -> {
          S3ClientImpl client = stalledClient(vertx, server.actualPort());
          Future<String> upload = caller.assertCompletesOnCallerContext(
            context -> client.putFile("bucket", "k", path, null, size, 2, opener));
          return opener.handedOver.future()
            .compose(v -> client.close())
            .compose(v -> upload.transform(ar -> Future.<Void>succeededFuture()))
            .onSuccess(v -> testContext.verify(() -> {
              S3ClientException failure = assertInstanceOf(S3ClientException.class, upload.cause());
              assertEquals("The S3 client was closed during the upload", failure.getMessage());
              assertFalse(failure.isOutcomeUnknown(), "the write that completed the body failed first");
              assertEquals(opener.opened.get(), opener.closed.get(), "file handles closed");
            }))
            .eventually(caller::undeploy);
        }))
        .eventually(() -> server.close()))
      .onComplete(testContext.succeedingThenComplete());
  }

  /** The client's socket send buffer in the stalled-server tests. */
  private static final int STALL_CLIENT_BUFFER = 64 * 1024;
  /** The server's socket receive buffer in the stalled-server tests, also the most it reads at a time. */
  private static final int STALL_SERVER_BUFFER = 4 * 1024;
  /**
   * More than the client's socket, the server's socket and the paused server hold together in the
   * stalled-server tests: twice each socket buffer (Linux doubles the size asked for), and the
   * reads a paused Vert.x HTTP server still queues before it stops reading: 16 for the request,
   * then reads in rounds of at most 16 until at least 8 more wait, so at most 39 of at most
   * {@link #STALL_SERVER_BUFFER}; about 300 KiB in all.
   */
  private static final int STALL_HELD = 512 * 1024;
  /** File chunk size for the stalled-server tests: more than {@link #STALL_HELD}. */
  private static final int STALL_CHUNK = 1024 * 1024;

  /**
   * An HTTP server that pauses every request, with a fixed receive buffer: it stops reading once a
   * few reads are queued (see {@link #STALL_HELD}).
   */
  private static Future<HttpServer> stalledServer(Vertx vertx) {
    return vertx.createHttpServer(new HttpServerOptions().setReceiveBufferSize(STALL_SERVER_BUFFER))
      .requestHandler(HttpServerRequest::pause).listen(0, "localhost");
  }

  private static S3ClientImpl stalledClient(Vertx vertx, int port) {
    return (S3ClientImpl) S3Client.create(vertx, new S3ClientOptions()
      .setEndpoint("http://localhost:" + port).setRegion("test-west-1")
      .setCredentials(new S3Credentials("AKIDEXAMPLE", "secret"))
      .setHttpClientOptions(new HttpClientOptions().setSendBufferSize(STALL_CLIENT_BUFFER)));
  }

  @Test
  void missingFileOrDirectoryFailsWithoutOpeningOrSending(VertxTestContext testContext) {
    RecordingOpener opener = new RecordingOpener();
    S3ClientImpl client = client();
    client.putFile("bucket", "k", "/no/such/file-" + System.nanoTime(), null, 4, 2, opener)
      .transform(missing -> {
        testContext.verify(() -> {
          assertFalse(assertInstanceOf(S3ClientException.class, missing.cause()).isOutcomeUnknown(), "nothing sent");
          assertTrue(missing.cause().getMessage().startsWith("Cannot read the file /no/such/file-"), missing.cause().getMessage());
        });
        return vertx.fileSystem().createTempDirectory("vertx-s3-dir-");
      })
      .compose(dir -> client.putFile("bucket", "k", dir, null, 4, 2, opener).transform(Future::succeededFuture)
        .compose(directory -> vertx.fileSystem().delete(dir).map(directory)))
      .onComplete(testContext.succeeding(directory -> testContext.verify(() -> {
        assertFalse(assertInstanceOf(S3ClientException.class, directory.cause()).isOutcomeUnknown(), "nothing sent");
        assertTrue(directory.cause().getMessage().startsWith("Not a regular file: "), directory.cause().getMessage());
        assertEquals(0, opener.opened.get());
        assertEquals(List.of(), descriptions());
        testContext.completeNow();
      })));
  }

  @Test
  void invalidArgumentsFailBeforeTheFileIsRead(VertxTestContext testContext) {
    RecordingOpener opener = new RecordingOpener();
    client().putFile("Bad_Bucket", "k", "/etc/hostname", null, 4, 2, opener)
      .compose(none -> client().putFile("bucket", "k", "", null, 4, 2, opener))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        assertFalse(assertInstanceOf(S3ClientException.class, e).isOutcomeUnknown(), "nothing sent");
        assertEquals(0, opener.opened.get());
        assertEquals(List.of(), descriptions());
        testContext.completeNow();
      })));
  }

  /**
   * A file over 5 TiB, the largest S3 object, fails before it is opened, with nothing sent. The
   * file is sparse: it takes a block of disk, on file systems that support sparse files.
   */
  @Test
  void aFileOverFiveTebibytesFailsWithoutOpeningOrSending(VertxTestContext testContext) throws IOException {
    Path dir = Files.createTempDirectory("vertx-s3-sparse-");
    dir.toFile().deleteOnExit();
    Path file = dir.resolve("huge.bin");
    file.toFile().deleteOnExit();
    try (SeekableByteChannel channel = Files.newByteChannel(file, StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE, StandardOpenOption.SPARSE)) {
      channel.position(MultipartRequests.MAX_OBJECT_SIZE).write(ByteBuffer.wrap(new byte[] {1}));
    }
    RecordingOpener opener = new RecordingOpener();
    client().putFile("bucket", "k", file.toString(), null, 4, 2, opener)
      .transform(Future::succeededFuture)
      .compose(result -> vertx.fileSystem().deleteRecursive(dir.toString()).map(result))
      .onComplete(testContext.succeeding(result -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, result.cause());
        assertEquals("The file is larger than 5 TiB, the largest S3 object: " + file, failure.getMessage());
        assertFalse(failure.isOutcomeUnknown(), "nothing sent");
        assertEquals(0, opener.opened.get());
        assertEquals(List.of(), descriptions());
        testContext.completeNow();
      })));
  }

  /** A file that can't be opened fails before any request: the check's open is the only one. */
  @Test
  void aFileThatCannotBeOpenedFailsWithoutSending(VertxTestContext testContext) {
    AtomicInteger opens = new AtomicInteger();
    tempFile("abc")
      .compose(path -> client().putFile("bucket", "k", path, null, 4, 2, file -> {
        opens.incrementAndGet();
        return Future.failedFuture(new AccessDeniedException(file));
      }))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
        assertTrue(failure.getMessage().startsWith("Cannot open the file "), failure.getMessage());
        assertInstanceOf(AccessDeniedException.class, failure.getCause());
        assertFalse(failure.isOutcomeUnknown(), "nothing sent");
        assertEquals(1, opens.get());
        assertEquals(List.of(), descriptions());
        testContext.completeNow();
      })));
  }

  /**
   * A client closed while its file is checked fails the upload where it would start, with nothing
   * sent: the check's open completes only once the client is closed.
   */
  @Test
  void aClientClosedWhileItsFileIsCheckedFailsBeforeSending(VertxTestContext testContext) {
    S3ClientImpl client = client();
    RecordingOpener files = new RecordingOpener();
    tempFile("abc")
      .compose(path -> client.putFile("bucket", "k", path, null, 4, 2,
        file -> client.close().compose(v -> files.apply(file))))
      .onComplete(testContext.failing(e -> testContext.verify(() -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, e);
        assertEquals("The S3 client is closed", failure.getMessage());
        assertFalse(failure.isOutcomeUnknown(), "nothing sent");
        assertEquals(1, files.opened.get());
        assertEquals(1, files.closed.get());
        assertEquals(List.of(), descriptions());
        testContext.completeNow();
      })));
  }

  // --- undeploy and Vert.x close -------------------------------------------------------------------
  // The client's HTTP client is registered with a scope of its own, so undeploying the verticle
  // that created the client, or closing Vert.x, closes the client while its HTTP client is still
  // open, and the uploads in progress are aborted. These five tests are part of the internal API
  // re-check on every Vert.x bump (AGENTS.md).

  @Test
  void undeployAbortsTheUploadInProgressOnAnEventLoop(VertxTestContext testContext) {
    undeployAbortsTheUploadInProgress(ThreadingModel.EVENT_LOOP, testContext);
  }

  @Test
  void undeployAbortsTheUploadInProgressOnAWorker(VertxTestContext testContext) {
    undeployAbortsTheUploadInProgress(ThreadingModel.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void undeployAbortsTheUploadInProgressOnAVirtualThread(VertxTestContext testContext) {
    undeployAbortsTheUploadInProgress(ThreadingModel.VIRTUAL_THREAD, testContext);
  }

  /**
   * Undeploying the verticle that created the client aborts its streamed upload in progress, as
   * closing the client does: the abort reaches the server and succeeds, and the client's transport
   * is closed once the undeploy has completed.
   */
  private void undeployAbortsTheUploadInProgress(ThreadingModel threadingModel, VertxTestContext testContext) {
    responder.set(StreamingUploadStubTest::partOneHangs);
    Future<Captured> part1Sent = arrival("PUT /bucket/k?partNumber=1&");
    Future<Captured> abortSent = arrival("DELETE /bucket/k?uploadId=up-1");
    AtomicReference<S3ClientImpl> client = new AtomicReference<>();
    AtomicReference<ScriptedReadStream> source = new AtomicReference<>();
    Promise<String> upload = Promise.promise();
    vertx.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> start() throws Exception {
          client.set(new S3ClientImpl(vertx, stubOptions()));
          source.set(new ScriptedReadStream(context));
          upload(client.get(), source.get(), null, 4).onComplete(upload);
          return super.start();
        }
      }, new DeploymentOptions().setThreadingModel(threadingModel))
      .compose(id -> source.get().emit("abcd").compose(v -> source.get().emit("e")).compose(v -> part1Sent)
        .compose(v -> vertx.undeploy(id)))
      .compose(v -> upload.future().transform(ar -> Future.<Void>succeededFuture()))
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertTrue(client.get().transport().isClosed(), "the transport is closed");
        assertAbortedOnClose(upload.future(), abortSent);
        testContext.completeNow();
      })));
  }

  /**
   * Closing Vert.x undeploys the verticle that created the client, which aborts its streamed
   * upload in progress: the abort reaches the server and succeeds, and the client's transport is
   * closed. The checks run when {@code Vertx.close()} has completed, on its own thread: the closed
   * instance can no longer deliver Future callbacks.
   */
  @Test
  void closingVertxAbortsTheUploadOfAClientCreatedInAVerticle(VertxTestContext testContext) {
    responder.set(StreamingUploadStubTest::partOneHangs);
    Future<Captured> part1Sent = arrival("PUT /bucket/k?partNumber=1&");
    Future<Captured> abortSent = arrival("DELETE /bucket/k?uploadId=up-1");
    Vertx other = Vertx.vertx();
    AtomicReference<S3ClientImpl> client = new AtomicReference<>();
    AtomicReference<ScriptedReadStream> source = new AtomicReference<>();
    Promise<String> upload = Promise.promise();
    other.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> start() throws Exception {
          client.set(new S3ClientImpl(vertx, stubOptions()));
          source.set(new ScriptedReadStream(context));
          upload(client.get(), source.get(), null, 4).onComplete(upload);
          return super.start();
        }
      })
      .compose(id -> source.get().emit("abcd").compose(v -> source.get().emit("e")).compose(v -> part1Sent))
      .onComplete(sent -> other.close().onComplete(closed -> testContext.verify(() -> {
        assertTrue(sent.succeeded(), "part 1 sent");
        assertTrue(closed.succeeded(), "Vert.x closed");
        assertTrue(client.get().transport().isClosed(), "the transport is closed");
        assertAbortedOnClose(upload.future(), abortSent);
        testContext.completeNow();
      })));
  }

  /**
   * Closing Vert.x closes a client created outside any verticle, which aborts its streamed upload
   * in progress: the abort reaches the server and succeeds, and the client's transport is closed.
   */
  @Test
  void closingVertxAbortsTheUploadOfAClientCreatedOutsideAVerticle(VertxTestContext testContext) {
    responder.set(StreamingUploadStubTest::partOneHangs);
    Future<Captured> part1Sent = arrival("PUT /bucket/k?partNumber=1&");
    Future<Captured> abortSent = arrival("DELETE /bucket/k?uploadId=up-1");
    Vertx other = Vertx.vertx();
    S3ClientImpl client = new S3ClientImpl(other, stubOptions());
    ScriptedReadStream source = new ScriptedReadStream(other.getOrCreateContext());
    Future<String> upload = upload(client, source, null, 4);
    source.emit("abcd").compose(v -> source.emit("e")).compose(v -> part1Sent)
      .onComplete(sent -> other.close().onComplete(closed -> testContext.verify(() -> {
        assertTrue(sent.succeeded(), "part 1 sent");
        assertTrue(closed.succeeded(), "Vert.x closed");
        assertTrue(client.transport().isClosed(), "the transport is closed");
        assertAbortedOnClose(upload, abortSent);
        testContext.completeNow();
      })));
  }

  /** Part 1 is never answered; everything else, the abort included, is answered at once. */
  private static Future<Reply> partOneHangs(Captured c) {
    return c.describe().startsWith("PUT /bucket/k?partNumber=1&") ? Promise.<Reply>promise().future() : s3(c);
  }

  /** The upload failed because its client closed; its abort reached the server and succeeded. */
  private static void assertAbortedOnClose(Future<String> upload, Future<Captured> abortSent) {
    assertTrue(abortSent.succeeded(), "the abort reached the server");
    assertTrue(upload.failed(), "the upload failed");
    S3ClientException failure = assertInstanceOf(S3ClientException.class, upload.cause());
    assertEquals("The S3 client was closed during the upload", failure.getMessage());
    assertFalse(failure.isOutcomeUnknown(), "aborted");
    assertEquals(0, failure.getSuppressed().length, () -> "the abort failed: " + failure.getSuppressed()[0]);
  }

  // --- helpers -------------------------------------------------------------------------------------

  /** A destination that takes every write at once. */
  private static final class Sink implements WriteStream<Buffer> {
    @Override
    public WriteStream<Buffer> exceptionHandler(Handler<Throwable> handler) {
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
    public WriteStream<Buffer> setWriteQueueMaxSize(int maxSize) {
      return this;
    }

    @Override
    public boolean writeQueueFull() {
      return false;
    }

    @Override
    public WriteStream<Buffer> drainHandler(Handler<Void> handler) {
      return this;
    }
  }

  /** A temporary file with {@code content}, deleted when the JVM exits. */
  private Future<String> tempFile(String content) {
    return tempFile(content.getBytes());
  }

  private Future<String> tempFile(byte[] content) {
    return vertx.fileSystem().createTempFile("vertx-s3-upload-", ".bin")
      .compose(path -> {
        new java.io.File(path).deleteOnExit();
        return vertx.fileSystem().writeFile(path, Buffer.buffer(content)).map(path);
      });
  }

  /** The bodies of the part requests, by part number. */
  private Map<String, String> partBodies() {
    return partRequests().stream().collect(Collectors.toMap(c -> c.query("partNumber"), c -> c.body.toString()));
  }

  /**
   * Opens files for reading like the client does, and records opens, closes, and (per handle) the
   * bytes delivered before its first pause after data: the transport's backpressure pause.
   */
  private class RecordingOpener implements Function<String, Future<AsyncFile>> {
    final AtomicInteger opened = new AtomicInteger();
    final AtomicInteger closed = new AtomicInteger();
    /**
     * Completed the first time a handle the upload paused stops reading: when it is paused after
     * reading something, or closed. That is a handle streaming a range; the one hashing a range
     * over plain HTTP is never paused.
     */
    final Promise<Void> stopped = Promise.promise();
    /** The bytes that handle had read when it stopped, or {@code -1}. */
    final AtomicLong readWhenStopped = new AtomicLong(-1);
    /**
     * Completed once a handle the upload paused has delivered {@code range} bytes, after its
     * handler took the last of them: the transport then has that whole range. Never with a
     * {@code range} of {@code 0}.
     */
    final Promise<Void> handedOver = Promise.promise();
    /** The Vert.x instance that opens the handles. */
    private final Vertx files;
    /** The read buffer size of every handle, or {@code 0} for Vert.x's default. */
    private final int readBufferSize;
    /** The bytes after which a handle the upload paused completes {@link #handedOver}, or {@code 0}. */
    private final long range;

    RecordingOpener() {
      this(vertx, 0);
    }

    RecordingOpener(Vertx files, int readBufferSize) {
      this(files, readBufferSize, 0);
    }

    RecordingOpener(Vertx files, int readBufferSize, long range) {
      this.files = files;
      this.readBufferSize = readBufferSize;
      this.range = range;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Future<AsyncFile> apply(String path) {
      opened.incrementAndGet();
      return files.fileSystem().open(path, new OpenOptions().setRead(true).setWrite(false).setCreate(false))
        .map(file -> {
          if (readBufferSize > 0) {
            file.setReadBufferSize(readBufferSize);
          }
          AtomicLong read = new AtomicLong();
          AtomicBoolean paused = new AtomicBoolean();
          return (AsyncFile) Proxy.newProxyInstance(AsyncFile.class.getClassLoader(), new Class<?>[] {AsyncFile.class},
            (proxy, method, args) -> {
              Object[] actual = args;
              if (method.getName().equals("close") && method.getParameterCount() == 0) {
                closed.incrementAndGet();
                if (paused.get()) {
                  stop(read.get());
                }
              } else if (method.getName().equals("handler") && args[0] != null) {
                Handler<Buffer> handler = (Handler<Buffer>) args[0];
                actual = new Object[] {(Handler<Buffer>) chunk -> {
                  read.addAndGet(chunk.length());
                  handler.handle(chunk);
                  if (range > 0 && paused.get() && read.get() == range) {
                    handedOver.tryComplete();
                  }
                }};
              } else if (method.getName().equals("pause")) {
                paused.set(true);
                if (read.get() > 0) {
                  stop(read.get());
                }
              }
              Object result = method.invoke(file, actual);
              return result == file ? proxy : result;
            });
        });
    }

    private void stop(long read) {
      if (readWhenStopped.compareAndSet(-1, read)) {
        stopped.tryComplete();
      }
    }
  }

  /**
   * Opens files like {@link RecordingOpener}, reading 1 byte at a time; every handle from open
   * number {@code failing} on (counted from 1) fails with "disk failed": right after its first
   * byte or, with {@code atEnd}, instead of ending, once {@code atEnd} completes.
   */
  private class FailingOpener extends RecordingOpener {
    private final int failing;
    private final Future<?> atEnd;

    FailingOpener(int failing) {
      this(failing, null);
    }

    FailingOpener(int failing, Future<?> atEnd) {
      super(vertx, 1);
      this.failing = failing;
      this.atEnd = atEnd;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Future<AsyncFile> apply(String path) {
      boolean fails = opened.get() + 1 >= failing;
      return super.apply(path).map(file -> {
        if (!fails) {
          return file;
        }
        AtomicReference<Handler<Throwable>> onFailure = new AtomicReference<>();
        AtomicBoolean failed = new AtomicBoolean();
        return (AsyncFile) Proxy.newProxyInstance(AsyncFile.class.getClassLoader(), new Class<?>[] {AsyncFile.class},
          (proxy, method, args) -> {
            Object[] actual = args;
            if (method.getName().equals("exceptionHandler")) {
              onFailure.set((Handler<Throwable>) args[0]);
            } else if (method.getName().equals("handler") && args[0] != null && atEnd == null) {
              Handler<Buffer> handler = (Handler<Buffer>) args[0];
              actual = new Object[] {(Handler<Buffer>) chunk -> {
                handler.handle(chunk);
                if (failed.compareAndSet(false, true)) {
                  onFailure.get().handle(new IOException("disk failed"));
                }
              }};
            } else if (method.getName().equals("endHandler") && args[0] != null && atEnd != null) {
              actual = new Object[] {(Handler<Void>) end -> {
                Context context = Vertx.currentContext();
                atEnd.onComplete(ar -> context.runOnContext(v -> onFailure.get().handle(new IOException("disk failed"))));
              }};
            }
            Object result = method.invoke(file, actual);
            return result == file ? proxy : result;
          });
      });
    }
  }

  /**
   * Opens files like {@link RecordingOpener}, reading 1 byte at a time; every handle from open
   * number {@code stalling} on (counted from 1) stops after its first byte, which completes
   * {@code firstByte}, and never reads on.
   */
  private class StallingOpener extends RecordingOpener {
    private final int stalling;
    final Promise<Void> firstByte = Promise.promise();

    StallingOpener(int stalling) {
      super(vertx, 1);
      this.stalling = stalling;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Future<AsyncFile> apply(String path) {
      boolean stalls = opened.get() + 1 >= stalling;
      return super.apply(path).map(file -> {
        if (!stalls) {
          return file;
        }
        AtomicBoolean stopped = new AtomicBoolean();
        return (AsyncFile) Proxy.newProxyInstance(AsyncFile.class.getClassLoader(), new Class<?>[] {AsyncFile.class},
          (proxy, method, args) -> {
            String name = method.getName();
            if (stopped.get() && (name.equals("resume") || name.equals("fetch"))) {
              return proxy; // nothing makes it read on
            }
            Object[] actual = args;
            if (name.equals("handler") && args[0] != null) {
              Handler<Buffer> handler = (Handler<Buffer>) args[0];
              actual = new Object[] {(Handler<Buffer>) chunk -> {
                stopped.set(true);
                file.pause();
                handler.handle(chunk);
                firstByte.tryComplete();
              }};
            }
            Object result = method.invoke(file, actual);
            return result == file ? proxy : result;
          });
      });
    }
  }


  private S3ClientImpl client() {
    return (S3ClientImpl) S3Client.create(vertx, stubOptions());
  }

  private S3ClientOptions stubOptions() {
    return new S3ClientOptions()
      .setEndpoint("http://localhost:" + http.actualPort())
      .setRegion("test-west-1")
      .setCredentials(new S3Credentials("AKIDEXAMPLE", "secret"));
  }

  /** A source owned by its own context, unlike the caller's. */
  private ScriptedReadStream source() {
    return new ScriptedReadStream(vertx.getOrCreateContext());
  }

  private Future<String> upload(S3Client client, ScriptedReadStream source, S3PutObjectOptions options, int partSize) {
    return upload(client, source, options, partSize, MultipartRequests.MAX_PARTS);
  }

  private Future<String> upload(S3Client client, ScriptedReadStream source, S3PutObjectOptions options, int partSize,
                                int maxParts) {
    return ((S3ClientImpl) client).putObject("bucket", "k", source, options, partSize, maxParts);
  }

  private Future<Captured> arrival(String prefix) {
    Promise<Captured> promise = Promise.promise();
    arrivals.put(prefix, promise);
    return promise.future();
  }

  private List<String> descriptions() {
    synchronized (requests) {
      return requests.stream().map(Captured::describe).collect(Collectors.toList());
    }
  }

  /** The descriptions, with bodies only for the first {@code withBodies} requests. */
  private List<String> descriptionsWithoutBodies(int withBodies) {
    synchronized (requests) {
      List<String> out = new ArrayList<>();
      for (int i = 0; i < requests.size(); i++) {
        Captured c = requests.get(i);
        out.add(i < withBodies && c.method == HttpMethod.PUT ? c.describe() : c.method + " " + c.uri + " ");
      }
      return out;
    }
  }

  /** {@code size} random bytes, the same for the same size. */
  private static byte[] random(int size) {
    byte[] data = new byte[size];
    new Random(size).nextBytes(data);
    return data;
  }

  private List<Captured> partRequests() {
    synchronized (requests) {
      return requests.stream().filter(c -> c.uri.contains("partNumber=")).collect(Collectors.toList());
    }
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

    String describe() {
      return method + " " + uri + " " + body;
    }

    String query(String name) {
      return uri.replaceAll(".*[?&]" + name + "=([^&]*).*", "$1");
    }
  }

  private static final class Reply {
    final int status;
    final String body;
    final Map<String, String> headers = new java.util.LinkedHashMap<>();

    Reply(int status, String body) {
      this.status = status;
      this.body = body;
    }

    Reply header(String name, String value) {
      headers.put(name, value);
      return this;
    }

    boolean closeConnection;

    /** The connection is closed once the whole request is read, instead of a response. */
    static Reply closeConnection() {
      Reply reply = new Reply(0, "");
      reply.closeConnection = true;
      return reply;
    }
  }
}
