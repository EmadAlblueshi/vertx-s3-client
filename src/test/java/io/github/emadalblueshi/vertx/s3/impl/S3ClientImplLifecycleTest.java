package io.github.emadalblueshi.vertx.s3.impl;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.github.emadalblueshi.vertx.s3.NettyLeakCheck;
import io.github.emadalblueshi.vertx.s3.S3Client;
import io.github.emadalblueshi.vertx.s3.S3ClientException;
import io.github.emadalblueshi.vertx.s3.S3ClientOptions;
import io.github.emadalblueshi.vertx.s3.S3CompletedPart;
import io.github.emadalblueshi.vertx.s3.S3Credentials;
import io.github.emadalblueshi.vertx.s3.S3ObjectStream;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.ThreadingModel;
import io.vertx.core.VerticleBase;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.streams.Pipe;
import io.vertx.core.streams.ReadStream;
import io.vertx.core.streams.WriteStream;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;

/**
 * Closing the client's {@code Vertx} runs the close hook, which closes the client's transport.
 * Observed through {@link S3ClientImpl#isClosed()} and {@link Transport#isClosed()}, because a
 * closed Vert.x instance can no longer deliver Future callbacks.
 * <p>
 * A client used after its {@code Vertx} is closed, from a non-Vert.x thread or from a verticle of
 * another {@code Vertx}, completes every call at once and throws none: every operation's Future
 * has failed with "The S3 client is closed", and {@code close()}'s has succeeded, as a later
 * close does. Their listeners can't run, as a closed {@code Vertx} rejects them at once: a known
 * issue (see "Known issues" in {@code docs/REVAMP_PLAN.md}). The same holds for every method of an
 * object stream of that client, and of its pipe: the stream was over before its {@code Vertx}
 * closed, failed by the client's close if nothing else had ended it, and none of them throws.
 * <p>
 * An operation started while the client closes, from a listener that {@code close()} runs before
 * it returns, fails as the client is closed.
 */
@ExtendWith(NettyLeakCheck.class)
@ExtendWith(VertxExtension.class)
class S3ClientImplLifecycleTest {

  /**
   * Every public async method of {@link S3Client}, with arguments that pass its checks, and
   * {@code close} last.
   */
  static final Map<String, Function<S3Client, Future<?>>> METHODS = new LinkedHashMap<>();

  /** Options of a client whose endpoint refuses connections: a request sent fails there. */
  private static final S3ClientOptions OPTIONS = new S3ClientOptions()
    .setEndpoint("http://localhost:1").setRegion("test-west-1").setCredentials(new S3Credentials("a", "b"));

  static {
    METHODS.put("listBuckets", client -> client.listBuckets());
    METHODS.put("createBucket", client -> client.createBucket("bucket"));
    METHODS.put("headBucket", client -> client.headBucket("bucket"));
    METHODS.put("deleteBucket", client -> client.deleteBucket("bucket"));
    METHODS.put("listObjects", client -> client.listObjects("bucket", null));
    METHODS.put("putObject(Buffer)", client -> client.putObject("bucket", "key", Buffer.buffer("x")));
    METHODS.put("putObject(Buffer, options)", client -> client.putObject("bucket", "key", Buffer.buffer("x"), null));
    METHODS.put("putObject(ReadStream)", client -> client.putObject("bucket", "key", new SilentSource()));
    METHODS.put("putObject(ReadStream, options)", client -> client.putObject("bucket", "key", new SilentSource(), null));
    METHODS.put("putFile", client -> client.putFile("bucket", "key", "no-such-file"));
    METHODS.put("putFile(options)", client -> client.putFile("bucket", "key", "no-such-file", null));
    METHODS.put("getObject", client -> client.getObject("bucket", "key"));
    METHODS.put("getObjectStream", client -> client.getObjectStream("bucket", "key"));
    METHODS.put("getObjectStream(range)", client -> client.getObjectStream("bucket", "key", "bytes=0-1"));
    METHODS.put("headObject", client -> client.headObject("bucket", "key"));
    METHODS.put("deleteObject", client -> client.deleteObject("bucket", "key"));
    METHODS.put("copyObject", client -> client.copyObject("bucket", "source", "bucket", "key"));
    METHODS.put("copyObject(options)", client -> client.copyObject("bucket", "source", "bucket", "key", null));
    METHODS.put("createMultipartUpload", client -> client.createMultipartUpload("bucket", "key", null));
    METHODS.put("completeMultipartUpload", client -> client.completeMultipartUpload("bucket", "key", "up-1",
      List.of(new S3CompletedPart(1, "\"e1\""))));
    METHODS.put("abortMultipartUpload", client -> client.abortMultipartUpload("bucket", "key", "up-1"));
    METHODS.put("listParts", client -> client.listParts("bucket", "key", "up-1"));
    METHODS.put("listMultipartUploads", client -> client.listMultipartUploads("bucket", null));
    METHODS.put("close", client -> client.close());
  }

  @Test
  void closingVertxClosesTheClient(VertxTestContext testContext) {
    Vertx other = Vertx.vertx();
    S3ClientImpl client = (S3ClientImpl) S3Client.create(other, OPTIONS);
    assertFalse(client.isClosed());
    other.close().onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      assertTrue(client.isClosed(), "the close hook must have closed the client");
      assertTrue(client.transport().isClosed(), "and its transport, with the HTTP client's own scope");
      testContext.completeNow();
    })));
  }

  // --- a client used after its Vertx is closed: every call completes at once, none throws --------

  /** The methods the tests below call are all of the public async methods. */
  @Test
  void theTestsCallEveryPublicAsyncMethod() {
    long async = java.util.Arrays.stream(S3Client.class.getMethods())
      .filter(method -> Future.class.equals(method.getReturnType()))
      .count();
    assertEquals(async, METHODS.size());
  }

  @Test
  void aClientOfAClosedVertxCompletesEveryCallAtOnceOnANonVertxThread() throws Exception {
    S3Client client = clientOfAClosedVertx();
    assertNull(Vertx.currentContext(), "the test runs on a non-Vert.x thread");
    assertEveryCallCompletedAtOnce(callEveryMethod(client));
  }

  @Test
  void aClientOfAClosedVertxCompletesEveryCallAtOnceOnAnEventLoop(Vertx vertx, VertxTestContext testContext)
    throws Exception {
    fromAVerticle(vertx, ThreadingModel.EVENT_LOOP, testContext);
  }

  @Test
  void aClientOfAClosedVertxCompletesEveryCallAtOnceOnAWorker(Vertx vertx, VertxTestContext testContext)
    throws Exception {
    fromAVerticle(vertx, ThreadingModel.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void aClientOfAClosedVertxCompletesEveryCallAtOnceOnAVirtualThread(Vertx vertx, VertxTestContext testContext)
    throws Exception {
    fromAVerticle(vertx, ThreadingModel.VIRTUAL_THREAD, testContext);
  }

  /** Calls every method from a verticle of the test's {@code Vertx}, then checks what each did. */
  private static void fromAVerticle(Vertx vertx, ThreadingModel threadingModel, VertxTestContext testContext)
    throws Exception {
    S3Client client = clientOfAClosedVertx();
    Map<String, Outcome> outcomes = Collections.synchronizedMap(new LinkedHashMap<>());
    vertx.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> start() throws Exception {
          outcomes.putAll(callEveryMethod(client));
          return super.start();
        }
      }, new DeploymentOptions().setThreadingModel(threadingModel))
      .compose(vertx::undeploy)
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertEveryCallCompletedAtOnce(outcomes);
        testContext.completeNow();
      })));
  }

  /** A client whose {@code Vertx} is closed; waits for the close on the test's own thread. */
  private static S3Client clientOfAClosedVertx() throws Exception {
    Vertx closed = Vertx.vertx();
    S3Client client = S3Client.create(closed, OPTIONS);
    await(closed.close());
    return client;
  }

  /** Calls every method on the current thread, then adds a listener to each Future returned. */
  private static Map<String, Outcome> callEveryMethod(S3Client client) {
    Map<String, Outcome> outcomes = new LinkedHashMap<>();
    METHODS.forEach((name, method) -> {
      Future<?> future;
      try {
        future = method.apply(client);
      } catch (RuntimeException e) {
        outcomes.put(name, new Outcome(e, null, null));
        return;
      }
      RuntimeException listenerRejected = null;
      try {
        future.onComplete(ar -> { });
      } catch (RuntimeException e) {
        listenerRejected = e;
      }
      outcomes.put(name, new Outcome(null, future, listenerRejected));
    });
    return outcomes;
  }

  /** Checks every method, reporting each one that fails a check. */
  private static void assertEveryCallCompletedAtOnce(Map<String, Outcome> outcomes) {
    assertEquals(METHODS.keySet(), outcomes.keySet(), "every method was called");
    assertAll(outcomes.entrySet().stream().map(entry -> () -> {
      String name = entry.getKey();
      Outcome outcome = entry.getValue();
      assertNull(outcome.thrown, () -> name + " threw " + outcome.thrown);
      assertTrue(outcome.future.isComplete(), () -> name + " returned a completed Future");
      if (name.equals("close")) {
        assertTrue(outcome.future.succeeded(), () -> name + " succeeded, as a later close does");
      } else {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, outcome.future.cause(), name);
        assertEquals("The S3 client is closed", failure.getMessage(), name);
        assertFalse(failure.isOutcomeUnknown(), () -> name + ": nothing was sent");
      }
      assertInstanceOf(RejectedExecutionException.class, outcome.listenerRejected,
        () -> name + ": a closed Vertx rejects a listener at once (the known issue)");
    }));
  }

  // --- an operation started while the client closes -----------------------------------------------

  @Test
  void anOperationStartedInsideCloseFailsAsClosedOnAnEventLoop(Vertx vertx, VertxTestContext testContext) {
    startedInsideClose(vertx, ThreadingModel.EVENT_LOOP, testContext);
  }

  @Test
  void anOperationStartedInsideCloseFailsAsClosedOnAWorker(Vertx vertx, VertxTestContext testContext) {
    startedInsideClose(vertx, ThreadingModel.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void anOperationStartedInsideCloseFailsAsClosedOnAVirtualThread(Vertx vertx, VertxTestContext testContext) {
    startedInsideClose(vertx, ThreadingModel.VIRTUAL_THREAD, testContext);
  }

  /**
   * Closing the client fails an upload in progress that has sent nothing yet, on the caller's
   * context: on a verticle's, inside {@code close()}, which also runs the listeners of the
   * upload's Future there, while the client is still closing. Every operation such a listener
   * starts fails at once as the client is closed, before any request: the endpoint refuses
   * connections, which would fail it otherwise, later.
   */
  private static void startedInsideClose(Vertx vertx, ThreadingModel threadingModel, VertxTestContext testContext) {
    Map<String, Future<?>> calls = Collections.synchronizedMap(new LinkedHashMap<>());
    Map<String, Boolean> completedAtOnce = Collections.synchronizedMap(new LinkedHashMap<>());
    AtomicBoolean closing = new AtomicBoolean();
    AtomicBoolean listenerInsideClose = new AtomicBoolean();
    vertx.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> start() {
          S3Client client = S3Client.create(vertx, OPTIONS);
          client.putObject("bucket", "key", new SilentSource()).onComplete(ar -> {
            listenerInsideClose.set(closing.get());
            METHODS.forEach((name, method) -> {
              if (!name.equals("close")) {
                Future<?> future = method.apply(client);
                calls.put(name, future);
                completedAtOnce.put(name, future.isComplete());
              }
            });
          });
          closing.set(true);
          Future<Void> closed = client.close();
          closing.set(false);
          return closed;
        }
      }, new DeploymentOptions().setThreadingModel(threadingModel))
      .compose(vertx::undeploy)
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertTrue(listenerInsideClose.get(), "the upload's listener ran inside close()");
        assertEquals(METHODS.size() - 1, calls.size(), "every operation but close was called");
        assertAll(calls.entrySet().stream().map(call -> () -> {
          String name = call.getKey();
          assertTrue(completedAtOnce.get(name), () -> name + " failed at once");
          S3ClientException failure = assertInstanceOf(S3ClientException.class, call.getValue().cause(), name);
          assertEquals("The S3 client is closed", failure.getMessage(), name);
          assertFalse(failure.isOutcomeUnknown(), () -> name + ": nothing was sent");
        }));
        testContext.completeNow();
      })));
  }

  // --- an object stream of a client whose Vertx is closed: none of its methods throws -------------

  /** How an object stream of a closed {@code Vertx} had come to its end. */
  enum StreamState {
    /** Its body still arriving, failed by the client's close. */
    ARRIVING("The S3 client was closed during the download"),
    /** Its whole body arrived and unread, failed by the client's close. */
    ARRIVED("The S3 client was closed during the download"),
    /** Read to its end before its {@code Vertx} closed. */
    ENDED("The object stream has already ended"),
    /** Cancelled before its {@code Vertx} closed. */
    CANCELLED("The object stream was cancelled");

    /** What {@code collect}, {@code pipeTo} and a pipe's {@code to} fail with. */
    final String failure;

    StreamState(String failure) {
      this.failure = failure;
    }
  }

  /**
   * Every method of {@link S3ObjectStream}, then every method of a {@link Pipe} of it, and a second
   * pipe told not to end its destination on failure. Each returns the Future its method returned,
   * or {@code null} for a method that returns none. The blocking stream is read later, on a plain
   * thread, as Vert.x requires.
   */
  private static final Map<String, Function<StreamCalls, Future<?>>> STREAM_METHODS = new LinkedHashMap<>();

  static {
    STREAM_METHODS.put("metadata", s -> {
      s.metadataReturned = s.stream.metadata() != null;
      return null;
    });
    STREAM_METHODS.put("exceptionHandler", s -> {
      s.stream.exceptionHandler(e -> s.handlersRun.incrementAndGet());
      return null;
    });
    STREAM_METHODS.put("handler", s -> {
      s.stream.handler(chunk -> s.handlersRun.incrementAndGet());
      return null;
    });
    STREAM_METHODS.put("endHandler", s -> {
      s.stream.endHandler(v -> s.handlersRun.incrementAndGet());
      return null;
    });
    STREAM_METHODS.put("pause", s -> {
      s.stream.pause();
      return null;
    });
    STREAM_METHODS.put("resume", s -> {
      s.stream.resume();
      return null;
    });
    STREAM_METHODS.put("fetch", s -> {
      s.stream.fetch(1);
      return null;
    });
    STREAM_METHODS.put("cancel", s -> s.stream.cancel());
    STREAM_METHODS.put("collect", s -> s.stream.collect(Collectors.counting()));
    STREAM_METHODS.put("blockingStream", s -> {
      s.blocking = s.stream.blockingStream();
      return null;
    });
    STREAM_METHODS.put("pipeTo", s -> s.stream.pipeTo(s.pipedTo));
    STREAM_METHODS.put("pipe", s -> {
      s.pipe = s.stream.pipe();
      return null;
    });
    STREAM_METHODS.put("pipe().endOnSuccess", s -> {
      s.pipe.endOnSuccess(true);
      return null;
    });
    STREAM_METHODS.put("pipe().endOnComplete", s -> {
      s.pipe.endOnComplete(true);
      return null;
    });
    STREAM_METHODS.put("pipe().endOnFailure", s -> {
      s.pipe.endOnFailure(true);
      return null;
    });
    STREAM_METHODS.put("pipe().to", s -> s.pipe.to(s.piped));
    STREAM_METHODS.put("pipe().close", s -> {
      s.pipe.close();
      return null;
    });
    STREAM_METHODS.put("pipe().endOnFailure(false).to", s -> s.stream.pipe().endOnFailure(false).to(s.left));
  }

  /** The stream tests call every method of an object stream, and of its pipe. */
  @Test
  void theStreamTestsCallEveryMethodOfAnObjectStreamAndOfItsPipe() {
    String pipe = "pipe().";
    assertEquals(names(S3ObjectStream.class), STREAM_METHODS.keySet().stream()
      .filter(name -> !name.startsWith(pipe)).collect(Collectors.toSet()));
    assertEquals(names(Pipe.class), STREAM_METHODS.keySet().stream()
      .filter(name -> name.startsWith(pipe)).map(name -> name.substring(pipe.length()))
      .filter(name -> !name.contains("(")).collect(Collectors.toSet()));
  }

  private static Set<String> names(Class<?> type) {
    return Arrays.stream(type.getMethods()).map(Method::getName).collect(Collectors.toSet());
  }

  @Test
  void everyMethodOfAnObjectStreamOfAClosedVertxCompletesAtOnceOnANonVertxThread(Vertx vertx) throws Exception {
    HttpServer stub = await(objectStub(vertx));
    try {
      for (StreamState state : StreamState.values()) {
        StreamCalls calls = new StreamCalls(state, streamOfAClosedVertx(state, stub.actualPort()));
        assertNull(Vertx.currentContext(), "the test runs on a non-Vert.x thread");
        calls.callEveryMethod();
        assertEveryStreamCallCompletedAtOnce(calls);
      }
    } finally {
      await(stub.close());
    }
  }

  @Test
  void everyMethodOfAnObjectStreamOfAClosedVertxCompletesAtOnceOnAnEventLoop(Vertx vertx,
                                                                             VertxTestContext testContext)
    throws Exception {
    streamsFromAVerticle(vertx, ThreadingModel.EVENT_LOOP, testContext);
  }

  @Test
  void everyMethodOfAnObjectStreamOfAClosedVertxCompletesAtOnceOnAWorker(Vertx vertx, VertxTestContext testContext)
    throws Exception {
    streamsFromAVerticle(vertx, ThreadingModel.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void everyMethodOfAnObjectStreamOfAClosedVertxCompletesAtOnceOnAVirtualThread(Vertx vertx,
                                                                                VertxTestContext testContext)
    throws Exception {
    streamsFromAVerticle(vertx, ThreadingModel.VIRTUAL_THREAD, testContext);
  }

  /**
   * Calls every method of a stream in each state from a verticle of the test's {@code Vertx}, then
   * checks what each did.
   */
  private static void streamsFromAVerticle(Vertx vertx, ThreadingModel threadingModel, VertxTestContext testContext)
    throws Exception {
    HttpServer stub = await(objectStub(vertx));
    List<StreamCalls> streams = new ArrayList<>();
    for (StreamState state : StreamState.values()) {
      streams.add(new StreamCalls(state, streamOfAClosedVertx(state, stub.actualPort())));
    }
    vertx.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> start() throws Exception {
          streams.forEach(StreamCalls::callEveryMethod);
          return super.start();
        }
      }, new DeploymentOptions().setThreadingModel(threadingModel))
      .compose(vertx::undeploy)
      .eventually(stub::close)
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        streams.forEach(S3ClientImplLifecycleTest::assertEveryStreamCallCompletedAtOnce);
        testContext.completeNow();
      })));
  }

  /**
   * A stub that answers {@code headBucket} with a {@code 200}, and an object with a whole body of
   * 16 KiB, or, for the key {@code arriving}, with a head announcing 1,000,000 bytes and a first
   * chunk of them, withholding the rest.
   */
  private static Future<HttpServer> objectStub(Vertx vertx) {
    return vertx.createHttpServer()
      .requestHandler(request -> {
        if (request.method() == HttpMethod.HEAD) {
          request.response().end();
        } else if (request.path().endsWith("/arriving")) {
          request.response().putHeader("Content-Length", "1000000").write(Buffer.buffer(new byte[1024]));
        } else {
          request.response().end(Buffer.buffer(new byte[16 * 1024]));
        }
      })
      .listen(0, "localhost");
  }

  /**
   * An object stream in {@code state}, of a client whose {@code Vertx} is closed; waits on the
   * test's own thread. Its client has a single pooled connection, which a {@code headBucket} gets
   * only once a stream's whole body has arrived.
   */
  private static S3ObjectStream streamOfAClosedVertx(StreamState state, int port) throws Exception {
    Vertx closed = Vertx.vertx();
    S3ClientOptions options = new S3ClientOptions(OPTIONS).setEndpoint("http://localhost:" + port);
    options.getPoolOptions().setHttp1MaxSize(1);
    S3Client client = S3Client.create(closed, options);
    S3ObjectStream stream = await(client.getObjectStream("bucket", state == StreamState.ARRIVING ? "arriving" : "whole"));
    if (state == StreamState.ARRIVED) {
      await(client.headBucket("bucket"));
    } else if (state == StreamState.ENDED) {
      await(stream.collect(Collectors.counting()));
    } else if (state == StreamState.CANCELLED) {
      await(stream.cancel());
    }
    await(closed.close());
    return stream;
  }

  /** Checks every call on one stream, reporting each one that fails a check. */
  private static void assertEveryStreamCallCompletedAtOnce(StreamCalls calls) {
    StreamState state = calls.state;
    assertEquals(STREAM_METHODS.keySet(), calls.outcomes.keySet(), state + ": every method was called");
    assertAll(
      () -> assertAll(calls.outcomes.entrySet().stream().map(entry -> () -> {
        String name = state + " " + entry.getKey();
        Outcome outcome = entry.getValue();
        assertNull(outcome.thrown, () -> name + " threw " + outcome.thrown);
        if (outcome.future == null) {
          return;
        }
        assertTrue(outcome.future.isComplete(), () -> name + " returned a completed Future");
        if (entry.getKey().equals("cancel")) {
          assertTrue(outcome.future.succeeded(), () -> name + " succeeded: the stream was already over");
        } else {
          S3ClientException failure = assertInstanceOf(S3ClientException.class, outcome.future.cause(), name);
          assertEquals(state.failure, failure.getMessage(), name);
          assertFalse(failure.isOutcomeUnknown(), () -> name + ": a read");
        }
        assertInstanceOf(RejectedExecutionException.class, outcome.listenerRejected,
          () -> name + ": a closed Vertx rejects a listener at once (the known issue)");
      })),
      () -> assertTrue(calls.metadataReturned, state + ": metadata returned the metadata"),
      () -> {
        S3ClientException failure = assertInstanceOf(S3ClientException.class, readFailure(calls.blocking),
          state + ": reading the blocking stream failed");
        assertEquals(state.failure, failure.getMessage(), state + " blockingStream");
        assertFalse(failure.isOutcomeUnknown(), state + " blockingStream: a read");
      },
      () -> assertEquals(0, calls.handlersRun.get(), state + ": no handler ran"),
      () -> assertTrue(calls.pipedTo.ended, state + ": pipeTo ended its destination"),
      () -> assertTrue(calls.piped.ended, state + ": a pipe's to ended its destination"),
      () -> assertFalse(calls.left.ended, state + ": a pipe told not to end it on failure left it open"));
  }

  /** The calls made on one stream, and what they did. */
  private static final class StreamCalls {
    final StreamState state;
    final S3ObjectStream stream;
    final Map<String, Outcome> outcomes = Collections.synchronizedMap(new LinkedHashMap<>());
    final java.util.concurrent.atomic.AtomicInteger handlersRun = new java.util.concurrent.atomic.AtomicInteger();
    final Destination pipedTo = new Destination();
    final Destination piped = new Destination();
    final Destination left = new Destination();
    volatile boolean metadataReturned;
    volatile Pipe<Buffer> pipe;
    volatile java.util.stream.Stream<Buffer> blocking;

    StreamCalls(StreamState state, S3ObjectStream stream) {
      this.state = state;
      this.stream = stream;
    }

    /** Calls every method on the current thread, then adds a listener to each Future returned. */
    void callEveryMethod() {
      STREAM_METHODS.forEach((name, method) -> {
        Future<?> future;
        try {
          future = method.apply(this);
        } catch (RuntimeException e) {
          outcomes.put(name, new Outcome(e, null, null));
          return;
        }
        RuntimeException listenerRejected = null;
        if (future != null) {
          try {
            future.onComplete(ar -> { });
          } catch (RuntimeException e) {
            listenerRejected = e;
          }
        }
        outcomes.put(name, new Outcome(null, future, listenerRejected));
      });
    }
  }

  /** A destination that records whether it was ended. */
  private static final class Destination implements WriteStream<Buffer> {
    volatile boolean ended;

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
      ended = true;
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

  /**
   * Reads a blocking stream to its end on a new plain thread, and returns what reading it threw,
   * or {@code null}; the timeout only turns a hang into a failure.
   */
  private static Throwable readFailure(java.util.stream.Stream<Buffer> blocking) throws Exception {
    java.util.concurrent.FutureTask<Throwable> read = new java.util.concurrent.FutureTask<>(() -> {
      try {
        blocking.count();
        return null;
      } catch (RuntimeException e) {
        return e;
      }
    });
    Thread reader = new Thread(read, "blocking-reader");
    reader.setDaemon(true);
    reader.start();
    return read.get(10, TimeUnit.SECONDS);
  }

  /** Waits on the test's own thread; the timeout only turns a hang into a failure. */
  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  /** What a call did: threw, or returned a Future, to which adding a listener threw or not. */
  private static final class Outcome {
    final RuntimeException thrown;
    final Future<?> future;
    final RuntimeException listenerRejected;

    Outcome(RuntimeException thrown, Future<?> future, RuntimeException listenerRejected) {
      this.thrown = thrown;
      this.future = future;
      this.listenerRejected = listenerRejected;
    }
  }

  /** A source that never emits: the call fails before it would read it. */
  private static final class SilentSource implements ReadStream<Buffer> {
    @Override
    public ReadStream<Buffer> exceptionHandler(Handler<Throwable> handler) {
      return this;
    }

    @Override
    public ReadStream<Buffer> handler(Handler<Buffer> handler) {
      return this;
    }

    @Override
    public ReadStream<Buffer> pause() {
      return this;
    }

    @Override
    public ReadStream<Buffer> resume() {
      return this;
    }

    @Override
    public ReadStream<Buffer> fetch(long amount) {
      return this;
    }

    @Override
    public ReadStream<Buffer> endHandler(Handler<Void> endHandler) {
      return this;
    }
  }
}
