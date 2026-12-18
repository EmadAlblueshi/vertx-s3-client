package io.github.emadalblueshi.vertx.s3.impl;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.github.emadalblueshi.vertx.s3.NettyLeakCheck;
import io.github.emadalblueshi.vertx.s3.S3Client;
import io.github.emadalblueshi.vertx.s3.S3ClientException;
import io.github.emadalblueshi.vertx.s3.S3ClientOptions;
import io.github.emadalblueshi.vertx.s3.S3Credentials;
import io.github.emadalblueshi.vertx.s3.S3ObjectStream;
import io.github.emadalblueshi.vertx.s3.context.CallerContext;
import io.github.emadalblueshi.vertx.s3.context.CallerKind;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.metrics.MetricsOptions;
import io.vertx.core.streams.WriteStream;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;

/**
 * Closing the client, undeploying the verticle that created it and closing its {@code Vertx} fail
 * every object stream still open, once, on the stream's context, before the close, the undeploy
 * or {@code Vertx.close()} completes: the shutdown paths are equal (§4 of the rules). Each test
 * opens two streams as its caller: one left paused with its handlers set, and one piped to a
 * destination that takes a first write and then reports a full queue, so that the pipe pauses the
 * stream.
 * <ul>
 *   <li>Arriving: the stub sends the head and a first chunk, and withholds the rest of the body.
 *   The connection closes after the client's own failure, which is then ignored.</li>
 *   <li>Arrived: the stub sends the whole body, and the client has a single pooled connection,
 *   which a {@code headBucket} gets only once a stream's body has arrived in full and its
 *   connection is back in the pool. No connection failure can reach such a stream: without the
 *   client's own failure, it would wait forever, and so would its pipe.</li>
 *   <li>Arrived, then closed: the stub sends the whole body, 20 bytes, then closes the connection.
 *   The client's maximum chunk size is 1 byte, so each byte is a message of its own: the paused
 *   stream takes 16, and its connection holds the other 4 and the end when the stub closes it.
 *   Vert.x then hands them to the stream (Vert.x issue #6660, fixed in Vert.x 5.2.5), and nothing
 *   fails it: without the client's own failure, it would wait to be read, and so would its pipe.
 *   The test goes on once Vert.x has reported the connection closed, through its metrics SPI
 *   ({@link ConnectionCount}). With Vert.x 5.2.4, the stub's close failed the stream (checked
 *   2026-12-17).</li>
 * </ul>
 * A client created inside a verticle is closed by that verticle's undeploy: for a non-Vert.x
 * caller, an event-loop verticle creates it. Each test's client runs on a {@code Vertx} of the
 * test's own, which counts the client's connections; the checks run when the path's Future
 * completes, with nothing more to wait for, and add no listener to a Future of a closed
 * {@code Vertx}.
 */
@ExtendWith(NettyLeakCheck.class)
@ExtendWith(VertxExtension.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ObjectStreamShutdownStubTest {

  private static final String CLOSED_DURING_THE_DOWNLOAD = "The S3 client was closed during the download";

  /** The three shutdown paths. */
  enum ShutdownPath { CLOSE, UNDEPLOY, VERTX_CLOSE }

  /** How much of a stream's body has arrived when its client closes, and on what connection. */
  enum Body { ARRIVING, ARRIVED, ARRIVED_THEN_CLOSED }

  private HttpServer stub;
  private volatile Body body;
  /** One per connection the stub accepts, completed when it closes. */
  private final List<Promise<Void>> connections = new CopyOnWriteArrayList<>();

  @BeforeAll
  void startStub(Vertx vertx, VertxTestContext testContext) {
    vertx.createHttpServer()
      .connectionHandler(connection -> {
        Promise<Void> closed = Promise.promise();
        connections.add(closed);
        connection.closeHandler(v -> closed.tryComplete());
      })
      .requestHandler(this::handle)
      .listen(0, "localhost")
      .onComplete(testContext.succeeding(server -> {
        stub = server;
        testContext.completeNow();
      }));
  }

  @AfterAll
  void stopStub(VertxTestContext testContext) {
    stub.close().onComplete(testContext.succeedingThenComplete());
  }

  /** {@code headBucket} gets a {@code 200}; an object, its body as the test asks. */
  private void handle(HttpServerRequest request) {
    if (request.method() == HttpMethod.HEAD) {
      request.response().end();
    } else if (body == Body.ARRIVED) {
      request.response().end(Buffer.buffer(new byte[16 * 1024]));
    } else if (body == Body.ARRIVED_THEN_CLOSED) {
      request.response().end(Buffer.buffer(new byte[20])).onComplete(ended -> request.connection().close());
    } else {
      request.response().putHeader("Content-Length", "1000000").write(Buffer.buffer(new byte[1024]));
    }
  }

  static Stream<Arguments> pathsAndBodies() {
    List<Arguments> cases = new ArrayList<>();
    for (ShutdownPath path : ShutdownPath.values()) {
      for (Body body : Body.values()) {
        cases.add(Arguments.of(path, body));
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0}, body {1}")
  @MethodSource("pathsAndBodies")
  void everyShutdownPathFailsOpenStreamsOnceOnAnEventLoop(ShutdownPath path, Body body, VertxTestContext testContext) {
    failsOpenStreamsOnce(CallerKind.EVENT_LOOP, path, body, testContext);
  }

  @ParameterizedTest(name = "{0}, body {1}")
  @MethodSource("pathsAndBodies")
  void everyShutdownPathFailsOpenStreamsOnceOnAWorker(ShutdownPath path, Body body, VertxTestContext testContext) {
    failsOpenStreamsOnce(CallerKind.WORKER, path, body, testContext);
  }

  @ParameterizedTest(name = "{0}, body {1}")
  @MethodSource("pathsAndBodies")
  @Tag("virtual-threads")
  void everyShutdownPathFailsOpenStreamsOnceOnAVirtualThread(ShutdownPath path, Body body,
                                                              VertxTestContext testContext) {
    failsOpenStreamsOnce(CallerKind.VIRTUAL_THREAD, path, body, testContext);
  }

  @ParameterizedTest(name = "{0}, body {1}")
  @MethodSource("pathsAndBodies")
  void everyShutdownPathFailsOpenStreamsOnceOnANonVertxThread(ShutdownPath path, Body body,
                                                               VertxTestContext testContext) {
    failsOpenStreamsOnce(CallerKind.NON_VERTX_THREAD, path, body, testContext);
  }

  /**
   * Opens a paused stream and a paused pipe as {@code kind}, shuts the client down by
   * {@code path}, then checks that the paused stream failed once and the pipe completed with that
   * failure, on the stream's context, and that every connection the stub accepted is closed.
   */
  private void failsOpenStreamsOnce(CallerKind kind, ShutdownPath path, Body body, VertxTestContext testContext) {
    this.body = body;
    connections.clear();
    Setup setup = new Setup();
    Vertx owner = Vertx.builder().with(new VertxOptions().setMetricsOptions(new MetricsOptions().setEnabled(true)))
      .withMetrics(setup.clientConnections).build();
    Future.succeededFuture()
      .compose(v -> CallerContext.deploy(owner, kind))
      .compose(caller -> {
        setup.caller = caller;
        // A non-Vert.x caller's client comes from an event-loop verticle, for its undeploy to close it
        return path == ShutdownPath.UNDEPLOY && kind == CallerKind.NON_VERTX_THREAD
          ? CallerContext.deploy(owner, CallerKind.EVENT_LOOP) : Future.succeededFuture(caller);
      })
      .compose(creator -> {
        setup.creator = creator;
        return as(creator.context(), () -> Future.succeededFuture(S3Client.create(owner, options(body))));
      })
      .compose(client -> {
        setup.client = client;
        return as(setup.caller.context(), () -> client.getObjectStream("bucket", "paused"));
      })
      .compose(paused -> {
        setup.paused = new Watched(paused);
        return arrived(setup, 1);
      })
      .compose(v -> as(setup.caller.context(), () -> setup.client.getObjectStream("bucket", "piped")))
      .compose(piped -> arrived(setup, 2).compose(v -> as(setup.caller.context(), () -> {
        setup.piped = piped.pipeTo(setup.sink);
        // The first write, or a pipe that failed before it, which the checks then report
        Promise<Void> started = Promise.promise();
        setup.sink.firstWrite.future().onComplete(started);
        setup.piped.onComplete(ar -> started.tryComplete());
        return started.future();
      })))
      .onComplete(testContext.succeeding(v -> shutDown(path, setup, owner)
        .onComplete(testContext.succeeding(done -> {
          testContext.verify(() -> setup.assertFailedOnce(kind));
          Future.all(connections.stream().map(Promise::future).collect(Collectors.toList()))
            .compose(closed -> path == ShutdownPath.VERTX_CLOSE ? Future.<Void>succeededFuture() : as(null, owner::close))
            .onComplete(testContext.succeeding(closed -> testContext.verify(() -> {
              assertEquals(body == Body.ARRIVED ? 1 : 2, connections.size(),
                "connections: one per stream, or for bodies that arrived on an open connection, the pooled one");
              testContext.completeNow();
            })));
        }))));
  }

  /**
   * Waits for the whole body of the {@code streams} streams opened so far, where the test needs it.
   * Arrived: a stream's connection is back in the pool, the only one, once it has taken its end,
   * which a body this small does at once, paused or not, and {@code headBucket} gets it only then.
   * Arrived, then closed: once Vert.x has reported the connection of every stream closed, it has
   * handed each stream the rest of its body.
   */
  private static Future<Void> arrived(Setup setup, int streams) {
    switch (setup.body()) {
      case ARRIVED:
        return as(setup.caller.context(), () -> setup.client.headBucket("bucket"));
      case ARRIVED_THEN_CLOSED:
        return setup.clientConnections.closed(streams);
      default:
        return Future.succeededFuture();
    }
  }

  /**
   * Shuts the client down by {@code path}: the caller closes it, or a plain thread undeploys the
   * verticle that created it or closes its {@code Vertx}. The Future, context-less, completes once
   * that path has.
   */
  private static Future<?> shutDown(ShutdownPath path, Setup setup, Vertx owner) {
    switch (path) {
      case CLOSE:
        return as(setup.caller.context(), () -> setup.client.close());
      case UNDEPLOY:
        return as(null, () -> setup.creator.undeploy());
      default:
        return as(null, owner::close);
    }
  }

  /**
   * Runs {@code call} as the caller, on its verticle's context or on a new plain thread; the
   * returned Future, context-less, completes with the outcome of the Future {@code call} returns.
   */
  private static <T> Future<T> as(Context callerContext, Supplier<Future<T>> call) {
    Promise<T> outcome = Promise.promise();
    Runnable task = () -> {
      try {
        call.get().onComplete(outcome);
      } catch (RuntimeException e) {
        outcome.fail(e);
      }
    };
    if (callerContext == null) {
      new Thread(task, "non-vertx-caller").start();
    } else {
      callerContext.runOnContext(v -> task.run());
    }
    return outcome.future();
  }

  private S3ClientOptions options(Body body) {
    S3ClientOptions options = new S3ClientOptions()
      .setEndpoint("http://localhost:" + stub.actualPort())
      .setRegion("test-west-1")
      .setCredentials(new S3Credentials("access", "secret"));
    // Arrived: one connection, which headBucket gets back only once a body has arrived in full
    options.getPoolOptions().setHttp1MaxSize(body == Body.ARRIVING ? 2 : 1);
    if (body == Body.ARRIVED_THEN_CLOSED) {
      // Each byte a message of its own, so that the connection holds the last ones when it closes
      options.getHttpClientOptions().setMaxChunkSize(1);
    }
    return options;
  }

  /** What a test opened, and what its streams saw. */
  private final class Setup {
    final ConnectionCount clientConnections = new ConnectionCount();
    CallerContext caller;
    CallerContext creator;
    S3Client client;
    Watched paused;
    Future<Void> piped;
    final Sink sink = new Sink();

    Body body() {
      return body;
    }

    /**
     * The paused stream failed once, the pipe completed with the same failure, which ended its
     * destination, and nothing else happened, on the stream's context: the caller's, or for a
     * non-Vert.x caller, an event loop's.
     */
    void assertFailedOnce(CallerKind kind) {
      assertAll(
        () -> assertEquals(1, paused.failures.size(), () -> "one failure: " + paused.failures),
        () -> assertClosedDuringTheDownload(paused.failures.get(0)),
        () -> assertEquals(0, paused.ends.get(), "no end"),
        () -> assertEquals(0, paused.chunks.get(), "no data: it stayed paused"),
        () -> {
          if (kind == CallerKind.NON_VERTX_THREAD) {
            assertTrue(paused.contexts.get(0).isEventLoopContext(), "delivered on an event-loop context");
          } else {
            assertSame(caller.context(), paused.contexts.get(0), "delivered on the caller's context");
          }
        },
        () -> assertTrue(piped.isComplete(), "the pipe completed"),
        () -> assertClosedDuringTheDownload(piped.cause()),
        () -> assertTrue(sink.ended, "the pipe ended its destination"),
        () -> assertEquals(1, sink.writes.get(), "the destination got its first write only"));
    }
  }

  private static void assertClosedDuringTheDownload(Throwable failure) {
    S3ClientException closed = assertInstanceOf(S3ClientException.class, failure);
    assertEquals(CLOSED_DURING_THE_DOWNLOAD, closed.getMessage());
    assertFalse(closed.isOutcomeUnknown(), "a read");
  }

  /** A paused stream with its handlers set, which records their calls. */
  private static final class Watched {
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final List<Context> contexts = new CopyOnWriteArrayList<>();
    final AtomicInteger ends = new AtomicInteger();
    final AtomicInteger chunks = new AtomicInteger();

    Watched(S3ObjectStream stream) {
      stream.handler(chunk -> chunks.incrementAndGet());
      stream.endHandler(v -> ends.incrementAndGet());
      stream.exceptionHandler(e -> {
        contexts.add(Vertx.currentContext());
        failures.add(e);
      });
    }
  }

  /** Takes a first write, then reports a full queue: the pipe pauses its source. */
  private static final class Sink implements WriteStream<Buffer> {
    final Promise<Void> firstWrite = Promise.promise();
    final AtomicInteger writes = new AtomicInteger();
    volatile boolean ended;

    @Override
    public WriteStream<Buffer> exceptionHandler(Handler<Throwable> handler) {
      return this;
    }

    @Override
    public Future<Void> write(Buffer data) {
      writes.incrementAndGet();
      firstWrite.tryComplete();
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
      return writes.get() > 0;
    }

    @Override
    public WriteStream<Buffer> drainHandler(Handler<Void> handler) {
      return this;
    }
  }
}
