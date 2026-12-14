package io.github.emadalblueshi.vertx.s3.impl;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.github.emadalblueshi.vertx.s3.NettyLeakCheck;
import io.github.emadalblueshi.vertx.s3.S3Client;
import io.github.emadalblueshi.vertx.s3.S3ClientException;
import io.github.emadalblueshi.vertx.s3.S3ClientOptions;
import io.github.emadalblueshi.vertx.s3.S3Credentials;
import io.github.emadalblueshi.vertx.s3.context.CallerContext;
import io.github.emadalblueshi.vertx.s3.context.CallerKind;
import io.vertx.core.AsyncResult;
import io.vertx.core.Closeable;
import io.vertx.core.Completable;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.ThreadingModel;
import io.vertx.core.VerticleBase;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.http.HttpClientAgent;
import io.vertx.core.http.HttpClientConfig;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpVersion;
import io.vertx.core.http.PoolOptions;
import io.vertx.core.internal.CloseFuture;
import io.vertx.core.internal.CloseableResource;
import io.vertx.core.internal.ContextInternal;
import io.vertx.core.internal.VertxInternal;
import io.vertx.core.internal.VertxWrapper;
import io.vertx.core.metrics.MetricsOptions;
import io.vertx.core.spi.VertxMetricsFactory;
import io.vertx.core.spi.metrics.HttpClientMetrics;
import io.vertx.core.spi.metrics.VertxMetrics;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;

/**
 * How a client is registered with its owner (the creating verticle's context, or the Vertx
 * instance), observed on the owner's close future: {@code CloseFuture.remove} reports whether the
 * registration was still there. An explicitly closed client must not stay referenced by its owner
 * until undeploy. A client registers before it creates anything. Once its owner's close has
 * started, creating a client fails with nothing created, as Vert.x's metrics SPI counts: on the
 * context of an undeployed verticle, or outside the verticles of a closing or closed
 * {@code Vertx}. A close that starts while a client is being created waits for it, then closes
 * it; while another hook holds that close, the client is returned with every operation failing as
 * closed. A failure after the registration leaves nothing registered. In a verticle's
 * {@code stop()}, while its {@code Vertx} closes, the owner is still open.
 */
@ExtendWith(NettyLeakCheck.class)
@ExtendWith(VertxExtension.class)
class S3ClientImplRegistrationTest {

  private static final S3ClientOptions OPTIONS = new S3ClientOptions()
    .setEndpoint("http://localhost:1")
    .setRegion("test-west-1")
    .setCredentials(new S3Credentials("access", "secret"));

  /**
   * Options that Vert.x rejects only when it creates the HTTP client, which the client does after
   * registering: an ALPN list without the client's HTTP version, HTTP/1.1.
   */
  private static final S3ClientOptions ALPN_WITHOUT_HTTP_1_1 = new S3ClientOptions(OPTIONS)
    .setHttpClientOptions(new HttpClientOptions().setUseAlpn(true).setAlpnVersions(List.of(HttpVersion.HTTP_2)));
  private static final String ALPN_REJECTED =
    "Default HTTP client version HTTP_1_1 does not belong to the ALPN protocol version list [HTTP_2]";

  @Test
  void explicitCloseUnregistersFromTheVerticleContext(Vertx vertx, VertxTestContext testContext) {
    AtomicReference<Context> verticleContext = new AtomicReference<>();
    AtomicReference<S3ClientImpl> open = new AtomicReference<>();
    AtomicReference<S3ClientImpl> closed = new AtomicReference<>();
    vertx.deployVerticle(new VerticleBase() {
      @Override
      public Future<?> start() {
        verticleContext.set(context);
        open.set((S3ClientImpl) S3Client.create(vertx, OPTIONS));
        closed.set((S3ClientImpl) S3Client.create(vertx, OPTIONS));
        return closed.get().close();
      }
    }).compose(id -> {
      CloseFuture owner = ((ContextInternal) verticleContext.get()).closeFuture();
      testContext.verify(() -> {
        assertTrue(closed.get().isClosed());
        assertTrue(closed.get().transport().isClosed(), "its transport is closed, with the HTTP client's own scope");
        assertFalse(open.get().transport().isClosed());
        assertFalse(owner.remove(registered(closed.get())), "an explicitly closed client is no longer registered");
        assertTrue(owner.remove(registered(open.get())), "an open client is registered with the verticle's context");
      });
      return open.get().close().map(id);
    }).compose(vertx::undeploy).onComplete(testContext.succeedingThenComplete());
  }

  @Test
  void clientCreatedOutsideAVerticleIsRegisteredWithVertx(Vertx vertx, VertxTestContext testContext) {
    CloseFuture owner = ((VertxInternal) vertx).closeFuture();
    S3ClientImpl open = (S3ClientImpl) S3Client.create(vertx, OPTIONS);
    S3ClientImpl closed = (S3ClientImpl) S3Client.create(vertx, OPTIONS);
    closed.close().onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      assertFalse(owner.remove(registered(closed)), "an explicitly closed client is no longer registered");
      assertTrue(owner.remove(registered(open)), "an open client is registered with the Vertx instance");
      open.close().onComplete(testContext.succeedingThenComplete());
    })));
  }

  @Test
  void creatingAClientOnAnUndeployedVerticleContextFails(VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    Vertx metered = metered(clients);
    AtomicReference<Context> verticleContext = new AtomicReference<>();
    metered.deployVerticle(new VerticleBase() {
      @Override
      public Future<?> start() {
        verticleContext.set(context);
        return Future.succeededFuture();
      }
    }).compose(metered::undeploy).onComplete(testContext.succeeding(v -> verticleContext.get().runOnContext(x -> {
      // The context outlives its deployment, but its close future is closed: nothing could close the client
      testContext.verify(() -> assertRefused(assertThrows(RuntimeException.class, () -> S3Client.create(metered, OPTIONS)),
        "The creating context is already closed", clients));
      metered.close().onComplete(testContext.succeedingThenComplete());
    })));
  }

  @Test
  void creatingAClientOnAClosedVertxFailsOnAnEventLoop(Vertx vertx, VertxTestContext testContext) {
    creatingAClientOnAClosedVertxFails(vertx, CallerKind.EVENT_LOOP, testContext);
  }

  @Test
  void creatingAClientOnAClosedVertxFailsOnAWorker(Vertx vertx, VertxTestContext testContext) {
    creatingAClientOnAClosedVertxFails(vertx, CallerKind.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void creatingAClientOnAClosedVertxFailsOnAVirtualThread(Vertx vertx, VertxTestContext testContext) {
    creatingAClientOnAClosedVertxFails(vertx, CallerKind.VIRTUAL_THREAD, testContext);
  }

  @Test
  void creatingAClientOnAClosedVertxFailsOnANonVertxThread(Vertx vertx, VertxTestContext testContext) {
    creatingAClientOnAClosedVertxFails(vertx, CallerKind.NON_VERTX_THREAD, testContext);
  }

  /**
   * Once {@code close()} has completed, the close future of the {@code Vertx} is closed, so the
   * client fails before creating anything. A closed {@code Vertx} runs nothing, so the caller is a
   * verticle of the test's {@code Vertx}, or a plain thread.
   */
  private static void creatingAClientOnAClosedVertxFails(Vertx vertx, CallerKind kind, VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    Vertx closed = metered(clients);
    closed.close()
      .compose(v -> CallerContext.deploy(vertx, kind))
      .compose(caller -> thrownBy(caller, () -> S3Client.create(closed, OPTIONS))
        .compose(thrown -> caller.undeploy().map(thrown)))
      .onComplete(testContext.succeeding(thrown -> testContext.verify(() -> {
        assertRefused(thrown, "The Vert.x instance is closed", clients);
        testContext.completeNow();
      })));
  }

  /**
   * With the pool cleaner off, creating an HTTP client schedules nothing that a closed
   * {@code Vertx} could reject. The client fails the same way, before creating anything: no HTTP
   * client is left that Vert.x could no longer close, and Netty logs nothing.
   */
  @Test
  void creatingAClientWithoutAPoolCleanerOnAClosedVertxFails(Vertx vertx, VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    Vertx closed = metered(clients);
    S3ClientOptions withoutPoolCleaner = new S3ClientOptions(OPTIONS).setPoolOptions(new PoolOptions().setCleanerPeriod(0));
    AtomicReference<VertxLogCapture> netty = new AtomicReference<>();
    closed.close()
      .compose(v -> CallerContext.deploy(vertx, CallerKind.EVENT_LOOP))
      .compose(caller -> {
        netty.set(VertxLogCapture.netty());
        return thrownBy(caller, () -> S3Client.create(closed, withoutPoolCleaner))
          .andThen(ar -> netty.get().close())
          .compose(thrown -> caller.undeploy().map(thrown));
      })
      .onComplete(testContext.succeeding(thrown -> testContext.verify(() -> {
        assertAll(
          () -> assertRefused(thrown, "The Vert.x instance is closed", clients),
          () -> assertEquals("", netty.get().logged(), "what Netty logged"));
        testContext.completeNow();
      })));
  }

  @Test
  void creatingAClientOnAClosingVertxFailsOnAnEventLoop(Vertx vertx, VertxTestContext testContext) {
    creatingAClientOnAClosingVertxFails(vertx, CallerKind.EVENT_LOOP, testContext);
  }

  @Test
  void creatingAClientOnAClosingVertxFailsOnAWorker(Vertx vertx, VertxTestContext testContext) {
    creatingAClientOnAClosingVertxFails(vertx, CallerKind.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void creatingAClientOnAClosingVertxFailsOnAVirtualThread(Vertx vertx, VertxTestContext testContext) {
    creatingAClientOnAClosingVertxFails(vertx, CallerKind.VIRTUAL_THREAD, testContext);
  }

  @Test
  void creatingAClientOnAClosingVertxFailsOnANonVertxThread(Vertx vertx, VertxTestContext testContext) {
    creatingAClientOnAClosingVertxFails(vertx, CallerKind.NON_VERTX_THREAD, testContext);
  }

  /**
   * {@code Vertx.close()} closes the instance's close future first, then undeploys its verticles,
   * and shuts its event loops down last. The test holds the close in a verticle's {@code stop()}:
   * the client's owner, the {@code Vertx}, is closing, so the client fails before creating
   * anything. The caller is a verticle of the test's {@code Vertx}, or a plain thread: in a
   * verticle of the closing {@code Vertx}, the owner would be that verticle's context, still open
   * (see {@link #aClientCreatedInStopWhileVertxClosesWorks}).
   */
  private static void creatingAClientOnAClosingVertxFails(Vertx vertx, CallerKind kind, VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    Vertx closing = metered(clients);
    Promise<Void> stopping = Promise.promise();
    Promise<Void> release = Promise.promise();
    closing.deployVerticle(new VerticleBase() {
      @Override
      public Future<?> stop() {
        stopping.complete();
        return release.future();
      }
    }).onComplete(testContext.succeeding(id -> {
      Future<Void> closed = closing.close();
      // Not composed on a Future bound to the closing Vertx: the chain completes after the close,
      // once its contexts can no longer run listeners
      stopping.future()
        .compose(v -> CallerContext.deploy(vertx, kind))
        .compose(caller -> thrownBy(caller, () -> S3Client.create(closing, OPTIONS))
          .compose(thrown -> caller.undeploy().map(thrown)))
        .eventually(() -> {
          release.complete();
          return closed;
        })
        .onComplete(testContext.succeeding(thrown -> testContext.verify(() -> {
          assertRefused(thrown, "The Vert.x instance is closed", clients);
          testContext.completeNow();
        })));
    }));
  }

  @Test
  void aClientCreatedInStopWhileVertxClosesWorksOnAnEventLoop(Vertx vertx, VertxTestContext testContext) {
    aClientCreatedInStopWhileVertxClosesWorks(vertx, ThreadingModel.EVENT_LOOP, testContext);
  }

  @Test
  void aClientCreatedInStopWhileVertxClosesWorksOnAWorker(Vertx vertx, VertxTestContext testContext) {
    aClientCreatedInStopWhileVertxClosesWorks(vertx, ThreadingModel.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void aClientCreatedInStopWhileVertxClosesWorksOnAVirtualThread(Vertx vertx, VertxTestContext testContext) {
    aClientCreatedInStopWhileVertxClosesWorks(vertx, ThreadingModel.VIRTUAL_THREAD, testContext);
  }

  /**
   * {@code Vertx.close()} closes the instance's close future before it undeploys the verticles. A
   * verticle's context closes after its {@code stop()}, so a client created there has an open
   * owner, that context: it sends a request (HeadBucket, to a server on the test's {@code Vertx}),
   * and closes with the context, before the {@code Vertx} finishes closing.
   */
  private static void aClientCreatedInStopWhileVertxClosesWorks(Vertx vertx, ThreadingModel model, VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    Vertx closing = metered(clients);
    AtomicInteger requests = new AtomicInteger();
    AtomicReference<S3ClientImpl> created = new AtomicReference<>();
    Promise<Void> headBucket = Promise.promise();
    vertx.createHttpServer()
      .requestHandler(request -> {
        requests.incrementAndGet();
        request.response().end();
      })
      .listen(0, "localhost")
      .compose(server -> closing.deployVerticle(new VerticleBase() {
        @Override
        public Future<?> stop() {
          try {
            S3ClientImpl client = (S3ClientImpl) S3Client.create(closing,
              new S3ClientOptions(OPTIONS).setEndpoint("http://localhost:" + server.actualPort()));
            created.set(client);
            Future<Void> request = client.headBucket("bucket");
            request.onComplete(headBucket);
            return request;
          } catch (RuntimeException e) {
            headBucket.fail(e);
            throw e;
          }
        }
      }, new DeploymentOptions().setThreadingModel(model)))
      .compose(id -> {
        Future<Void> closed = closing.close();
        return headBucket.future().eventually(() -> closed);
      })
      .onComplete(testContext.succeeding(v -> testContext.verify(() -> {
        assertEquals(1, requests.get(), "requests the server received");
        assertTrue(created.get().isClosed(), "closed with its verticle's context");
        assertEquals(1, clients.created.get(), "HTTP clients created");
        assertEquals(1, clients.closed.get(), "HTTP clients closed");
        testContext.completeNow();
      })));
  }

  @Test
  void aClientCreatedWhileItsVertxClosesIsClosedOnAnEventLoop(Vertx vertx, VertxTestContext testContext) {
    aClientCreatedWhileItsVertxClosesIsClosed(vertx, CallerKind.EVENT_LOOP, testContext);
  }

  @Test
  void aClientCreatedWhileItsVertxClosesIsClosedOnAWorker(Vertx vertx, VertxTestContext testContext) {
    aClientCreatedWhileItsVertxClosesIsClosed(vertx, CallerKind.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void aClientCreatedWhileItsVertxClosesIsClosedOnAVirtualThread(Vertx vertx, VertxTestContext testContext) {
    aClientCreatedWhileItsVertxClosesIsClosed(vertx, CallerKind.VIRTUAL_THREAD, testContext);
  }

  @Test
  void aClientCreatedWhileItsVertxClosesIsClosedOnANonVertxThread(Vertx vertx, VertxTestContext testContext) {
    aClientCreatedWhileItsVertxClosesIsClosed(vertx, CallerKind.NON_VERTX_THREAD, testContext);
  }

  /**
   * The close of a {@code Vertx} starts while a client is being created outside its verticles: a
   * {@code VertxWrapper} creates the HTTP client, closes the real {@code Vertx}, and if nothing
   * holds that close, waits for it to end, with the event loops shut down, unless the caller is an
   * event loop, which mustn't wait. The client registered before creating anything, so its
   * registration holds the close, and its shutdown waits for the constructor: the client is
   * returned closed, and its HTTP client is closed while the event loops still run, before the
   * close goes on. Netty logs nothing while the client is created and closed. A client that
   * registered only after creating its HTTP client could meet a {@code Vertx} whose event loops
   * are shut down, with an HTTP client that Vert.x can no longer close.
   */
  private static void aClientCreatedWhileItsVertxClosesIsClosed(Vertx vertx, CallerKind kind, VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    VertxInternal real = (VertxInternal) metered(clients);
    AtomicReference<Future<Void>> closed = new AtomicReference<>();
    AtomicBoolean held = new AtomicBoolean();
    Vertx closing = new VertxWrapper(real) {
      @Override
      public HttpClientAgent createHttpClient(HttpClientOptions httpOptions, PoolOptions poolOptions) {
        HttpClientAgent created = delegate.createHttpClient(httpOptions, poolOptions);
        closed.set(delegate.close());
        // close() has asked what is registered with the close future to close: one may hold it
        held.set(!delegate.closeFuture().future().isComplete());
        if (!held.get() && !Context.isOnEventLoopThread()) {
          closed.get().toCompletionStage().toCompletableFuture().join();
        }
        return created;
      }
    };
    AtomicReference<VertxLogCapture> netty = new AtomicReference<>();
    CallerContext.deploy(vertx, kind)
      .compose(caller -> {
        netty.set(VertxLogCapture.netty());
        return createdBy(caller, () -> S3Client.create(closing, OPTIONS))
          .compose(created -> {
            if (closed.get() == null) {
              netty.get().close();
              return Future.failedFuture(new AssertionError("the Vertx never started closing"));
            }
            // Once what the Vertx closes first is closed, the client included
            return real.closeFuture().future()
              .andThen(ar -> netty.get().close())
              .compose(v -> closed.get())
              .compose(v -> caller.undeploy())
              .map(created);
          });
      })
      .onComplete(testContext.succeeding(created -> testContext.verify(() -> {
        assertAll(
          () -> assertNull(created.cause(), "what creating the client threw"),
          () -> assertTrue(held.get(), "the client's registration held the close"),
          () -> assertTrue(created.succeeded() && ((S3ClientImpl) created.result()).isClosed(), "the client is closed"),
          () -> assertEquals(1, clients.created.get(), "HTTP clients created"),
          () -> assertEquals(1, clients.closed.get(), "HTTP clients closed"),
          () -> assertEquals("", netty.get().logged(), "what Netty logged"));
        testContext.completeNow();
      })));
  }

  @Test
  void aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperationOnAnEventLoop(Vertx vertx,
                                                                                         VertxTestContext testContext) {
    aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperation(vertx, CallerKind.EVENT_LOOP, testContext);
  }

  @Test
  void aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperationOnAWorker(Vertx vertx,
                                                                                     VertxTestContext testContext) {
    aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperation(vertx, CallerKind.WORKER, testContext);
  }

  @Test
  @Tag("virtual-threads")
  void aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperationOnAVirtualThread(Vertx vertx,
                                                                                            VertxTestContext testContext) {
    aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperation(vertx, CallerKind.VIRTUAL_THREAD, testContext);
  }

  @Test
  void aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperationOnANonVertxThread(Vertx vertx,
                                                                                             VertxTestContext testContext) {
    aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperation(vertx, CallerKind.NON_VERTX_THREAD,
      testContext);
  }

  /**
   * The close of a {@code Vertx} starts, on a thread of its own, while a client is being created
   * outside its verticles, and a hook registered before the client's holds that close: the
   * {@code Vertx}'s close future closes its hooks one after the other, in the order of a
   * {@code HashMap}, where a hook whose hash code is 0 comes first. So when {@code create}
   * returns, the close hasn't reached the client's hook, and the client's shutdown hasn't started.
   * Still every operation has failed at once as the client is closed, before any request: the
   * endpoint refuses connections, which would fail it otherwise. Once the hook ahead lets the
   * close go on, it reaches the client, which closes its HTTP client. Waiting for the close to
   * reach the hook ahead is brief, even on an event loop: the close runs on its own thread.
   */
  private static void aClientCreatedWhileAnotherHookHoldsItsVertxsCloseFailsEveryOperation(
    Vertx vertx, CallerKind kind, VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    VertxInternal real = (VertxInternal) metered(clients);
    HookAhead ahead = new HookAhead();
    real.closeFuture().add(ahead);
    // Completed once the close has run every hook: until the hook ahead lets it go on, the closer is held in it
    Promise<Void> closed = Promise.promise();
    Vertx closing = new VertxWrapper(real) {
      @Override
      public HttpClientAgent createHttpClient(HttpClientOptions httpOptions, PoolOptions poolOptions) {
        HttpClientAgent created = delegate.createHttpClient(httpOptions, poolOptions);
        new Thread(() -> delegate.close().onComplete(closed), "closer").start();
        ahead.awaitHeld();
        return created;
      }
    };
    AtomicBoolean shutDownAtReturn = new AtomicBoolean(true);
    Map<String, Future<?>> calls = new LinkedHashMap<>();
    CallerContext.deploy(vertx, kind)
      .compose(caller -> createdBy(caller, () -> {
          S3ClientImpl client = (S3ClientImpl) S3Client.create(closing, OPTIONS);
          shutDownAtReturn.set(client.isClosed());
          S3ClientImplLifecycleTest.METHODS.forEach((name, method) -> {
            if (!name.equals("close")) {
              calls.put(name, method.apply(client));
            }
          });
          return client;
        })
        .compose(created -> {
          ahead.release();
          return created.succeeded() ? closed.future().map(v -> created) : Future.succeededFuture(created);
        })
        .compose(created -> caller.undeploy().map(created)))
      .onComplete(testContext.succeeding(created -> testContext.verify(() -> {
        assertAll(
          () -> assertNull(created.cause(), "what creating the client threw"),
          () -> assertTrue(ahead.held, "the close reached the hook ahead of the client's"),
          () -> assertFalse(shutDownAtReturn.get(), "the close hadn't reached the client's hook yet"),
          () -> assertEquals(S3ClientImplLifecycleTest.METHODS.size() - 1, calls.size(), "every operation was called"),
          () -> assertAll(calls.entrySet().stream().map(call -> () -> {
            Future<?> future = call.getValue();
            assertTrue(future.isComplete(), () -> call.getKey() + " failed at once");
            S3ClientException failure = assertInstanceOf(S3ClientException.class, future.cause(), call.getKey());
            assertEquals("The S3 client is closed", failure.getMessage(), call.getKey());
            assertFalse(failure.isOutcomeUnknown(), () -> call.getKey() + ": nothing was sent");
          })),
          () -> assertTrue(((S3ClientImpl) created.result()).isClosed(), "the close reached the client"),
          () -> assertEquals(1, clients.created.get(), "HTTP clients created"),
          () -> assertEquals(1, clients.closed.get(), "HTTP clients closed"));
        testContext.completeNow();
      })));
  }

  /**
   * A close hook that its close future closes before any other: its hash code is 0, so it comes
   * first in the {@code HashMap} the close future iterates. It holds the close, on the closing
   * thread, until released.
   */
  private static final class HookAhead implements Closeable {
    private final java.util.concurrent.CountDownLatch reached = new java.util.concurrent.CountDownLatch(1);
    private final java.util.concurrent.CountDownLatch released = new java.util.concurrent.CountDownLatch(1);
    volatile boolean held;

    @Override
    public void close(Completable<Void> completion) {
      held = true;
      reached.countDown();
      try {
        released.await(30, java.util.concurrent.TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      completion.succeed();
    }

    /** Waits for the close to reach this hook; the timeout only turns a hang into a failure. */
    void awaitHeld() {
      try {
        if (!reached.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
          throw new AssertionError("the close never reached the hook ahead");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError(e);
      }
    }

    void release() {
      released.countDown();
    }

    @Override
    public int hashCode() {
      return 0;
    }

    @Override
    public boolean equals(Object other) {
      return this == other;
    }
  }

  /**
   * Building the transport can fail after the client registered: when it creates the HTTP client,
   * Vert.x rejects some options that {@code ClientConfig} doesn't check. The client unregisters
   * and rethrows Vert.x's exception unchanged, with no HTTP client created. A {@code VertxWrapper}
   * records what Vert.x threw and what the client registered with the {@code Vertx}'s close future.
   */
  @Test
  void aFailureAfterRegisteringUnregistersTheClient(VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    VertxInternal real = (VertxInternal) metered(clients);
    AtomicReference<RuntimeException> rejected = new AtomicReference<>();
    AtomicReference<Object> registered = new AtomicReference<>();
    Vertx recording = new VertxWrapper(real) {
      @Override
      public <C> CloseableResource<C> registerResource(CloseableResource<C> resource) {
        CloseableResource<C> hook = delegate.registerResource(resource);
        registered.set(hook);
        return hook;
      }

      @Override
      public HttpClientAgent createHttpClient(HttpClientOptions httpOptions, PoolOptions poolOptions) {
        try {
          return delegate.createHttpClient(httpOptions, poolOptions);
        } catch (RuntimeException e) {
          rejected.set(e);
          throw e;
        }
      }
    };
    Throwable thrown = thrown(() -> S3Client.create(recording, ALPN_WITHOUT_HTTP_1_1));
    boolean stillRegistered = registered.get() != null && real.closeFuture().remove((Closeable) registered.get());
    real.close().onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      assertAll(
        () -> assertRejectedByVertx(thrown, rejected.get()),
        () -> assertNotNull(registered.get(), "registered before creating anything"),
        () -> assertFalse(stillRegistered, "still registered with the Vert.x instance"),
        () -> assertEquals(0, clients.created.get(), "HTTP clients created"));
      testContext.completeNow();
    })));
  }

  /**
   * The owner's close starts while the client builds its transport, which then fails: the shutdown
   * that close started waits for the constructor, which ends that wait on failure too, so the close
   * completes. A {@code VertxWrapper} closes the real {@code Vertx} when the client creates its
   * HTTP client, which Vert.x then refuses to create, as above.
   */
  @Test
  void aFailureAfterRegisteringCompletesAShutdownAlreadyStarted(VertxTestContext testContext) {
    HttpClientCount clients = new HttpClientCount();
    AtomicReference<Future<Void>> closed = new AtomicReference<>();
    AtomicBoolean held = new AtomicBoolean();
    AtomicReference<RuntimeException> rejected = new AtomicReference<>();
    Vertx closing = new VertxWrapper((VertxInternal) metered(clients)) {
      @Override
      public HttpClientAgent createHttpClient(HttpClientOptions httpOptions, PoolOptions poolOptions) {
        closed.set(delegate.close());
        held.set(!delegate.closeFuture().future().isComplete());
        try {
          return delegate.createHttpClient(httpOptions, poolOptions);
        } catch (RuntimeException e) {
          rejected.set(e);
          throw e;
        }
      }
    };
    Throwable thrown = thrown(() -> S3Client.create(closing, ALPN_WITHOUT_HTTP_1_1));
    testContext.verify(() -> assertNotNull(closed.get(), "the Vertx started closing"));
    closed.get().onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      assertAll(
        () -> assertRejectedByVertx(thrown, rejected.get()),
        () -> assertTrue(held.get(), "the close waited for the client"),
        () -> assertEquals(0, clients.created.get(), "HTTP clients created"));
      testContext.completeNow();
    })));
  }

  /**
   * Asserts that {@code thrown} is what Vert.x threw for {@link #ALPN_WITHOUT_HTTP_1_1},
   * {@code rejected}, unchanged.
   */
  private static void assertRejectedByVertx(Throwable thrown, RuntimeException rejected) {
    assertAll(
      () -> assertInstanceOf(IllegalArgumentException.class, thrown),
      () -> assertEquals(ALPN_REJECTED, thrown.getMessage()),
      () -> assertTrue(thrown == rejected, "the exception Vert.x threw"),
      () -> assertEquals(0, thrown.getSuppressed().length, "suppressed exceptions"));
  }

  /** What {@code create} throws on this thread; a client it creates instead is closed. */
  private static Throwable thrown(Supplier<S3Client> create) {
    try {
      create.get().close();
      return null;
    } catch (RuntimeException e) {
      return e;
    }
  }

  /**
   * Asserts that {@code thrown} refuses a client whose owner's close has started: an
   * {@code IllegalStateException} with {@code message}, no cause and nothing suppressed, thrown
   * before any HTTP client was created.
   */
  private static void assertRefused(Throwable thrown, String message, HttpClientCount clients) {
    assertAll(
      () -> assertInstanceOf(IllegalStateException.class, thrown),
      () -> assertEquals(message, thrown.getMessage()),
      () -> assertNull(thrown.getCause(), "cause"),
      () -> assertEquals(0, thrown.getSuppressed().length, "suppressed exceptions"),
      () -> assertEquals(0, clients.created.get(), "HTTP clients created"));
  }

  /**
   * Calls {@code create} as {@code caller}, on its verticle's context or on a new plain thread, and
   * returns what it threw. Fails if it created a client.
   */
  private static Future<Throwable> thrownBy(CallerContext caller, Supplier<S3Client> create) {
    return createdBy(caller, create).compose(created -> {
      if (created.failed()) {
        return Future.succeededFuture(created.cause());
      }
      return created.result().close().compose(v -> Future.failedFuture(new AssertionError("a client was created")));
    });
  }

  /**
   * Calls {@code create} as {@code caller}, on its verticle's context or on a new plain thread, and
   * returns the client it created or what it threw.
   */
  private static Future<AsyncResult<S3Client>> createdBy(CallerContext caller, Supplier<S3Client> create) {
    Promise<AsyncResult<S3Client>> created = Promise.promise();
    Runnable call = () -> {
      if (Vertx.currentContext() != caller.context()) {
        created.fail(new AssertionError("not called as the " + caller.kind() + " caller"));
        return;
      }
      try {
        created.complete(Future.succeededFuture(create.get()));
      } catch (RuntimeException e) {
        created.complete(Future.failedFuture(e));
      }
    };
    if (caller.context() == null) {
      new Thread(call, "non-vertx-caller").start();
    } else {
      caller.context().runOnContext(v -> call.run());
    }
    return created.future();
  }

  /** A {@code Vertx} whose HTTP clients {@code clients} counts. */
  private static Vertx metered(HttpClientCount clients) {
    return Vertx.builder()
      .with(new VertxOptions().setMetricsOptions(new MetricsOptions().setEnabled(true)))
      .withMetrics(clients)
      .build();
  }

  /** Counts the HTTP clients a {@code Vertx} creates and closes, through Vert.x's metrics SPI. */
  private static final class HttpClientCount implements VertxMetricsFactory {
    final AtomicInteger created = new AtomicInteger();
    final AtomicInteger closed = new AtomicInteger();

    @Override
    public VertxMetrics metrics(VertxOptions options) {
      return new VertxMetrics() {
        @Override
        public HttpClientMetrics<?, ?> createHttpClientMetrics(HttpClientConfig config) {
          created.incrementAndGet();
          return new HttpClientMetrics<Object, Object>() {
            @Override
            public void close() {
              closed.incrementAndGet();
            }
          };
        }
      };
    }
  }

  private static Closeable registered(S3ClientImpl client) {
    return (Closeable) client.registration().registered();
  }
}
