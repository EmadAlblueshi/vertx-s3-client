package io.github.emadalblueshi.vertx.s3.impl;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.github.emadalblueshi.vertx.s3.NettyLeakCheck;
import io.github.emadalblueshi.vertx.s3.S3Client;
import io.github.emadalblueshi.vertx.s3.S3ClientException;
import io.github.emadalblueshi.vertx.s3.S3ClientOptions;
import io.github.emadalblueshi.vertx.s3.S3CompletedPart;
import io.github.emadalblueshi.vertx.s3.S3Credentials;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.ThreadingModel;
import io.vertx.core.VerticleBase;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.streams.ReadStream;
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
 * issue (see "Known issues" in {@code docs/REVAMP_PLAN.md}).
 */
@ExtendWith(NettyLeakCheck.class)
@ExtendWith(VertxExtension.class)
class S3ClientImplLifecycleTest {

  /** Every public async method of {@link S3Client}, with arguments that pass its checks. */
  private static final Map<String, Function<S3Client, Future<?>>> METHODS = new LinkedHashMap<>();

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
    S3ClientImpl client = (S3ClientImpl) S3Client.create(other, new S3ClientOptions()
      .setEndpoint("http://localhost:1").setRegion("test-west-1").setCredentials(new S3Credentials("a", "b")));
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
    S3Client client = S3Client.create(closed, new S3ClientOptions()
      .setEndpoint("http://localhost:1").setRegion("test-west-1").setCredentials(new S3Credentials("a", "b")));
    closed.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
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
