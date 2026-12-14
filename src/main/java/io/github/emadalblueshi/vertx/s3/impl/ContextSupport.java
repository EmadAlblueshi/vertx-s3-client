package io.github.emadalblueshi.vertx.s3.impl;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.internal.CloseFuture;
import io.vertx.core.internal.CloseableResource;
import io.vertx.core.internal.ContextBuilder;
import io.vertx.core.internal.ContextInternal;
import io.vertx.core.internal.PromiseInternal;
import io.vertx.core.internal.VertxInternal;
import io.vertx.core.internal.logging.LoggerFactory;

/**
 * The single place that uses Vert.x internal APIs ({@code io.vertx.core.internal}), as
 * allowed by AGENTS.md and enforced by {@code PackagePolicyTest}, which lists every internal type
 * used here. Re-verify on every Vert.x upgrade.
 * <ul>
 *   <li>{@link Caller}: the caller's context, captured at call time. Every Future the public API
 *   returns is created from it (Vert.x rule 3), so listeners always run on that context,
 *   regardless of when the Future completes or where the work finished.</li>
 *   <li>{@link #registerResource}: closes a client when the context it was created on closes
 *   (e.g. verticle undeploy), registered exactly like Vert.x's own {@code HttpClient}
 *   ({@code VertxInternal.registerResource}, which replaces the deprecated
 *   {@code ContextInternal.addCloseHook}). A refusal's message compares, by identity only, the
 *   {@code ContextInternal.closeFuture()} of the creating context with
 *   {@code VertxInternal.closeFuture()} (owner decisions, 2026-12-12). Once registered,
 *   {@link Registration#ownerClosing()} tells whether that close future has started closing
 *   ({@code CloseFuture.isClosed()}).</li>
 *   <li>{@link #createOwned}: creates the client's {@code HttpClient} in a scope of its own, which
 *   only the client closes (a context built with its own {@code CloseFuture}, current through
 *   {@code ContextInternal.dispatch}; owner decision, 2026-12-04). So undeploying the verticle or
 *   closing the {@code Vertx} closes the client, which still aborts its uploads through the
 *   {@code HttpClient} before closing it.</li>
 *   <li>{@link #warn}: Vert.x's logger ({@code io.vertx.core.internal.logging}), for the one
 *   warning the library logs (owner decision, 2026-11-25).</li>
 * </ul>
 */
final class ContextSupport {

  private ContextSupport() {
  }

  /**
   * Captures the caller's context. On a non-Vert.x thread this is a new context, as with any
   * Vert.x API: an event-loop context, or one on the executor an {@code EventExecutorProvider}
   * supplies for that thread.
   */
  static Caller capture(Vertx vertx) {
    return new Caller((ContextInternal) vertx.getOrCreateContext());
  }

  /**
   * Registers a resource that is shut down when its owner closes: the current context's close
   * future inside a verticle (undeploy), otherwise the {@code Vertx} instance's (close). This is
   * how Vert.x 5.2.4 registers its own {@code HttpClient}. Once the owner's close has started, the
   * close future refuses the registration, atomically.
   *
   * @param shutdown shuts the resource down; called at most once through the registration, by the
   *     owner possibly on another thread as soon as the registration is done
   * @return the registration; {@link Registration#close()} unregisters and shuts down, and
   *     {@link Registration#ownerClosing()} tells whether the owner's close has started
   * @throws IllegalStateException if the owner's close has started: "The Vert.x instance is
   *     closed" if the owner is the {@code Vertx}, "The creating context is already closed" if it
   *     is a verticle's context (undeployed)
   */
  static Registration registerResource(Vertx vertx, Supplier<Future<Void>> shutdown) {
    Objects.requireNonNull(shutdown, "shutdown");
    // The close future registerResource uses (Vert.x 5.2.4): the current context's when the Vertx
    // owns it, which getOrCreateContext() returns, otherwise the Vertx's, which a new context has
    CloseFuture owner = ((ContextInternal) vertx.getOrCreateContext()).closeFuture();
    io.vertx.core.internal.Closeable resource = timeout -> shutdown.get();
    CloseableResource<io.vertx.core.internal.Closeable> hook = ((VertxInternal) vertx).registerResource(resource);
    if (hook == null) {
      throw new IllegalStateException(owner == ((VertxInternal) vertx).closeFuture()
        ? "The Vert.x instance is closed" : "The creating context is already closed");
    }
    return new Registration(hook, owner);
  }

  /**
   * Creates a resource that registers itself with the current context's close future, as Vert.x's
   * {@code HttpClient} does, in a scope of its own: {@code create} runs while a new context is
   * current, whose close future only {@link Owned#close()} closes. So the resource isn't closed
   * when the caller's verticle is undeployed or the {@code Vertx} instance is closed, but when its
   * owner is done with it. {@code create} runs on the calling thread; the new context only makes
   * its close future the current one. When this returns, the caller's context (or none, on a
   * non-Vert.x thread) is current again. Whatever {@code create} throws, a
   * {@code RuntimeException} or an {@code Error}, is thrown here unchanged, after the scope is
   * closed.
   */
  static <T> Owned<T> createOwned(Vertx vertx, Supplier<T> create) {
    CloseFuture scope = new CloseFuture();
    ContextBuilder builder = ((VertxInternal) vertx).contextBuilder().withCloseFuture(scope);
    ContextInternal context = builder.build();
    AtomicReference<T> created = new AtomicReference<>();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    // dispatch reports a failure to the context's exception handler instead of throwing it
    context.dispatch(() -> {
      try {
        created.set(create.get());
      } catch (RuntimeException | Error e) {
        failure.set(e);
      }
    });
    Throwable failed = failure.get();
    if (failed != null) {
      scope.close();
      if (failed instanceof Error) {
        throw (Error) failed;
      }
      throw (RuntimeException) failed;
    }
    return new Owned<>(created.get(), scope);
  }

  /**
   * Logs {@code message} as a warning through Vert.x's logger named after {@code category}, so it
   * goes wherever Vert.x's own warnings go ({@code java.util.logging} by default, or SLF4J or
   * Log4j 2 when the application uses them). Only for the warning at client creation: the library
   * logs nothing else.
   */
  static void warn(Class<?> category, String message) {
    LoggerFactory.getLogger(category).warn(message);
  }

  /** A resource created by {@link #createOwned}, and the scope only its owner closes. */
  static final class Owned<T> {

    private final T resource;
    private final CloseFuture scope;

    private Owned(T resource, CloseFuture scope) {
      this.resource = resource;
      this.scope = scope;
    }

    T resource() {
      return resource;
    }

    /** Closes the scope, and so whatever is still registered with it. Idempotent. */
    Future<Void> close() {
      return scope.close();
    }

    /** Whether {@link #close()} was called. For tests. */
    boolean isClosed() {
      return scope.isClosed();
    }
  }

  /** A resource registered with its owner's close future. */
  static final class Registration {

    private final CloseableResource<io.vertx.core.internal.Closeable> hook;
    private final CloseFuture owner;

    private Registration(CloseableResource<io.vertx.core.internal.Closeable> hook, CloseFuture owner) {
      this.hook = hook;
      this.owner = owner;
    }

    /**
     * Whether the owner's close has started. Its close future then shuts down what is registered
     * with it, one after the other on the closing thread, so the resource's shutdown may come
     * later: another resource's close can hold it.
     */
    boolean ownerClosing() {
      return owner.isClosed();
    }

    /**
     * Unregisters the resource from its owner, so the owner no longer references it, and shuts
     * it down. Idempotent; the owner closing first is fine too (the shutdown is memoized).
     */
    Future<Void> close() {
      return hook.shutdown(Duration.ZERO);
    }

    /** The object registered with the owner's close future. For tests. */
    Object registered() {
      return hook;
    }
  }

  /** The caller's context. All Futures handed back to the caller are created through it. */
  static final class Caller {

    private final ContextInternal context;

    private Caller(ContextInternal context) {
      this.context = context;
    }

    /**
     * A Future completed on the caller's context with the outcome of {@code future}, wherever that
     * completes. An already-completed {@code future} gives an already-completed Future at once,
     * with no listener on {@code future}: one would run on its context, which a closed
     * {@code Vertx} may reject at once.
     */
    <T> Future<T> bind(Future<T> future) {
      if (future.isComplete()) {
        return future.succeeded() ? context.succeededFuture(future.result())
          : context.failedFuture(future.cause());
      }
      PromiseInternal<T> promise = context.promise();
      future.onComplete(promise);
      return promise.future();
    }

    /** An already-succeeded Future bound to the caller's context. */
    <T> Future<T> succeeded(T value) {
      return context.succeededFuture(value);
    }

    /** An already-failed Future bound to the caller's context. */
    <T> Future<T> failed(Throwable cause) {
      return context.failedFuture(cause);
    }

    /** Runs {@code task} on a worker thread (unordered); the Future is bound to the caller's context. */
    <T> Future<T> executeBlocking(Callable<T> task) {
      return context.executeBlocking(task, false);
    }

    /** A promise bound to the caller's context, for results assembled from stream events. */
    <T> Promise<T> promise() {
      return context.promise();
    }

    /**
     * Runs {@code task} on the caller's context: directly when already running on it, otherwise
     * dispatched to it. Needed where Vert.x binds work to the <em>current</em> context, e.g.
     * {@code HttpClient.request()}: the response's stream handlers then run on the caller's
     * context (Vert.x rule 4), also for callers on non-Vert.x threads.
     */
    <T> Future<T> onContext(Supplier<Future<T>> task) {
      if (context.isRunningOnContext()) {
        return task.get();
      }
      PromiseInternal<T> promise = context.promise();
      context.runOnContext(v -> {
        try {
          task.get().onComplete(promise);
        } catch (RuntimeException e) {
          promise.tryFail(e);
        }
      });
      return promise.future();
    }

    /** Runs {@code action} later on the caller's context (never synchronously). */
    void runOnContext(Runnable action) {
      context.runOnContext(v -> action.run());
    }

    /**
     * {@link #runOnContext}, unless the caller's context runs nothing more because its
     * {@code Vertx} is closed: then {@code action} never runs, and nothing is thrown.
     *
     * @return whether {@code action} was scheduled
     */
    boolean tryRunOnContext(Runnable action) {
      try {
        context.runOnContext(v -> action.run());
        return true;
      } catch (RejectedExecutionException e) {
        return false;
      }
    }

    /**
     * Runs {@code action} on the caller's context: now when already running on it, otherwise
     * dispatched to it. Events from one thread keep their order either way, e.g. the events of a
     * user stream owned by another context.
     */
    void execute(Runnable action) {
      if (context.isRunningOnContext()) {
        action.run();
      } else {
        context.runOnContext(v -> action.run());
      }
    }
  }
}
