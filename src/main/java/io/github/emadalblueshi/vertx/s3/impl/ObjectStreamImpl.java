package io.github.emadalblueshi.vertx.s3.impl;

import java.util.Iterator;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.Consumer;
import java.util.stream.Collector;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import io.github.emadalblueshi.vertx.s3.S3ClientException;
import io.github.emadalblueshi.vertx.s3.S3ObjectMetadata;
import io.github.emadalblueshi.vertx.s3.S3ObjectStream;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClientResponse;
import io.vertx.core.streams.Pipe;
import io.vertx.core.streams.WriteStream;

/**
 * {@link S3ObjectStream} over a paused {@link HttpClientResponse}.
 * <p>
 * Its own handlers are attached to the response at construction: Vert.x drops body chunks that
 * arrive while no handler is set, and refuses handlers once the response has ended. Events are
 * forwarded to the user's handlers on the response's context, which is the context that called
 * {@code getObjectStream} (the transport issues the request there). Backpressure
 * ({@code pause}/{@code resume}/{@code fetch}) goes straight to the response.
 * <p>
 * {@code pipeTo}, {@code collect} and {@code pipe} are overridden: {@code ReadStream}'s defaults
 * build their Futures on context-less promises, so a pipe's would complete wherever its
 * destination completes {@code end()} (an {@code HttpServerResponse}'s on its connection's
 * context), and a listener attached to a complete one would run on the attaching thread. Their
 * Futures are bound to the context that calls them, as {@link #cancel()}'s is (Vert.x rule 3).
 * {@code blockingStream} is overridden too: {@code ReadStream}'s default resumes only a stream it
 * has paused itself, so over a stream handed out paused it would wait forever; this one resumes
 * the stream, as {@code collect} does.
 * <p>
 * At most one terminal event is delivered: end, failure, or the cancellation failure. A failure
 * that finds no exception handler is kept and delivered, once, on the stream's context, to the
 * next one set: Vert.x reports a closed connection even while the stream is paused, possibly
 * before its consumer has attached.
 * <p>
 * The cancellation failure is always delivered by the task {@link #cancel()} schedules on the
 * stream's context, never from inside {@code cancel()}: every failure after the cancel is ignored,
 * including the reset that the cancel causes, which Vert.x reports inside {@code cancel()} on an
 * event loop.
 * <p>
 * Its client tracks it until its terminal event, and fails it when it closes
 * ({@link #closeByClient}): also once it has taken its end, when its connection is back in the
 * pool and no connection failure can reach it any more. A paused stream that hasn't taken its end
 * keeps its connection until it is read or cancelled.
 * <p>
 * Once the stream has ended, failed or been cancelled, its methods schedule nothing and leave the
 * response alone: {@code pause}, {@code resume} and {@code fetch} do nothing, and
 * {@code collect}, {@code pipeTo} and a pipe's {@code to} return a Future that has already failed,
 * with the terminal failure, or "The object stream has already ended". {@code pipeTo} and a pipe
 * end the destination first, unless the pipe was told not to on failure, as Vert.x's pipe does
 * when its source fails. A {@code blockingStream} fails the same way at its first element.
 * Nothing would ever reach them otherwise: the stream delivers its terminal event once. So none of
 * them waits forever, and none throws once the stream's {@code Vertx} is closed, which runs
 * nothing more; a failure kept for the next exception handler can't be delivered there (the known
 * issue "listeners can't run on a closed {@code Vertx}").
 */
final class ObjectStreamImpl implements S3ObjectStream {

  private final Vertx vertx;
  private final ContextSupport.Caller owner;
  private final HttpClientResponse response;
  private final S3ObjectMetadata metadata;
  /** Told once the stream has ended, failed or been cancelled, so that its client stops tracking it. */
  private final Consumer<ObjectStreamImpl> onTerminal;
  private Handler<Buffer> handler;
  private Handler<Void> endHandler;
  private Handler<Throwable> exceptionHandler;
  /** A terminal event happened (end, failure or cancellation), or the client failed the stream. */
  private boolean done;
  private boolean cancelled;
  /** The terminal failure, once there is one: set by {@code cancel()} already, for a cancellation. */
  private S3ClientException failure;
  /** The terminal failure while no exception handler has received it, kept for the next one set. */
  private S3ClientException unreported;

  /** A stream that no client tracks. For tests. */
  ObjectStreamImpl(Vertx vertx, ContextSupport.Caller owner, HttpClientResponse response, S3ObjectMetadata metadata) {
    this(vertx, owner, response, metadata, stream -> { });
  }

  ObjectStreamImpl(Vertx vertx, ContextSupport.Caller owner, HttpClientResponse response, S3ObjectMetadata metadata,
                   Consumer<ObjectStreamImpl> onTerminal) {
    this.vertx = vertx;
    this.owner = owner;
    this.response = response;
    this.metadata = metadata;
    this.onTerminal = onTerminal;
    response.handler(this::handleData);
    response.endHandler(this::handleEnd);
    response.exceptionHandler(this::handleFailure);
  }

  @Override
  public S3ObjectMetadata metadata() {
    return metadata;
  }

  @Override
  public Future<Void> cancel() {
    ContextSupport.Caller caller = ContextSupport.capture(vertx);
    S3ClientException cancellation;
    synchronized (this) {
      if (done || cancelled) {
        return caller.succeeded(null);
      }
      cancelled = true;
      cancellation = S3ClientException.outcomeKnown("The object stream was cancelled", null);
      failure = cancellation;
    }
    // Delivered later on the stream's context, never from inside cancel()
    owner.runOnContext(() -> fail(cancellation));
    // Best-effort: closes the connection if the response is still in flight. If it has already
    // ended, the cancellation may fail or find nothing to cancel; that is ignored, because resuming
    // drains anything already received, so the connection is released in every case. Our handlers
    // ignore what follows.
    Future<Boolean> cancelling;
    try {
      cancelling = response.request().cancel();
    } catch (RuntimeException e) {
      cancelling = owner.succeeded(false);
    }
    response.resume();
    return caller.bind(cancelling.<Void>mapEmpty().otherwiseEmpty());
  }

  @Override
  public synchronized S3ObjectStream handler(Handler<Buffer> handler) {
    this.handler = handler;
    return this;
  }

  @Override
  public synchronized S3ObjectStream endHandler(Handler<Void> endHandler) {
    this.endHandler = endHandler;
    return this;
  }

  @Override
  public S3ObjectStream exceptionHandler(Handler<Throwable> handler) {
    boolean report;
    synchronized (this) {
      this.exceptionHandler = handler;
      report = handler != null && unreported != null;
    }
    if (report) {
      // Delivered later on the stream's context, never from inside this setter. A closed Vertx runs
      // nothing there: the failure then stays kept, undelivered (the known issue)
      owner.tryRunOnContext(this::report);
    }
    return this;
  }

  /** Like {@code pipeTo}, consumes the whole stream, so it also resumes it (it is handed out paused). */
  @Override
  public <R, A> Future<R> collect(Collector<Buffer, A, R> collector) {
    ContextSupport.Caller caller = ContextSupport.capture(vertx);
    S3ClientException terminal = terminalFailure();
    if (terminal != null) {
      return caller.failed(terminal);
    }
    Future<R> result = caller.bind(S3ObjectStream.super.collect(collector));
    resume();
    return result;
  }

  @Override
  public Future<Void> pipeTo(WriteStream<Buffer> dst) {
    ContextSupport.Caller caller = ContextSupport.capture(vertx);
    S3ClientException terminal = terminalFailure();
    if (terminal != null) {
      // As Vert.x's pipe does when its source fails: pipeTo ends the destination
      endQuietly(dst);
      return caller.failed(terminal);
    }
    return caller.bind(S3ObjectStream.super.pipeTo(dst));
  }

  /**
   * Vert.x's blocking stream, over a stream still open: it sets the stream's handlers, and then the
   * stream is resumed, as {@code collect} resumes it (owner decision, 2026-12-14). Vert.x's own
   * resumes only a stream it has paused itself, so over a stream handed out paused it would wait
   * forever. Over a stream that has already ended, failed or been cancelled, its first element
   * fails at once, as {@code collect} does.
   */
  @Override
  public Stream<Buffer> blockingStream() {
    S3ClientException terminal = terminalFailure();
    if (terminal == null) {
      Stream<Buffer> blocking = S3ObjectStream.super.blockingStream();
      resume();
      return blocking;
    }
    // As Vert.x's blocking stream reports a failure: there is an element, and getting it throws
    Iterator<Buffer> failing = new Iterator<Buffer>() {
      @Override
      public boolean hasNext() {
        return true;
      }

      @Override
      public Buffer next() {
        throw terminal;
      }
    };
    return StreamSupport.stream(Spliterators.spliteratorUnknownSize(failing, Spliterator.ORDERED), false);
  }

  @Override
  public Pipe<Buffer> pipe() {
    // Vert.x's pipe sets the stream's handlers and pauses it: nothing left to do once it is over
    return new BoundPipe(isOpen() ? S3ObjectStream.super.pipe() : null);
  }

  @Override
  public S3ObjectStream pause() {
    if (isOpen()) {
      response.pause();
    }
    return this;
  }

  @Override
  public S3ObjectStream resume() {
    if (isOpen()) {
      response.resume();
    }
    return this;
  }

  @Override
  public S3ObjectStream fetch(long amount) {
    if (isOpen()) {
      response.fetch(amount);
    }
    return this;
  }

  /**
   * Fails the stream because its client is closing, unless it has already ended, failed or been
   * cancelled. From here on every event of the response is ignored, so this is the stream's only
   * terminal event, also when the response is still arriving and its connection closes next. The
   * failure goes to the exception handler, on the stream's context, or is kept for the next one
   * set; the Future completes once that task has run. The response's request is cancelled, which
   * closes its connection if the response is still arriving, and the response is resumed, which
   * drains what has arrived.
   */
  Future<Void> closeByClient(S3ClientException error) {
    synchronized (this) {
      if (done || cancelled) {
        return owner.succeeded(null);
      }
      done = true;
      failure = error;
      unreported = error;
    }
    onTerminal.accept(this);
    Promise<Void> delivered = owner.promise();
    owner.runOnContext(() -> {
      try {
        report();
      } finally {
        delivered.complete();
      }
    });
    try {
      response.request().cancel();
    } catch (RuntimeException e) {
      // best-effort, as in cancel()
    }
    response.resume();
    return delivered.future();
  }

  private synchronized boolean isOpen() {
    return !done && !cancelled;
  }

  /**
   * What a {@code collect}, {@code pipeTo} or pipe started now fails with at once: the terminal
   * failure, "The object stream has already ended", or {@code null} while the stream is open.
   */
  private synchronized S3ClientException terminalFailure() {
    if (failure != null) {
      return failure;
    }
    return done ? S3ClientException.outcomeKnown("The object stream has already ended", null) : null;
  }

  /** Ends {@code dst} as a pipe whose source failed does, ignoring the outcome and anything thrown. */
  private static void endQuietly(WriteStream<Buffer> dst) {
    try {
      dst.end();
    } catch (RuntimeException e) {
      // e.g. a destination of a closed Vertx: nothing more can be done for it
    }
  }

  private void handleData(Buffer chunk) {
    Handler<Buffer> h;
    synchronized (this) {
      if (done || cancelled) {
        return;
      }
      h = handler;
    }
    if (h != null) {
      h.handle(chunk);
    }
  }

  private void handleEnd(Void v) {
    Handler<Void> h;
    synchronized (this) {
      if (done || cancelled) {
        return;
      }
      done = true;
      h = endHandler;
    }
    onTerminal.accept(this);
    if (h != null) {
      h.handle(null);
    }
  }

  private void handleFailure(Throwable error) {
    synchronized (this) {
      if (cancelled) {
        // The task cancel() scheduled delivers the cancellation. This may be the reset that the
        // cancel causes, which Vert.x reports inside cancel() on an event loop.
        return;
      }
    }
    fail(S3ClientException.outcomeKnown("The object stream failed: " + error.getMessage(), error));
  }

  private void fail(S3ClientException error) {
    synchronized (this) {
      if (done) {
        return;
      }
      done = true;
      failure = error;
      unreported = error;
    }
    onTerminal.accept(this);
    report();
  }

  /** Delivers the terminal failure to the exception handler, once, or leaves it for the next one set. */
  private void report() {
    Handler<Throwable> h;
    S3ClientException error;
    synchronized (this) {
      h = exceptionHandler;
      error = unreported;
      if (h == null || error == null) {
        return;
      }
      unreported = null;
    }
    h.handle(error);
  }

  /**
   * {@code ReadStream}'s pipe, with the Future of {@code to} bound to the context that calls it.
   * Over a stream that had already ended, failed or been cancelled, there is no pipe of Vert.x's:
   * {@code to} ends the destination, unless told not to on failure, and fails at once.
   */
  private final class BoundPipe implements Pipe<Buffer> {

    /** Vert.x's pipe, or {@code null} once the stream was over when the pipe was made. */
    private final Pipe<Buffer> pipe;
    /** Whether {@code to} ends the destination when the stream fails: by default, as Vert.x's pipe. */
    private boolean endOnFailure = true;

    BoundPipe(Pipe<Buffer> pipe) {
      this.pipe = pipe;
    }

    @Override
    public synchronized Pipe<Buffer> endOnFailure(boolean end) {
      endOnFailure = end;
      if (pipe != null) {
        pipe.endOnFailure(end);
      }
      return this;
    }

    @Override
    public Pipe<Buffer> endOnSuccess(boolean end) {
      if (pipe != null) {
        pipe.endOnSuccess(end);
      }
      return this;
    }

    @Override
    public synchronized Pipe<Buffer> endOnComplete(boolean end) {
      endOnFailure = end;
      if (pipe != null) {
        pipe.endOnComplete(end);
      }
      return this;
    }

    @Override
    public Future<Void> to(WriteStream<Buffer> dst) {
      ContextSupport.Caller caller = ContextSupport.capture(vertx);
      S3ClientException terminal = terminalFailure();
      if (terminal != null) {
        boolean end;
        synchronized (this) {
          end = endOnFailure;
        }
        if (end) {
          endQuietly(dst);
        }
        return caller.failed(terminal);
      }
      return caller.bind(pipe.to(dst));
    }

    @Override
    public void close() {
      if (pipe != null) {
        pipe.close();
      }
    }
  }
}
