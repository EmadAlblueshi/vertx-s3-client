package io.github.emadalblueshi.vertx.s3;

import io.vertx.codegen.annotations.CacheReturn;
import io.vertx.codegen.annotations.Fluent;
import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.streams.ReadStream;

/**
 * The body of an object being downloaded by {@link S3Client#getObjectStream}, with real
 * backpressure, plus its metadata.
 * <p>
 * The stream is handed out <strong>paused</strong>: no data flows until you set a handler and
 * call {@link #resume()} or {@link #fetch(long)}, or consume it with {@code pipeTo} (e.g. to an
 * {@code AsyncFile}), a {@linkplain #pipe() pipe}, {@code collect} or {@code blockingStream},
 * which resume it. Vert.x allows a blocking stream only on a non-Vert.x thread or a Vert.x virtual
 * thread. The stream's handlers run on the context that called {@code getObjectStream}. The
 * Futures of {@code pipeTo}, {@code collect} and a {@linkplain #pipe() pipe}'s {@code to} complete
 * on the context that calls them, as {@link #cancel()}'s does, even when the destination belongs
 * to another context. A failure while reading is reported to the
 * {@linkplain #exceptionHandler exception handler} as an {@link S3ClientException}. One that occurs
 * before an exception handler is set, such as a connection lost while the stream waits paused, is
 * reported, once, to the next one set. Once the stream has failed, been cancelled or ended, a
 * {@code pipeTo}, {@code collect}, {@linkplain #pipe() pipe} or {@code blockingStream} started
 * afterwards fails at once instead of waiting: with that failure, or, after the end, with an
 * {@link S3ClientException} saying the stream has already ended.
 * <p>
 * <strong>Consume or cancel it.</strong> The stream holds a pooled HTTP connection until it has
 * taken its end: the whole of its body, end included, read from the connection. A paused stream
 * takes only part of its body ahead of your reads, so a paused stream that hasn't taken its end
 * keeps its connection until it is read or {@linkplain #cancel() cancelled}, even once the server
 * has sent the whole body, or until an idle timeout or the server closes it. A body small enough
 * to be taken whole puts the connection back in the pool before it is read, and the stream then
 * holds what arrived.
 * <p>
 * Closing the client, undeploying the verticle that created it or closing its {@code Vertx} fails
 * every stream that hasn't ended, failed or been cancelled, also one whose whole body has arrived,
 * with an {@link S3ClientException}: see {@link S3Client#close()}.
 * <p>
 * To send it as an {@code HttpServerResponse}, pipe it with {@code endOnFailure(false)}, and if
 * the stream fails, cancel the response, so the HTTP client sees the body cut short:
 * {@code pipeTo} and the response's {@code send} end the response when the stream fails, as if
 * the body were complete.
 */
@VertxGen
public interface S3ObjectStream extends ReadStream<Buffer> {

  /** The object's metadata, from the response headers. */
  @CacheReturn
  S3ObjectMetadata metadata();

  /**
   * Stops the download and releases its connection, closing it (not reused) if the response is
   * still arriving. Idempotent, and a no-op once the stream has ended. If the stream hadn't ended
   * or failed, the cancellation is an {@link S3ClientException} saying it was cancelled: the
   * stream's exception handler (the next one set, if none is set yet) then receives it on the
   * stream's context, after {@code cancel()} returns, so a pipe fails instead of hanging, even one
   * started after the cancellation; no data or end event follows.
   *
   * @return a future completed on the caller's context once the cancellation is done; it never
   *     fails (if the response had already ended, there is nothing left to close)
   */
  Future<Void> cancel();

  @Fluent
  @Override
  S3ObjectStream exceptionHandler(Handler<Throwable> handler);

  @Fluent
  @Override
  S3ObjectStream handler(Handler<Buffer> handler);

  @Fluent
  @Override
  S3ObjectStream pause();

  @Fluent
  @Override
  S3ObjectStream resume();

  @Fluent
  @Override
  S3ObjectStream fetch(long amount);

  @Fluent
  @Override
  S3ObjectStream endHandler(Handler<Void> endHandler);
}
