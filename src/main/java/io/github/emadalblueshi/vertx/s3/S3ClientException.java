package io.github.emadalblueshi.vertx.s3;

/**
 * A failure that is not an error response from the server: connection or TLS failures, an
 * unreadable response, an invalid argument, or a closed client. The underlying
 * exception, if any, is the {@linkplain #getCause() cause}. It keeps its stack trace: for a
 * validation failure, the trace points at the caller.
 * <p>
 * {@link #isOutcomeUnknown()} tells whether the change the operation asked for may have been made.
 */
public class S3ClientException extends S3Exception {

  private static final long serialVersionUID = 1L;

  /**
   * Whether the outcome is known. Stored this way round so that a form serialized without this
   * field, by a version before {@code 1.0.0-RC.3}, reads as unknown, the conservative default.
   */
  private final boolean outcomeKnown;

  /**
   * An exception whose outcome is unknown: {@link #isOutcomeUnknown()} is {@code true}, the
   * conservative default. The library creates its own through {@link #outcomeUnknown} and
   * {@link #outcomeKnown}.
   *
   * @param message the message
   * @param cause the cause, or {@code null}
   */
  public S3ClientException(String message, Throwable cause) {
    this(false, message, cause);
  }

  /**
   * Not {@code (String, Throwable, boolean)}: {@code VertxException}'s constructor of that shape
   * takes {@code noStackTrace}.
   */
  private S3ClientException(boolean outcomeKnown, String message, Throwable cause) {
    super(message, cause);
    this.outcomeKnown = outcomeKnown;
  }

  /**
   * A failure after which the outcome is unknown: a request that could change what is stored was
   * sent, and its result wasn't read.
   *
   * @param message the message
   * @param cause the cause, or {@code null}
   * @return an exception whose {@link #isOutcomeUnknown()} is {@code true}
   */
  public static S3ClientException outcomeUnknown(String message, Throwable cause) {
    return new S3ClientException(false, message, cause);
  }

  /**
   * A failure after which the outcome is known: nothing was stored.
   *
   * @param message the message
   * @param cause the cause, or {@code null}
   * @return an exception whose {@link #isOutcomeUnknown()} is {@code false}
   */
  public static S3ClientException outcomeKnown(String message, Throwable cause) {
    return new S3ClientException(true, message, cause);
  }

  /**
   * Whether the outcome of the failed operation is unknown: the change it asked for may or may not
   * have been made.
   * <p>
   * {@code true} only when a request that could change what is stored was sent and its result
   * wasn't read: for example, the connection failed, an idle timeout expired or the client was
   * closed before the response came, or the response was unreadable. A request counts as sent once
   * its whole body has been handed to the transport: a body held in a buffer at once; one streamed
   * from a stream or a file once its last bytes were written. It no longer counts as sent once the
   * transport reports that it failed to write the request whole. Such requests are sent by
   * {@code putObject} and {@code putFile} (their PutObject or CompleteMultipartUpload),
   * {@code copyObject}, {@code deleteObject}, {@code createBucket}, {@code deleteBucket},
   * {@code createMultipartUpload}, {@code completeMultipartUpload} and
   * {@code abortMultipartUpload}.
   * <p>
   * {@code false} means nothing was stored: an argument check failed, or the client was closed
   * before the operation started; the failure came before such a request was sent, which for a
   * streamed body means before its last bytes were written, or the transport reported that it
   * failed to write the request whole: either way the server never got the whole request (one
   * with a body was short of its {@code Content-Length}), so that it can't act on it; the
   * operation only reads (the get, head and list operations); or an upload from a stream or a
   * file failed before its PutObject or CompleteMultipartUpload was sent, and its multipart
   * upload, if any, was aborted. An abort that failed is attached to the exception as suppressed,
   * and a CreateMultipartUpload whose response was lost leaves an upload whose id the client never
   * got: such multipart uploads stay on the server, where {@link S3Client#listMultipartUploads}
   * finds them, but no object was stored.
   * <p>
   * To resolve an unknown outcome, read the state back before repeating the request: an object
   * with {@link S3Client#headObject} or {@link S3Client#listObjects}, comparing its {@code ETag}
   * and {@code Last-Modified} with what you expect (an older object may already have been there);
   * a bucket with {@link S3Client#headBucket}; a multipart upload with
   * {@link S3Client#listMultipartUploads}. Never repeat a request that isn't idempotent without
   * reading back first: a repeated {@code createMultipartUpload} creates a second upload.
   *
   * @return whether the outcome is unknown
   */
  public boolean isOutcomeUnknown() {
    return !outcomeKnown;
  }
}
