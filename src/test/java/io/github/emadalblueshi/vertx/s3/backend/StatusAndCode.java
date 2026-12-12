package io.github.emadalblueshi.vertx.s3.backend;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.emadalblueshi.vertx.s3.S3ServiceException;
import io.vertx.core.buffer.Buffer;

/**
 * What a failure message may say about a backend's answer: a response's status and S3 error code,
 * or a failure's class. Never a body, a URL or an exception's text: any of them may echo the
 * backend's configuration, such as its endpoint, its region or an access key, when a suite runs
 * against an external backend.
 */
public final class StatusAndCode {

  private static final Pattern ERROR_CODE = Pattern.compile("<Code>([^<]*)</Code>");

  private StatusAndCode() {
  }

  /** The S3 error code in {@code body}, or {@code null} if it has none. */
  public static String errorCode(Buffer body) {
    Matcher matcher = ERROR_CODE.matcher(body == null ? "" : body.toString());
    return matcher.find() ? matcher.group(1) : null;
  }

  /** A response's status, with the S3 error code in its body if it has one. */
  public static String of(int status, Buffer body) {
    String code = errorCode(body);
    return "status " + status + (code == null ? "" : ", " + code);
  }

  /**
   * An {@link S3ServiceException}'s status and S3 error code; for any other failure, its class and
   * its cause's class.
   */
  public static String of(Throwable failure) {
    if (failure instanceof S3ServiceException) {
      S3ServiceException service = (S3ServiceException) failure;
      String code = service.getErrorCode();
      return "S3ServiceException, status " + service.getStatusCode() + (code == null ? "" : ", " + code);
    }
    if (failure == null) {
      return "no failure";
    }
    Throwable cause = failure.getCause();
    return failure.getClass().getSimpleName() + (cause == null ? "" : ", caused by " + cause.getClass().getSimpleName());
  }
}
