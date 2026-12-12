package io.github.emadalblueshi.vertx.s3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.vertx.core.VertxException;

class S3ExceptionTest {

  @Test
  void serviceExceptionIsAVertxExceptionWithoutStackTrace() {
    S3ServiceException e = new S3ServiceException("not found", 404, "NoSuchKey", "req-1", "host-1", "/b/k",
      Collections.emptyMap());
    assertTrue(e instanceof VertxException);
    assertEquals(0, e.getStackTrace().length);
    e.fillInStackTrace();
    assertEquals(0, e.getStackTrace().length);
    assertEquals("not found", e.getMessage());
    assertEquals(404, e.getStatusCode());
  }

  /** A failed abort after a failed streamed upload is attached to the server's error. */
  @Test
  void serviceExceptionKeepsSuppressedExceptions() {
    S3ServiceException e = new S3ServiceException("InternalError", 500, "InternalError", null, null, null, null);
    S3ClientException abort = new S3ClientException("abort failed", null);
    e.addSuppressed(abort);
    assertEquals(1, e.getSuppressed().length);
    assertEquals(abort, e.getSuppressed()[0]);
  }

  @Test
  void clientExceptionIsAVertxExceptionWithStackTraceAndCause() {
    IllegalStateException cause = new IllegalStateException("boom");
    S3ClientException e = new S3ClientException("failed", cause);
    assertTrue(e instanceof VertxException);
    assertTrue(e.getStackTrace().length > 0);
    assertEquals(S3ExceptionTest.class.getName(), e.getStackTrace()[0].getClassName());
    assertSame(cause, e.getCause());
  }

  /** The constructor leaves the outcome unknown: the conservative default. */
  @Test
  void clientExceptionConstructorLeavesTheOutcomeUnknown() {
    assertTrue(new S3ClientException("failed", null).isOutcomeUnknown());
  }

  @Test
  void clientExceptionFactoriesSetTheOutcomeAndKeepMessageCauseAndStackTrace() {
    IllegalStateException cause = new IllegalStateException("boom");
    S3ClientException unknown = S3ClientException.outcomeUnknown("lost", cause);
    S3ClientException known = S3ClientException.outcomeKnown("invalid", null);
    assertTrue(unknown.isOutcomeUnknown());
    assertFalse(known.isOutcomeUnknown());
    assertEquals("lost", unknown.getMessage());
    assertSame(cause, unknown.getCause());
    assertEquals("invalid", known.getMessage());
    assertNull(known.getCause());
    for (S3ClientException e : List.of(unknown, known)) {
      // The factory's frame, then its caller's
      assertEquals(S3ClientException.class.getName(), e.getStackTrace()[0].getClassName());
      assertEquals(S3ExceptionTest.class.getName(), e.getStackTrace()[1].getClassName());
    }
  }

  @Test
  void clientExceptionOutcomeSurvivesSerialization() throws Exception {
    for (S3ClientException e : List.of(S3ClientException.outcomeUnknown("lost", null),
      S3ClientException.outcomeKnown("invalid", null))) {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
        out.writeObject(e);
      }
      try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
        S3ClientException read = (S3ClientException) in.readObject();
        assertEquals(e.isOutcomeUnknown(), read.isOutcomeUnknown(), e.getMessage());
        assertEquals(e.getMessage(), read.getMessage());
      }
    }
  }
}
