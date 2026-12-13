package io.github.emadalblueshi.vertx.s3.soak;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collector;

import io.github.emadalblueshi.vertx.s3.S3Client;
import io.github.emadalblueshi.vertx.s3.S3ClientException;
import io.github.emadalblueshi.vertx.s3.S3CompletedPart;
import io.github.emadalblueshi.vertx.s3.S3CopyObjectOptions;
import io.github.emadalblueshi.vertx.s3.S3ListObjectsOptions;
import io.github.emadalblueshi.vertx.s3.S3MetadataDirective;
import io.github.emadalblueshi.vertx.s3.S3ObjectMetadata;
import io.github.emadalblueshi.vertx.s3.S3ObjectStream;
import io.github.emadalblueshi.vertx.s3.S3PresignPutOptions;
import io.github.emadalblueshi.vertx.s3.S3PresignUploadPartOptions;
import io.github.emadalblueshi.vertx.s3.S3PresignedRequest;
import io.github.emadalblueshi.vertx.s3.S3Presigner;
import io.github.emadalblueshi.vertx.s3.S3ServiceException;
import io.github.emadalblueshi.vertx.s3.backend.TestResources;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.AsyncFile;
import io.vertx.core.file.OpenOptions;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.streams.ReadStream;
import io.vertx.core.streams.WriteStream;

/**
 * The soak's operations, picked by weight. Each verifies its outcome (digests, sizes, statuses,
 * error types) and fails on anything unexpected; an expected error is a success. An expected
 * {@link S3ClientException} must report a known outcome, and a failure whose outcome is unknown is
 * never expected. Every object a worker creates, a copy in the second bucket included, and every
 * temporary bucket are deleted, and every multipart upload is completed or aborted, by the same
 * operation.
 */
final class SoakWorkload {

  enum Op {
    BUFFERED("buffered round trip", 20),
    STREAM_DOWNLOAD("streamed download", 12),
    RANGED("ranged download, first-last", 6),
    RANGED_FROM("ranged download, first-", 2),
    RANGED_SUFFIX("ranged download, -suffix", 2),
    RANGED_CLAMPED("ranged download, clamped end", 2),
    STREAM_UPLOAD("streamed upload", 8),
    FILE_UPLOAD("file upload", 4),
    PRESIGNED("presigned", 14),
    CANCEL("cancel", 8),
    CANCEL_RANGE("cancel mid-range", 2),
    LISTING("listing", 8),
    ERRORS("expected error", 10),
    MULTIPART("multipart lifecycle", 4),
    COPY("copy", 8),
    BUCKET("bucket lifecycle", 2),
    COLLECT_PIPES("collect, pipeTo, pipe", 4);

    final String label;
    final int weight;

    Op(String label, int weight) {
      this.label = label;
      this.weight = weight;
    }
  }

  static final String WORKER_PREFIX = "soak/w";
  private static final int MIB = 1024 * 1024;
  private static final String FIXTURES = "soak/fixture/";
  private static final String LISTED = "soak/list/";
  private static final int LISTED_KEYS = 50;
  private static final int[] FIXTURE_SIZES = {1024, 4 * MIB, 24 * MIB};
  private static final int[] BUFFERED_SIZES = {0, 1, 1024, 64 * 1024, 256 * 1024, MIB};
  private static final int[] STREAMED_SIZES = {0, 1, 1024, 8 * MIB - 1, 8 * MIB + 1, 17 * MIB, 24 * MIB};
  private static final int[] FILE_SIZES = {1024, 9 * MIB, 17 * MIB};
  private static final int[] PRESIGNED_SIZES = {0, 1024, 64 * 1024, MIB};
  private static final String SOURCE_FAILURE = "soak: the source failed on purpose";
  private static final String COPY_TYPE = "application/x-soak-copy";

  private final Vertx vertx;
  private final S3Client client;
  private final S3Client wrongSecret;
  private final S3Client capped;
  private final S3Presigner presigner;
  private final HttpClient http;
  private final String bucket;
  /** The second bucket, which the copies go to. */
  private final String copies;
  /** Every object's content is a prefix (or, for buffered uploads, a slice) of these bytes. */
  private final byte[] random = new byte[25 * MIB];
  private final Map<Integer, byte[]> digests = new TreeMap<>();
  private final Map<Integer, Path> files = new TreeMap<>();
  private final int totalWeight = Arrays.stream(Op.values()).mapToInt(op -> op.weight).sum();

  SoakWorkload(Vertx vertx, S3Client client, S3Client wrongSecret, S3Client capped, HttpClient http, String bucket,
               String copies) {
    this.vertx = vertx;
    this.client = client;
    this.wrongSecret = wrongSecret;
    this.capped = capped;
    this.presigner = client.presigner();
    this.http = http;
    this.bucket = bucket;
    this.copies = copies;
    new Random(20261126).nextBytes(random);
  }

  /** Uploads the fixtures and writes the files the uploads read; blocking, before the workers start. */
  void prepare(Path directory) throws Exception {
    for (int size : FIXTURE_SIZES) {
      await(client.putObject(bucket, FIXTURES + size, prefix(size)));
      digests.put(size, sha256(random, 0, size));
    }
    for (int i = 0; i < LISTED_KEYS; i++) {
      await(client.putObject(bucket, String.format("%s%02d", LISTED, i), Buffer.buffer("x")));
    }
    for (int[] sizes : new int[][] {STREAMED_SIZES, FILE_SIZES}) {
      for (int size : sizes) {
        if (!files.containsKey(size)) {
          Path file = directory.resolve(size + ".bin");
          Files.write(file, Arrays.copyOf(random, size));
          files.put(size, file);
          digests.put(size, sha256(random, 0, size));
        }
      }
    }
  }

  Op pick(Random dice) {
    int roll = dice.nextInt(totalWeight);
    for (Op op : Op.values()) {
      roll -= op.weight;
      if (roll < 0) {
        return op;
      }
    }
    throw new IllegalStateException();
  }

  /** Runs {@code op} for a worker; the result is the number of bytes moved. Runs on the worker's context. */
  Future<Long> run(Op op, String key, Random dice) {
    switch (op) {
      case BUFFERED:
        return buffered(key, dice);
      case STREAM_DOWNLOAD:
        return streamDownload(dice);
      case RANGED:
      case RANGED_FROM:
      case RANGED_SUFFIX:
      case RANGED_CLAMPED:
        return ranged(op, dice);
      case STREAM_UPLOAD:
        return streamUpload(key, STREAMED_SIZES[dice.nextInt(STREAMED_SIZES.length)]);
      case FILE_UPLOAD:
        return fileUpload(key, FILE_SIZES[dice.nextInt(FILE_SIZES.length)]);
      case PRESIGNED:
        return presigned(key, dice);
      case CANCEL:
        return dice.nextInt(10) < 6 ? cancelDownload() : failingUpload(key);
      case CANCEL_RANGE:
        return cancelRange(dice);
      case LISTING:
        return listing(dice);
      case ERRORS:
        return expectedError(key, dice);
      case COPY:
        return copy(key, dice);
      case BUCKET:
        return bucketLifecycle();
      case COLLECT_PIPES:
        return collectAndPipes(dice);
      case MULTIPART:
      default:
        return client.createMultipartUpload(bucket, key, null).compose(uploadId -> client.listParts(bucket, key, uploadId)
          .compose(parts -> check(parts.isEmpty(), "a new upload lists parts: " + parts.size())
            .eventually(() -> client.abortMultipartUpload(bucket, key, uploadId))));
    }
  }

  /**
   * Copies a fixture into the second bucket, keeping its metadata or replacing it, checks the
   * result, the replaced metadata and the copy's content, and deletes the copy; or copies a missing
   * source, which fails with a 404.
   */
  private Future<Long> copy(String key, Random dice) {
    int kind = dice.nextInt(10);
    if (kind == 0) {
      return expectFailure(client.copyObject(bucket, key + "-missing", copies, key), S3ServiceException.class, 404);
    }
    int size = FIXTURE_SIZES[dice.nextInt(FIXTURE_SIZES.length)];
    boolean replace = kind >= 7;
    S3CopyObjectOptions options = replace ? new S3CopyObjectOptions().setMetadataDirective(S3MetadataDirective.REPLACE)
      .setContentType(COPY_TYPE).putUserMetadata("soak", "copy") : null;
    return client.copyObject(bucket, FIXTURES + size, copies, key, options)
      .compose(result -> check(result.getEtag() != null && result.getLastModified() != null,
        "the copy returned no ETag or Last-Modified"))
      .compose(v -> !replace ? Future.succeededFuture(0L) : client.headObject(copies, key)
        .compose(head -> check(COPY_TYPE.equals(head.getContentType()) && Map.of("soak", "copy").equals(head.getUserMetadata()),
          "the replaced copy has type " + head.getContentType() + " and metadata " + head.getUserMetadata())))
      .compose(v -> client.getObjectStream(copies, key))
      .compose(stream -> consume(stream, size, false))
      .compose(read -> client.deleteObject(copies, key))
      .map((long) size);
  }

  private Future<Long> buffered(String key, Random dice) {
    int size = BUFFERED_SIZES[dice.nextInt(BUFFERED_SIZES.length)];
    int offset = dice.nextInt(random.length - size + 1);
    Buffer body = Buffer.buffer(Arrays.copyOfRange(random, offset, offset + size));
    return client.putObject(bucket, key, body)
      .compose(etag -> client.getObject(bucket, key))
      .compose(downloaded -> check(downloaded.equals(body), "getObject returned other bytes than were put"))
      .compose(v -> client.headObject(bucket, key))
      .compose(head -> check(head.getContentLength() == size, "headObject size " + head.getContentLength() + ", expected " + size))
      .compose(v -> client.deleteObject(bucket, key))
      .map(2L * size);
  }

  private Future<Long> streamDownload(Random dice) {
    int size = FIXTURE_SIZES[dice.nextInt(FIXTURE_SIZES.length)];
    boolean slow = dice.nextInt(4) == 0;
    return client.getObjectStream(bucket, FIXTURES + size).compose(stream -> consume(stream, size, slow));
  }

  /**
   * A range of a fixture in one of the forms S3 defines: {@code first-last} within the object,
   * {@code first-}, {@code -suffix}, or a range whose end S3 clamps to the object, a last byte past
   * the end or a suffix longer than the object, which reads all of a 1 KiB or 4 MiB fixture. The
   * others read at most 1 MiB. {@link #readRange} checks the metadata and the body.
   */
  private Future<Long> ranged(Op op, Random dice) {
    int size;
    int first;
    int last;
    String range;
    switch (op) {
      case RANGED:
        size = FIXTURE_SIZES[1 + dice.nextInt(2)];
        first = dice.nextInt(size);
        last = first + dice.nextInt(Math.min(MIB, size - first));
        range = "bytes=" + first + "-" + last;
        break;
      case RANGED_FROM:
        size = FIXTURE_SIZES[dice.nextInt(FIXTURE_SIZES.length)];
        first = size - 1 - dice.nextInt(Math.min(MIB, size));
        last = size - 1;
        range = "bytes=" + first + "-";
        break;
      case RANGED_SUFFIX:
        size = FIXTURE_SIZES[dice.nextInt(FIXTURE_SIZES.length)];
        first = size - 1 - dice.nextInt(Math.min(MIB, size));
        last = size - 1;
        range = "bytes=-" + (size - first);
        break;
      default:
        size = FIXTURE_SIZES[dice.nextInt(2)];
        last = size - 1;
        if (dice.nextBoolean()) {
          first = size - 1 - dice.nextInt(Math.min(MIB, size));
          range = "bytes=" + first + "-" + (size + dice.nextInt(MIB));
        } else {
          first = 0;
          range = "bytes=-" + (size + 1 + dice.nextInt(MIB));
        }
    }
    return client.getObjectStream(bucket, FIXTURES + size, range)
      .compose(stream -> readRange(stream, range, first, last, size));
  }

  private Future<Long> streamUpload(String key, int size) {
    return openFile(size)
      .compose(file -> client.putObject(bucket, key, file).eventually(file::close))
      .compose(etag -> verifyAndDelete(key, size));
  }

  private Future<Long> fileUpload(String key, int size) {
    return client.putFile(bucket, key, files.get(size).toString()).compose(etag -> verifyAndDelete(key, size));
  }

  private Future<Long> presigned(String key, Random dice) {
    int kind = dice.nextInt(10);
    if (kind < 6) {
      int size = PRESIGNED_SIZES[dice.nextInt(PRESIGNED_SIZES.length)];
      Buffer body = prefix(size);
      S3PresignedRequest put = presigner.presignPut(bucket, key, 5, TimeUnit.MINUTES, new S3PresignPutOptions()
        .setContentType("application/octet-stream").setContentMd5(md5(body)).setContentLength((long) size));
      return send(HttpMethod.PUT, put.getUrl(), put.getHeaders(), body)
        .compose(uploaded -> check(uploaded.status == 200, "presigned PUT answered " + uploaded.status))
        .compose(v -> send(HttpMethod.GET, presigner.presignGet(bucket, key, 5, TimeUnit.MINUTES), Map.of(), null))
        .compose(downloaded -> check(downloaded.status == 200 && downloaded.body.equals(body),
          "presigned GET answered " + downloaded.status + " with " + downloaded.body.length() + " bytes"))
        .compose(v -> client.deleteObject(bucket, key))
        .map(2L * size);
    }
    if (kind < 8) {
      return client.createMultipartUpload(bucket, key, null).compose(uploadId -> presignedParts(key, uploadId)
        .recover(e -> client.abortMultipartUpload(bucket, key, uploadId).transform(abort -> Future.failedFuture(e))))
        .compose(etag -> client.headObject(bucket, key))
        .compose(head -> check(head.getContentLength() == 5L * MIB + 1024, "the parts made " + head.getContentLength() + " bytes"))
        .compose(v -> client.deleteObject(bucket, key))
        .map(5L * MIB + 1024);
    }
    // A body one byte longer than the signed Content-Length is refused, and nothing is stored
    S3PresignedRequest put = presigner.presignPut(bucket, key, 5, TimeUnit.MINUTES,
      new S3PresignPutOptions().setContentLength(1024L));
    return send(HttpMethod.PUT, put.getUrl(), Map.of(), prefix(1025))
      .compose(refused -> check(refused.status == 403, "a body longer than its signed length answered " + refused.status))
      .compose(v -> expectFailure(client.headObject(bucket, key), S3ServiceException.class, 404));
  }

  private Future<String> presignedParts(String key, String uploadId) {
    Buffer first = prefix(5 * MIB);
    Buffer second = Buffer.buffer(Arrays.copyOfRange(random, 5 * MIB, 5 * MIB + 1024));
    S3PresignedRequest part1 = presigner.presignUploadPart(bucket, key, uploadId, 1, 5, TimeUnit.MINUTES,
      new S3PresignUploadPartOptions().setContentLength(5L * MIB));
    S3PresignedRequest part2 = presigner.presignUploadPart(bucket, key, uploadId, 2, 5, TimeUnit.MINUTES,
      new S3PresignUploadPartOptions().setContentLength(1024L));
    return send(HttpMethod.PUT, part1.getUrl(), part1.getHeaders(), first).compose(r1 ->
      send(HttpMethod.PUT, part2.getUrl(), part2.getHeaders(), second).compose(r2 ->
        check(r1.status == 200 && r2.status == 200, "presigned parts answered " + r1.status + " and " + r2.status)
          .compose(v -> client.completeMultipartUpload(bucket, key, uploadId,
            List.of(new S3CompletedPart(1, r1.etag), new S3CompletedPart(2, r2.etag))))));
  }

  /**
   * A 24 MiB object stream cancelled after its first chunk: it fails with an S3ClientException
   * whose outcome is known.
   */
  private Future<Long> cancelDownload() {
    return client.getObjectStream(bucket, FIXTURES + 24 * MIB).compose(stream -> {
      Promise<Long> done = Promise.promise();
      boolean[] cancelled = {false};
      stream.exceptionHandler(e -> {
        if (e instanceof S3ClientException && unknownOutcome(e) == null) {
          done.tryComplete(0L);
        } else {
          done.tryFail(e);
        }
      });
      stream.endHandler(v -> done.tryFail(new AssertionError("a cancelled stream ended")));
      stream.handler(chunk -> {
        if (!cancelled[0]) {
          cancelled[0] = true;
          stream.cancel();
        }
      });
      stream.resume();
      return done.future();
    });
  }

  /**
   * A 1 MiB range of a 4 MiB or 24 MiB fixture cancelled at its first chunk, on the client every
   * worker shares: the stream fails with an S3ClientException whose outcome is known, after
   * {@code cancel()} has returned, and the cancel completes. Then the client reads the range again,
   * whole ({@link #readRange}). A cancelled read that kept its connection would show at the next
   * checkpoint, as a request in flight.
   */
  private Future<Long> cancelRange(Random dice) {
    int size = FIXTURE_SIZES[1 + dice.nextInt(2)];
    int first = dice.nextInt(size - MIB + 1);
    int last = first + MIB - 1;
    String range = "bytes=" + first + "-" + last;
    return client.getObjectStream(bucket, FIXTURES + size, range)
      .compose(stream -> {
        String problem = rangeProblem(stream.metadata(), first, last, size);
        return problem == null ? cancelAtFirstChunk(stream) : rejectRange(stream, range, problem);
      })
      .compose(cancellation -> expectFailure(Future.failedFuture(cancellation), S3ClientException.class, 0))
      .compose(v -> client.getObjectStream(bucket, FIXTURES + size, range))
      .compose(stream -> readRange(stream, range, first, last, size));
  }

  /**
   * Cancels {@code stream} at its first chunk. The result is the failure its exception handler then
   * gets, once the cancel has completed; a failure before the cancel or inside {@code cancel()}, or
   * an end, fails it.
   */
  private static Future<Throwable> cancelAtFirstChunk(S3ObjectStream stream) {
    Promise<Throwable> failed = Promise.promise();
    AtomicBoolean cancelling = new AtomicBoolean();
    AtomicReference<Future<Void>> cancelled = new AtomicReference<>();
    stream.exceptionHandler(failure -> {
      if (!cancelling.get()) {
        failed.tryFail(failure);
      } else if (cancelled.get() == null) {
        failed.tryFail(new AssertionError("the cancellation was delivered inside cancel()"));
      } else {
        failed.tryComplete(failure);
      }
    });
    stream.endHandler(v -> failed.tryFail(new AssertionError("a cancelled range ended")));
    stream.handler(chunk -> {
      if (!cancelling.getAndSet(true)) {
        cancelled.set(stream.cancel());
      }
    });
    stream.resume();
    return failed.future().compose(failure -> cancelled.get().map(failure));
  }

  /** A streamed upload whose source fails after 9 MiB, i.e. during the multipart upload: it must be aborted. */
  private Future<Long> failingUpload(String key) {
    return openFile(24 * MIB).compose(file -> client.putObject(bucket, key, new FailingStream(file, 9L * MIB))
      .transform(outcome -> {
        Future<Void> closed = file.close();
        if (outcome.succeeded()) {
          return closed.compose(v -> Future.failedFuture(new AssertionError("an upload whose source failed succeeded")));
        }
        S3ClientException unknown = unknownOutcome(outcome.cause());
        if (unknown != null) {
          return closed.compose(v -> Future.failedFuture(new AssertionError(
            "an upload whose source failed met a failure whose outcome is unknown: " + unknown)));
        }
        for (Throwable cause = outcome.cause(); cause != null; cause = cause.getCause()) {
          if (SOURCE_FAILURE.equals(cause.getMessage())) {
            return closed.map(9L * MIB);
          }
        }
        return closed.compose(v -> Future.failedFuture(outcome.cause()));
      }));
  }

  /**
   * Finds the soak's bucket with headBucket, then creates a temporary bucket, finds it, deletes it,
   * and expects headBucket to answer 404. A temporary bucket left behind is found at the next
   * checkpoint.
   */
  private Future<Long> bucketLifecycle() {
    String temporary = TestResources.uniqueBucketName();
    return client.headBucket(bucket)
      .compose(v -> client.createBucket(temporary))
      .compose(v -> client.headBucket(temporary))
      .compose(v -> client.deleteBucket(temporary))
      .compose(v -> expectFailure(client.headBucket(temporary), S3ServiceException.class, 404));
  }

  /**
   * Reads a fixture three times, through {@code collect}, {@code pipeTo} and {@code pipe().to},
   * each checked against the stored object: its size and digest.
   */
  private Future<Long> collectAndPipes(Random dice) {
    int size = FIXTURE_SIZES[dice.nextInt(FIXTURE_SIZES.length)];
    String key = FIXTURES + size;
    DigestSink piped = new DigestSink();
    DigestSink pipedThrough = new DigestSink();
    return client.getObjectStream(bucket, key)
      .compose(stream -> stream.collect(Collector.of(Digested::new, Digested::update, Digested::combine)))
      .compose(collected -> checkDigested(collected, size, "collect"))
      .compose(v -> client.getObjectStream(bucket, key))
      .compose(stream -> stream.pipeTo(piped))
      .compose(v -> checkSink(piped, size, "pipeTo"))
      .compose(v -> client.getObjectStream(bucket, key))
      .compose(stream -> stream.pipe().to(pipedThrough))
      .compose(v -> checkSink(pipedThrough, size, "pipe().to"))
      .map(3L * size);
  }

  private Future<Long> checkSink(DigestSink sink, int size, String via) {
    return sink.ended ? checkDigested(sink.digested, size, via)
      : Future.failedFuture(new AssertionError(via + " completed without ending its destination"));
  }

  private Future<Long> checkDigested(Digested read, int size, String via) {
    return check(read.count == size && MessageDigest.isEqual(read.digest.digest(), digests.get(size)),
      via + " read " + read.count + " bytes (expected " + size + ") or other content");
  }

  private Future<Long> listing(Random dice) {
    int kind = dice.nextInt(3);
    if (kind == 0) {
      return listAll(null, 0).compose(count -> check(count == LISTED_KEYS, "listing found " + count + " keys"));
    }
    if (kind == 1) {
      return client.listBuckets().compose(result -> check(result.getBuckets().stream()
        .anyMatch(b -> bucket.equals(b.getName())), "listBuckets is missing the bucket"));
    }
    return client.listMultipartUploads(bucket, null).map(0L);
  }

  private Future<Long> listAll(String token, int found) {
    S3ListObjectsOptions options = new S3ListObjectsOptions().setPrefix(LISTED).setMaxKeys(10);
    if (token != null) {
      options.setContinuationToken(token);
    }
    return client.listObjects(bucket, options).compose(page -> {
      int count = found + page.getObjects().size();
      return page.isTruncated() ? listAll(page.getNextContinuationToken(), count) : Future.succeededFuture((long) count);
    });
  }

  private Future<Long> expectedError(String key, Random dice) {
    switch (dice.nextInt(6)) {
      case 0:
        return expectFailure(client.getObject(bucket, key + "-missing"), S3ServiceException.class, 404);
      case 1:
        return expectFailure(client.headObject(bucket, key + "-missing"), S3ServiceException.class, 404);
      case 2:
        return expectFailure(wrongSecret.getObject(bucket, FIXTURES + 1024), S3ServiceException.class, 403);
      case 3:
        return expectFailure(capped.getObject(bucket, FIXTURES + 1024), S3ClientException.class, 0);
      case 4:
        return expectFailure(client.getObject(bucket, ""), S3ClientException.class, 0);
      default:
        return client.createMultipartUpload(bucket, key, null).compose(uploadId -> expectFailure(
          client.completeMultipartUpload(bucket, key, uploadId, List.of(new S3CompletedPart(1, "\"0000000000000000\""))),
          S3ServiceException.class, 400)
          .transform(outcome -> client.abortMultipartUpload(bucket, key, uploadId)
            .compose(v -> outcome.succeeded() ? Future.succeededFuture(0L) : Future.failedFuture(outcome.cause()))));
    }
  }

  private Future<Long> verifyAndDelete(String key, int size) {
    return client.getObjectStream(bucket, key)
      .compose(stream -> consume(stream, size, false))
      .compose(downloaded -> client.deleteObject(bucket, key))
      .map(2L * size);
  }

  /** Reads a stream to its end, checking its size and digest; a slow consumer pauses after each chunk. */
  private Future<Long> consume(S3ObjectStream stream, int size, boolean slow) {
    Promise<Long> done = Promise.promise();
    MessageDigest digest = sha256();
    long[] count = {0};
    stream.exceptionHandler(done::tryFail);
    stream.endHandler(v -> {
      if (count[0] == size && MessageDigest.isEqual(digest.digest(), digests.get(size))) {
        done.tryComplete(count[0]);
      } else {
        done.tryFail(new AssertionError("read " + count[0] + " bytes (expected " + size + ") or other content"));
      }
    });
    stream.handler(chunk -> {
      digest.update(chunk.getBytes());
      count[0] += chunk.length();
      if (slow) {
        stream.pause();
        vertx.setTimer(1, id -> stream.resume());
      }
    });
    stream.resume();
    return done.future();
  }

  /**
   * Reads bytes {@code first} to {@code last} of a fixture of {@code size} bytes, which
   * {@code range} asked for. The metadata must give a 206 with that range, the size, its length
   * and {@code Accept-Ranges: bytes}, and the body must match the stored object, byte for byte, as
   * it arrives; the stream is cancelled at the first difference. The result is the body's length.
   */
  private Future<Long> readRange(S3ObjectStream stream, String range, int first, int last, int size) {
    String problem = rangeProblem(stream.metadata(), first, last, size);
    if (problem != null) {
      return rejectRange(stream, range, problem);
    }
    int length = last - first + 1;
    Promise<Long> done = Promise.promise();
    int[] read = {0};
    stream.exceptionHandler(done::tryFail);
    stream.endHandler(v -> {
      if (read[0] == length) {
        done.tryComplete((long) length);
      } else {
        done.tryFail(new AssertionError(range + " returned " + read[0] + " bytes, expected " + length));
      }
    });
    stream.handler(chunk -> {
      byte[] bytes = chunk.getBytes();
      int at = first + read[0];
      if (read[0] + bytes.length > length || !Arrays.equals(bytes, 0, bytes.length, random, at, at + bytes.length)) {
        done.tryFail(new AssertionError(range + " returned other bytes than the object's, from byte " + at));
        stream.cancel();
      } else {
        read[0] += bytes.length;
      }
    });
    stream.resume();
    return done.future();
  }

  /**
   * What's wrong with a read's metadata for bytes {@code first} to {@code last} of an object of
   * {@code size} bytes, or null.
   */
  private static String rangeProblem(S3ObjectMetadata metadata, int first, int last, int size) {
    boolean expected = metadata.getStatusCode() == 206 && metadata.getRangeStart() == first
      && metadata.getRangeEnd() == last && metadata.getObjectSize() == size
      && metadata.getContentLength() == last - first + 1 && "bytes".equals(metadata.getAcceptRanges());
    return expected ? null : "status " + metadata.getStatusCode() + ", range " + metadata.getRangeStart() + "-"
      + metadata.getRangeEnd() + " of " + metadata.getObjectSize() + ", length " + metadata.getContentLength()
      + ", Accept-Ranges " + metadata.getAcceptRanges() + "; expected 206, " + first + "-" + last + " of " + size
      + ", length " + (last - first + 1) + ", bytes";
  }

  /** Cancels a stream whose metadata is wrong, then fails with what's wrong. */
  private static <T> Future<T> rejectRange(S3ObjectStream stream, String range, String problem) {
    return stream.cancel().transform(v -> Future.failedFuture(new AssertionError(range + ": " + problem)));
  }

  private Future<AsyncFile> openFile(int size) {
    return vertx.fileSystem().open(files.get(size).toString(), new OpenOptions().setRead(true).setWrite(false).setCreate(false))
      .map(file -> file.setReadBufferSize(64 * 1024));
  }

  private Future<Response> send(HttpMethod method, String url, Map<String, String> headers, Buffer body) {
    RequestOptions options = new RequestOptions().setMethod(method).setAbsoluteURI(url);
    headers.forEach(options::putHeader);
    return http.request(options)
      .compose(request -> body == null ? request.send() : request.send(body))
      .compose(response -> response.body().map(content -> new Response(response.statusCode(), response.getHeader("ETag"), content)));
  }

  private Buffer prefix(int size) {
    return Buffer.buffer(Arrays.copyOf(random, size));
  }

  private static Future<Long> check(boolean condition, String otherwise) {
    return condition ? Future.succeededFuture(0L) : Future.failedFuture(new AssertionError(otherwise));
  }

  /**
   * Expects {@code operation} to fail with {@code type} and, unless it's 0, {@code status}. A
   * failure whose outcome is unknown, or that carries one, is never expected.
   */
  private static Future<Long> expectFailure(Future<?> operation, Class<? extends Throwable> type, int status) {
    return operation.transform(outcome -> {
      if (outcome.succeeded()) {
        return Future.failedFuture(new AssertionError("expected a " + type.getSimpleName() + ", got a success"));
      }
      Throwable error = outcome.cause();
      S3ClientException unknown = unknownOutcome(error);
      boolean matches = unknown == null && type.isInstance(error)
        && (status == 0 || error instanceof S3ServiceException && ((S3ServiceException) error).getStatusCode() == status);
      return matches ? Future.succeededFuture(0L)
        : Future.failedFuture(new AssertionError("expected a " + type.getSimpleName() + (status == 0 ? "" : " " + status)
          + ", got " + error + (unknown == null ? "" : unknown == error ? ", whose outcome is unknown"
            : ", with an S3ClientException whose outcome is unknown: " + unknown)));
    });
  }

  /**
   * The first S3ClientException whose outcome is unknown in {@code error}, its causes and the
   * failures suppressed in them, or null. The soak expects none: an operation that meets one fails.
   */
  private static S3ClientException unknownOutcome(Throwable error) {
    return unknownOutcome(error, 0);
  }

  private static S3ClientException unknownOutcome(Throwable error, int depth) {
    for (Throwable e = error; e != null && depth < 16; e = e.getCause(), depth++) {
      if (e instanceof S3ClientException && ((S3ClientException) e).isOutcomeUnknown()) {
        return (S3ClientException) e;
      }
      for (Throwable suppressed : e.getSuppressed()) {
        S3ClientException found = unknownOutcome(suppressed, depth + 1);
        if (found != null) {
          return found;
        }
      }
    }
    return null;
  }

  private static String md5(Buffer body) {
    try {
      return Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(body.getBytes()));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] sha256(byte[] bytes, int offset, int length) {
    MessageDigest digest = sha256();
    digest.update(bytes, offset, length);
    return digest.digest();
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(2, TimeUnit.MINUTES);
  }

  private static final class Response {
    final int status;
    final String etag;
    final Buffer body;

    Response(int status, String etag, Buffer body) {
      this.status = status;
      this.etag = etag;
      this.body = body;
    }
  }

  /** The size and digest of what a stream delivered. */
  private static final class Digested {
    final MessageDigest digest = sha256();
    long count;

    void update(Buffer chunk) {
      digest.update(chunk.getBytes());
      count += chunk.length();
    }

    static Digested combine(Digested left, Digested right) {
      throw new IllegalStateException("a stream is collected in order, never in parts");
    }
  }

  /** A destination that digests what it's given, and records that it was ended. */
  private static final class DigestSink implements WriteStream<Buffer> {
    final Digested digested = new Digested();
    boolean ended;

    @Override
    public WriteStream<Buffer> exceptionHandler(Handler<Throwable> handler) {
      return this;
    }

    @Override
    public Future<Void> write(Buffer data) {
      digested.update(data);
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

  /** A file's stream that fails, instead of delivering more, once {@code failAfter} bytes have passed. */
  private static final class FailingStream implements ReadStream<Buffer> {
    private final AsyncFile file;
    private final long failAfter;
    private long delivered;
    private boolean failed;
    private Handler<Throwable> exceptionHandler;

    FailingStream(AsyncFile file, long failAfter) {
      this.file = file;
      this.failAfter = failAfter;
    }

    @Override
    public ReadStream<Buffer> exceptionHandler(Handler<Throwable> handler) {
      exceptionHandler = handler;
      file.exceptionHandler(handler);
      return this;
    }

    @Override
    public ReadStream<Buffer> handler(Handler<Buffer> handler) {
      if (handler == null) {
        file.handler(null);
        return this;
      }
      file.handler(chunk -> {
        if (failed) {
          return;
        }
        delivered += chunk.length();
        if (delivered > failAfter) {
          failed = true;
          file.pause();
          Handler<Throwable> onFailure = exceptionHandler;
          if (onFailure != null) {
            onFailure.handle(new IOException(SOURCE_FAILURE));
          }
          return;
        }
        handler.handle(chunk);
      });
      return this;
    }

    @Override
    public ReadStream<Buffer> pause() {
      file.pause();
      return this;
    }

    @Override
    public ReadStream<Buffer> resume() {
      if (!failed) {
        file.resume();
      }
      return this;
    }

    @Override
    public ReadStream<Buffer> fetch(long amount) {
      if (!failed) {
        file.fetch(amount);
      }
      return this;
    }

    @Override
    public ReadStream<Buffer> endHandler(Handler<Void> endHandler) {
      file.endHandler(endHandler);
      return this;
    }
  }
}
