package io.github.emadalblueshi.vertx.s3;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.vertx.codegen.annotations.DataObject;
import io.vertx.codegen.json.annotations.JsonGen;
import io.vertx.core.json.JsonObject;

/**
 * What S3 reports about an object, from the response headers of {@link S3Client#headObject} and
 * {@link S3Client#getObjectStream}. An object stream's metadata also tells what its response
 * carries: the {@linkplain #getStatusCode() status code} and, for a {@code 206}, the
 * {@linkplain #getRangeStart() range}; and the {@linkplain #getObjectSize() object's size}. Numbers
 * are {@code -1} where unknown or not set.
 */
@DataObject
@JsonGen(publicConverter = false)
public class S3ObjectMetadata {

  private long contentLength = -1;
  private String contentType;
  private String etag;
  private Instant lastModified;
  private Map<String, String> userMetadata = Collections.emptyMap();
  private int statusCode = -1;
  private long rangeStart = -1;
  private long rangeEnd = -1;
  private long objectSize = -1;
  private String acceptRanges;

  public S3ObjectMetadata() {
  }

  public S3ObjectMetadata(S3ObjectMetadata other) {
    this.contentLength = other.contentLength;
    this.contentType = other.contentType;
    this.etag = other.etag;
    this.lastModified = other.lastModified;
    setUserMetadata(other.userMetadata);
    this.statusCode = other.statusCode;
    this.rangeStart = other.rangeStart;
    this.rangeEnd = other.rangeEnd;
    this.objectSize = other.objectSize;
    this.acceptRanges = other.acceptRanges;
  }

  public S3ObjectMetadata(JsonObject json) {
    S3ObjectMetadataConverter.fromJson(json, this);
  }

  /**
   * The {@code Content-Length}: for {@link S3Client#getObjectStream}, the length in bytes of the
   * body, which is the whole object or the range a {@code 206} carries; for
   * {@link S3Client#headObject}, the object's size. {@code -1} if the server didn't report it.
   */
  public long getContentLength() {
    return contentLength;
  }

  public S3ObjectMetadata setContentLength(long contentLength) {
    this.contentLength = contentLength;
    return this;
  }

  /** The {@code Content-Type}, or {@code null}. */
  public String getContentType() {
    return contentType;
  }

  public S3ObjectMetadata setContentType(String contentType) {
    this.contentType = contentType;
    return this;
  }

  /** The entity tag exactly as sent by the server, including its double quotes; or {@code null}. */
  public String getEtag() {
    return etag;
  }

  public S3ObjectMetadata setEtag(String etag) {
    this.etag = etag;
    return this;
  }

  /** When the object was last modified, or {@code null} if absent or unparsable. */
  public Instant getLastModified() {
    return lastModified;
  }

  public S3ObjectMetadata setLastModified(Instant lastModified) {
    this.lastModified = lastModified;
    return this;
  }

  /**
   * User metadata ({@code x-amz-meta-*} headers), keyed by lowercase name without the prefix.
   * Never {@code null}; unmodifiable.
   */
  public Map<String, String> getUserMetadata() {
    return userMetadata;
  }

  public S3ObjectMetadata setUserMetadata(Map<String, String> userMetadata) {
    this.userMetadata = Collections.unmodifiableMap(new LinkedHashMap<>(Objects.requireNonNull(userMetadata, "userMetadata")));
    return this;
  }

  /**
   * The HTTP status code of the response an {@link S3ObjectStream} reads: {@code 206} when it
   * carries the range requested, {@code 200} when it carries the whole object, which a server may
   * also send for a range (RFC 9110 lets it ignore one). {@code -1} where not set, as by
   * {@link S3Client#headObject}.
   */
  public int getStatusCode() {
    return statusCode;
  }

  public S3ObjectMetadata setStatusCode(int statusCode) {
    this.statusCode = statusCode;
    return this;
  }

  /**
   * The first byte of the range a {@code 206} carries, from its {@code Content-Range}, counting
   * from {@code 0}. {@code -1} for any other response, and where not set.
   */
  public long getRangeStart() {
    return rangeStart;
  }

  public S3ObjectMetadata setRangeStart(long rangeStart) {
    this.rangeStart = rangeStart;
    return this;
  }

  /**
   * The last byte of the range a {@code 206} carries, from its {@code Content-Range}: inclusive, so
   * the range has {@code rangeEnd - rangeStart + 1} bytes. {@code -1} for any other response, and
   * where not set.
   */
  public long getRangeEnd() {
    return rangeEnd;
  }

  public S3ObjectMetadata setRangeEnd(long rangeEnd) {
    this.rangeEnd = rangeEnd;
    return this;
  }

  /**
   * The size in bytes of the whole object: from a {@code 206}'s {@code Content-Range}, otherwise
   * the {@code Content-Length}. {@code -1} where unknown: a {@code 206} whose
   * {@code Content-Range} ends in {@code /*}, which RFC 9110 allows, or a response without a
   * {@code Content-Length}. Also {@code -1} where not set, as by {@link S3Client#headObject}, whose
   * {@linkplain #getContentLength() content length} is the object's size.
   */
  public long getObjectSize() {
    return objectSize;
  }

  public S3ObjectMetadata setObjectSize(long objectSize) {
    this.objectSize = objectSize;
    return this;
  }

  /**
   * The {@code Accept-Ranges} value: {@code bytes} when the server takes byte ranges,
   * {@code none} when it doesn't; {@code null} if the response has none.
   */
  public String getAcceptRanges() {
    return acceptRanges;
  }

  public S3ObjectMetadata setAcceptRanges(String acceptRanges) {
    this.acceptRanges = acceptRanges;
    return this;
  }

  public JsonObject toJson() {
    JsonObject json = new JsonObject();
    S3ObjectMetadataConverter.toJson(this, json);
    return json;
  }

  @Override
  public String toString() {
    return "S3ObjectMetadata{contentLength=" + contentLength + ", contentType=" + contentType + ", etag=" + etag
      + ", lastModified=" + lastModified + ", userMetadata=" + userMetadata + ", statusCode=" + statusCode
      + ", rangeStart=" + rangeStart + ", rangeEnd=" + rangeEnd + ", objectSize=" + objectSize
      + ", acceptRanges=" + acceptRanges + '}';
  }
}
