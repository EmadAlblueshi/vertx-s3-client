package io.github.emadalblueshi.vertx.s3.impl;

import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.emadalblueshi.vertx.s3.S3CopyObjectOptions;
import io.github.emadalblueshi.vertx.s3.S3ListObjectsOptions;
import io.github.emadalblueshi.vertx.s3.S3MetadataDirective;
import io.github.emadalblueshi.vertx.s3.S3ObjectMetadata;
import io.github.emadalblueshi.vertx.s3.S3PutObjectOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.http.HttpHeaders;

/**
 * Object-request checks and header mapping, all done before any I/O or from response headers.
 * Check methods return a problem description, or {@code null} when the input is valid.
 */
final class ObjectRequests {

  static final String META_PREFIX = "x-amz-meta-";
  /** Names a copy's source object. */
  static final String COPY_SOURCE = "x-amz-copy-source";
  /** Tells a copy what to do with the source's metadata; S3's default is {@code COPY}. */
  static final String METADATA_DIRECTIVE = "x-amz-metadata-directive";

  private static final int MAX_KEY_BYTES = 1024;
  /** The unit is case-insensitive, in US-ASCII only, as RFC 9110 defines it. */
  private static final Pattern RANGE = Pattern.compile("(?i:bytes)=(?:(\\d{1,18})-(\\d{0,18})|-(\\d{1,18}))");
  /** As a {@code 206} carries it, the size {@code *} when unknown; {@link ContentRange#parse}. */
  private static final Pattern CONTENT_RANGE = Pattern.compile("(?i:bytes) (\\d{1,18})-(\\d{1,18})/(?:(\\d{1,18})|\\*)");
  private static final Pattern TOKEN = Pattern.compile("[!#$%&'*+.^_`|~0-9A-Za-z-]+");
  private static final Pattern HEADER_VALUE = Pattern.compile("[\\x20-\\x7E]*");

  private ObjectRequests() {
  }

  /** S3 keys: 1 to 1024 bytes of valid UTF-8. Everything else (e.g. {@code /}, spaces, unicode) is encoded on the wire. */
  static String keyProblem(String key) {
    if (key == null) {
      return "The object key is required";
    }
    if (key.isEmpty()) {
      return "The object key must not be empty";
    }
    int utf8 = utf8Length(key);
    if (utf8 < 0) {
      return "The object key is not valid Unicode (unpaired surrogate)";
    }
    if (utf8 > MAX_KEY_BYTES) {
      return "The object key is longer than " + MAX_KEY_BYTES + " bytes in UTF-8";
    }
    return null;
  }

  /** Checks the ListObjectsV2 options ({@code null} means none): text values must be valid Unicode. */
  static String listProblem(S3ListObjectsOptions options) {
    if (options == null) {
      return null;
    }
    String[][] values = {{"prefix", options.getPrefix()}, {"delimiter", options.getDelimiter()},
      {"startAfter", options.getStartAfter()}, {"continuationToken", options.getContinuationToken()}};
    for (String[] value : values) {
      if (value[1] != null && utf8Length(value[1]) < 0) {
        return "The " + value[0] + " is not valid Unicode (unpaired surrogate)";
      }
    }
    return null;
  }

  /**
   * The ListObjectsV2 query: always {@code list-type=2} and {@code encoding-type=url} (so keys
   * of any characters survive the XML response), plus the options that are set and non-empty.
   */
  static List<Map.Entry<String, String>> listQuery(S3ListObjectsOptions options) {
    List<Map.Entry<String, String>> query = new ArrayList<>();
    query.add(Map.entry("list-type", "2"));
    query.add(Map.entry("encoding-type", "url"));
    if (options != null) {
      addIfSet(query, "prefix", options.getPrefix());
      addIfSet(query, "delimiter", options.getDelimiter());
      addIfSet(query, "max-keys", options.getMaxKeys() == null ? null : options.getMaxKeys().toString());
      addIfSet(query, "continuation-token", options.getContinuationToken());
      addIfSet(query, "start-after", options.getStartAfter());
    }
    return query;
  }

  private static void addIfSet(List<Map.Entry<String, String>> query, String name, String value) {
    if (value != null && !value.isEmpty()) {
      query.add(Map.entry(name, value));
    }
  }

  /** The UTF-8 length of {@code value}, or {@code -1} if it isn't valid Unicode. */
  static int utf8Length(String value) {
    try {
      return StandardCharsets.UTF_8.newEncoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .encode(CharBuffer.wrap(value))
        .remaining();
    } catch (CharacterCodingException e) {
      return -1;
    }
  }

  /**
   * A single HTTP byte range: {@code bytes=first-last}, {@code bytes=first-} or
   * {@code bytes=-suffixLength}, the unit case-insensitive.
   */
  static String rangeProblem(String range) {
    if (range == null) {
      return "The range is required";
    }
    Matcher m = RANGE.matcher(range);
    if (!m.matches()) {
      return "Invalid range \"" + range + "\": expected bytes=first-last, bytes=first- or bytes=-suffixLength";
    }
    if (m.group(2) != null && !m.group(2).isEmpty() && Long.parseLong(m.group(1)) > Long.parseLong(m.group(2))) {
      return "Invalid range \"" + range + "\": the first byte is after the last";
    }
    if (m.group(3) != null && Long.parseLong(m.group(3)) == 0) {
      return "Invalid range \"" + range + "\": the suffix length must be positive";
    }
    return null;
  }

  /**
   * A range that {@link #rangeProblem} accepts, as it is sent: the unit, which is
   * case-insensitive, in lowercase ({@code Bytes=0-9} is sent as {@code bytes=0-9}). Silo answers
   * {@code Bytes=0-9} with the whole object, Ceph RGW with the range.
   */
  static String canonicalRange(String range) {
    return "bytes" + range.substring("bytes".length());
  }

  /**
   * What is wrong with a GetObject response of {@code statusCode} to {@code range} (a range in
   * {@linkplain #canonicalRange canonical form}, or {@code null} for a read without one), or
   * {@code null} if nothing is. Only a {@code 206} is checked: a {@code 200} carries the whole
   * object, which RFC 9110 lets a server send for a range. A {@code 206} must answer a range, and
   * carry:
   * <ul>
   *   <li>one {@code Content-Range}, {@code bytes a-b/size} with {@code a <= b < size}, or
   *   {@code bytes a-b/*} with {@code a <= b} (the size unknown);</li>
   *   <li>a {@code Content-Length} of {@code b - a + 1};</li>
   *   <li>the range S3 returns for {@code range}, clamped to the object: from {@code first} to
   *   {@code min(last, size - 1)} for {@code bytes=first-last}, from {@code first} to
   *   {@code size - 1} for {@code bytes=first-}, and from {@code max(0, size - suffix)} to
   *   {@code size - 1} for {@code bytes=-suffix}. With an unknown size, only what {@code range}
   *   alone fixes: the first byte for {@code bytes=first-last} and {@code bytes=first-}, a last
   *   byte at most {@code last}, and at most {@code suffix} bytes for {@code bytes=-suffix}.</li>
   * </ul>
   * The problem quotes the {@code Content-Range} as received: the transport scrubs it.
   */
  static String partialContentProblem(String range, int statusCode, MultiMap headers) {
    if (statusCode != 206) {
      return null;
    }
    if (range == null) {
      return "Invalid 206 response: the request has no range";
    }
    String problem = partialContentProblem(range, headers);
    return problem == null ? null : "Invalid 206 response to the range \"" + range + "\": " + problem;
  }

  private static String partialContentProblem(String range, MultiMap headers) {
    List<String> values = headers.getAll(HttpHeaders.CONTENT_RANGE);
    if (values.isEmpty()) {
      return "no Content-Range";
    }
    if (values.size() > 1) {
      return "more than one Content-Range";
    }
    String quoted = "Content-Range \"" + values.get(0) + "\"";
    ContentRange received = ContentRange.parse(values.get(0));
    if (received == null) {
      return quoted + " is not bytes first-last/size or bytes first-last/*";
    }
    if (received.first > received.last) {
      return quoted + ": the first byte is after the last";
    }
    if (received.size >= 0 && received.last >= received.size) {
      return quoted + ": the last byte is past the end of the object";
    }
    long length = received.last - received.first + 1;
    long contentLength = parseLong(headers.get(HttpHeaders.CONTENT_LENGTH));
    if (contentLength < 0) {
      return "no Content-Length for the " + length + " bytes of " + quoted;
    }
    if (contentLength != length) {
      return "Content-Length " + contentLength + " doesn't match the " + length + " bytes of " + quoted;
    }
    Matcher requested = RANGE.matcher(range);
    if (!requested.matches()) {
      throw new IllegalArgumentException("Not a valid range: " + range);
    }
    long first = number(requested.group(1));
    long last = number(requested.group(2));
    long suffix = number(requested.group(3));
    if (received.size >= 0) {
      long start = suffix >= 0 ? Math.max(0, received.size - suffix) : first;
      long end = last >= 0 ? Math.min(last, received.size - 1) : received.size - 1;
      if (start > end) {
        return quoted + ": the range requested starts past the end of the object";
      }
      if (received.first != start || received.last != end) {
        return quoted + " should be \"bytes " + start + "-" + end + "/" + received.size + "\"";
      }
    } else if (suffix >= 0) {
      if (length > suffix) {
        return quoted + " has more than the " + suffix + " bytes requested";
      }
    } else if (received.first != first) {
      return quoted + " should start at byte " + first;
    } else if (last >= 0 && received.last > last) {
      return quoted + " should end at byte " + last + " at the latest";
    }
    return null;
  }

  /**
   * A {@code Content-Range} as a {@code 206} carries it: the first and last byte of its range, and
   * the object's size, {@code -1} if unknown.
   */
  static final class ContentRange {
    final long first;
    final long last;
    final long size;

    private ContentRange(long first, long last, long size) {
      this.first = first;
      this.last = last;
      this.size = size;
    }

    /**
     * Parses {@code bytes first-last/size} or, for an unknown size, {@code bytes first-last/*}
     * (the unit case-insensitive); {@code null} for any other value, including the
     * {@code bytes *}{@code /size} of a {@code 416}. The bounds aren't checked.
     */
    static ContentRange parse(String value) {
      Matcher m = CONTENT_RANGE.matcher(value);
      if (!m.matches()) {
        return null;
      }
      return new ContentRange(Long.parseLong(m.group(1)), Long.parseLong(m.group(2)), number(m.group(3)));
    }
  }

  /** Whether {@code value} can be sent as a header value by this client: non-empty printable US-ASCII. */
  static boolean isHeaderValue(String value) {
    return value != null && !value.isEmpty() && HEADER_VALUE.matcher(value).matches();
  }

  /** The PutObject headers for {@code options} ({@code null} means none); throws {@link IllegalArgumentException} with the problem. */
  static List<Map.Entry<String, String>> putHeaders(S3PutObjectOptions options) {
    if (options == null) {
      return new ArrayList<>();
    }
    return metadataHeaders(options.getContentType(), options.getUserMetadata());
  }

  /**
   * The CopyObject headers: {@code x-amz-copy-source} and, with {@code REPLACE}, the directive,
   * the content type and the user metadata ({@code null} options mean {@code COPY}). Throws
   * {@link IllegalArgumentException} with the problem: a content type or user metadata with
   * {@code COPY}, which servers would silently ignore, or a copy onto the source itself with
   * {@code COPY}, which they reject.
   */
  static List<Map.Entry<String, String>> copyHeaders(String sourceBucket, String sourceKey, String destinationBucket,
                                                     String destinationKey, S3CopyObjectOptions options) {
    List<Map.Entry<String, String>> headers = new ArrayList<>();
    headers.add(Map.entry(COPY_SOURCE, copySource(sourceBucket, sourceKey)));
    if (options != null && options.getMetadataDirective() == S3MetadataDirective.REPLACE) {
      headers.add(Map.entry(METADATA_DIRECTIVE, S3MetadataDirective.REPLACE.name()));
      headers.addAll(metadataHeaders(options.getContentType(), options.getUserMetadata()));
      return headers;
    }
    if (options != null && (options.getContentType() != null || !options.getUserMetadata().isEmpty())) {
      throw new IllegalArgumentException("A content type or user metadata needs the REPLACE metadata directive (with "
        + "COPY, the copy keeps the source's)");
    }
    if (sourceBucket.equals(destinationBucket) && sourceKey.equals(destinationKey)) {
      throw new IllegalArgumentException("Copying an object onto itself needs the REPLACE metadata directive");
    }
    return headers;
  }

  /**
   * The {@code x-amz-copy-source} value: {@code /bucket/key}, the key encoded as in a request path
   * (RFC 3986, slashes kept), so keys with spaces, {@code +}, {@code %}, {@code ?}, {@code #} or
   * non-ASCII characters reach the server intact.
   */
  static String copySource(String bucket, String key) {
    return "/" + bucket + "/" + S3SignatureV4.uriEncode(key, false);
  }

  /** The content type and user metadata headers; throws {@link IllegalArgumentException} with the problem. */
  private static List<Map.Entry<String, String>> metadataHeaders(String contentType, Map<String, String> userMetadata) {
    List<Map.Entry<String, String>> headers = new ArrayList<>();
    if (contentType != null) {
      if (!isHeaderValue(contentType)) {
        throw new IllegalArgumentException("The content type must be non-empty printable US-ASCII");
      }
      headers.add(Map.entry(HttpHeaders.CONTENT_TYPE.toString(), contentType));
    }
    Map<String, String> seen = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : userMetadata.entrySet()) {
      String name = entry.getKey();
      if (name == null || !TOKEN.matcher(name).matches()) {
        throw new IllegalArgumentException("Invalid metadata name \"" + name + "\": use HTTP token characters "
          + "(letters, digits and !#$%&'*+.^_`|~-)");
      }
      String lower = name.toLowerCase(Locale.ROOT);
      if (seen.put(lower, name) != null) {
        throw new IllegalArgumentException("Duplicate metadata name \"" + lower + "\" (names are case-insensitive)");
      }
      String value = entry.getValue();
      if (value == null || !HEADER_VALUE.matcher(value).matches()) {
        throw new IllegalArgumentException("Invalid value for metadata \"" + name + "\": use printable US-ASCII");
      }
      headers.add(Map.entry(META_PREFIX + lower, value));
    }
    return headers;
  }

  /**
   * The object metadata reported by the headers of a HEAD or GET response, with
   * {@code acceptRanges}; a GetObject response's status code, range and object size are
   * {@link #streamMetadata}'s.
   */
  static S3ObjectMetadata metadata(MultiMap headers) {
    Map<String, String> user = new LinkedHashMap<>();
    for (String name : headers.names()) {
      if (name.regionMatches(true, 0, META_PREFIX, 0, META_PREFIX.length()) && name.length() > META_PREFIX.length()) {
        user.put(name.substring(META_PREFIX.length()).toLowerCase(Locale.ROOT), String.join(",", headers.getAll(name)));
      }
    }
    return new S3ObjectMetadata()
      .setContentLength(parseLong(headers.get(HttpHeaders.CONTENT_LENGTH)))
      .setContentType(headers.get(HttpHeaders.CONTENT_TYPE))
      .setEtag(headers.get(HttpHeaders.ETAG))
      .setLastModified(parseHttpDate(headers.get(HttpHeaders.LAST_MODIFIED)))
      .setUserMetadata(user)
      .setAcceptRanges(headers.get(HttpHeaders.ACCEPT_RANGES));
  }

  /**
   * The metadata of a GetObject response that {@link #partialContentProblem} accepts: the
   * {@linkplain #metadata headers' metadata}, the status code and the object's size. A
   * {@code 206}'s {@code Content-Range} gives its range and the object's size; for any other
   * response, the object's size is the {@code Content-Length}.
   */
  static S3ObjectMetadata streamMetadata(int statusCode, MultiMap headers) {
    S3ObjectMetadata metadata = metadata(headers).setStatusCode(statusCode);
    if (statusCode != 206) {
      return metadata.setObjectSize(metadata.getContentLength());
    }
    ContentRange range = ContentRange.parse(headers.get(HttpHeaders.CONTENT_RANGE));
    return metadata.setRangeStart(range.first).setRangeEnd(range.last).setObjectSize(range.size);
  }

  /** {@code digits} as a number, or {@code -1} if absent or empty. */
  private static long number(String digits) {
    return digits == null || digits.isEmpty() ? -1 : Long.parseLong(digits);
  }

  private static long parseLong(String value) {
    if (value == null) {
      return -1;
    }
    try {
      return Long.parseLong(value.trim());
    } catch (NumberFormatException e) {
      return -1;
    }
  }

  private static Instant parseHttpDate(String value) {
    if (value == null) {
      return null;
    }
    try {
      return ZonedDateTime.parse(value.trim(), DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
    } catch (DateTimeParseException e) {
      return null;
    }
  }
}
