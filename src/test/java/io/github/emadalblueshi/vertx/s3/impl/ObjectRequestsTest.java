package io.github.emadalblueshi.vertx.s3.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.emadalblueshi.vertx.s3.S3CopyObjectOptions;
import io.github.emadalblueshi.vertx.s3.S3ListObjectsOptions;
import io.github.emadalblueshi.vertx.s3.S3MetadataDirective;
import io.github.emadalblueshi.vertx.s3.S3ObjectMetadata;
import io.github.emadalblueshi.vertx.s3.S3PutObjectOptions;
import io.vertx.core.MultiMap;

class ObjectRequestsTest {

  // --- keys ---

  @ParameterizedTest
  @ValueSource(strings = {"a", "dir/sub/file.txt", "a b+c=d&e?f#g%h", "ünïcødé/文件", "..", "a//b", " lead"})
  void validKeys(String key) {
    assertNull(ObjectRequests.keyProblem(key));
  }

  @Test
  void keyLimitIs1024BytesOfUtf8() {
    assertNull(ObjectRequests.keyProblem("k".repeat(1024)));
    assertEquals("The object key is longer than 1024 bytes in UTF-8", ObjectRequests.keyProblem("k".repeat(1025)));
    assertNull(ObjectRequests.keyProblem("é".repeat(512)), "512 two-byte characters are 1024 bytes");
    assertEquals("The object key is longer than 1024 bytes in UTF-8", ObjectRequests.keyProblem("é".repeat(513)));
  }

  @Test
  void invalidKeys() {
    assertEquals("The object key is required", ObjectRequests.keyProblem(null));
    assertEquals("The object key must not be empty", ObjectRequests.keyProblem(""));
    assertEquals("The object key is not valid Unicode (unpaired surrogate)", ObjectRequests.keyProblem("a\uD800b"));
  }

  // --- ranges ---

  @ParameterizedTest
  @ValueSource(strings = {"bytes=0-0", "bytes=0-99", "bytes=100-", "bytes=-1", "bytes=5-5", "bytes=999999999999999999-",
    "Bytes=0-9", "BYTES=100-", "bYtEs=-1"})
  void validRanges(String range) {
    assertNull(ObjectRequests.rangeProblem(range));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "0-99", "bytes=", "bytes=-", "bytes=a-b", "bytes=0-1,5-6", "items=0-1", " bytes=0-1",
    "bytes=0-1 ", "bytes=1234567890123456789-", "Bytes=0-1,5-6", "byte\u017F=0-1"})
  void malformedRanges(String range) {
    assertTrue(ObjectRequests.rangeProblem(range).startsWith("Invalid range \"" + range + "\": expected"),
      ObjectRequests.rangeProblem(range));
  }

  @Test
  void semanticallyInvalidRanges() {
    assertEquals("Invalid range \"bytes=5-2\": the first byte is after the last", ObjectRequests.rangeProblem("bytes=5-2"));
    assertEquals("Invalid range \"bytes=-0\": the suffix length must be positive", ObjectRequests.rangeProblem("bytes=-0"));
    assertEquals("The range is required", ObjectRequests.rangeProblem(null));
  }

  @Test
  void theUnitIsSentInLowercase() {
    assertEquals("bytes=0-9", ObjectRequests.canonicalRange("Bytes=0-9"));
    assertEquals("bytes=100-", ObjectRequests.canonicalRange("BYTES=100-"));
    assertEquals("bytes=-5", ObjectRequests.canonicalRange("bYtEs=-5"));
    assertEquals("bytes=007-9", ObjectRequests.canonicalRange("bytes=007-9"), "only the unit changes");
  }

  // --- 206 responses ---

  @Test
  void contentRangesParse() {
    assertContentRange(0, 9, 10, "bytes 0-9/10");
    assertContentRange(2, 4, 10, "Bytes 2-4/10");
    assertContentRange(5, 5, -1, "BYTES 5-5/*");
    assertContentRange(0, 0, 1, "bytes 0-0/1");
    assertContentRange(9, 0, 10, "bytes 9-0/10"); // the bounds are checked apart
    assertContentRange(0, 999999999999999999L, -1, "bytes 0-999999999999999999/*");
  }

  private static void assertContentRange(long first, long last, long size, String value) {
    ObjectRequests.ContentRange range = ObjectRequests.ContentRange.parse(value);
    assertEquals(first, range.first, value);
    assertEquals(last, range.last, value);
    assertEquals(size, range.size, value);
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "bytes */10", "bytes 0-9", "bytes 0-9/", "bytes=0-9/10", "bytes  0-9/10", " bytes 0-9/10",
    "bytes 0-9/10 ", "items 0-9/10", "bytes -1-9/10", "bytes 0--1/0", "bytes 0-9/1x", "bytes 0-9/10/10",
    "bytes 0-1234567890123456789/*", "bytes 0-9/10, bytes 20-29/30", "byte\u017F 0-9/10"})
  void malformedContentRangesDontParse(String value) {
    assertNull(ObjectRequests.ContentRange.parse(value));
  }

  /** Range, Content-Range and Content-Length of a 206 that S3 would send. */
  static Stream<Arguments> accepted206s() {
    return Stream.of(
      Arguments.of("bytes=2-4", "bytes 2-4/10", "3"),
      Arguments.of("bytes=5-99", "bytes 5-9/10", "5"),
      Arguments.of("bytes=0-0", "bytes 0-0/1", "1"),
      Arguments.of("bytes=7-", "bytes 7-9/10", "3"),
      Arguments.of("bytes=0-", "bytes 0-9/10", "10"),
      Arguments.of("bytes=-3", "bytes 7-9/10", "3"),
      Arguments.of("bytes=-30", "bytes 0-9/10", "10"),
      Arguments.of("bytes=2-4", "Bytes 2-4/10", "3"),
      // The size unknown: only what the range fixes
      Arguments.of("bytes=2-4", "bytes 2-4/*", "3"),
      Arguments.of("bytes=2-4", "bytes 2-3/*", "2"),
      Arguments.of("bytes=7-", "bytes 7-9/*", "3"),
      Arguments.of("bytes=7-", "bytes 7-7/*", "1"),
      Arguments.of("bytes=-3", "bytes 7-9/*", "3"),
      Arguments.of("bytes=-3", "bytes 8-9/*", "2"),
      Arguments.of("bytes=-30", "bytes 0-9/*", "10"));
  }

  @ParameterizedTest
  @MethodSource("accepted206s")
  void a206WithTheRangeS3ReturnsIsAccepted(String range, String contentRange, String contentLength) {
    assertNull(partialContent(range, contentRange, contentLength));
  }

  /** Range, Content-Range and Content-Length of a 206, and the reason it is rejected. */
  static Stream<Arguments> rejected206s() {
    return Stream.of(
      Arguments.of("bytes=2-4", null, "3", "no Content-Range"),
      Arguments.of("bytes=-1", "bytes 0--1/0", "0",
        "Content-Range \"bytes 0--1/0\" is not bytes first-last/size or bytes first-last/*"),
      Arguments.of("bytes=2-4", "bytes */10", "3",
        "Content-Range \"bytes */10\" is not bytes first-last/size or bytes first-last/*"),
      Arguments.of("bytes=2-4", "bytes 4-2/10", "3", "Content-Range \"bytes 4-2/10\": the first byte is after the last"),
      Arguments.of("bytes=2-", "bytes 2-10/10", "9",
        "Content-Range \"bytes 2-10/10\": the last byte is past the end of the object"),
      Arguments.of("bytes=-1", "bytes 0-0/0", "1", "Content-Range \"bytes 0-0/0\": the last byte is past the end of the object"),
      Arguments.of("bytes=2-4", "bytes 2-4/10", null, "no Content-Length for the 3 bytes of Content-Range \"bytes 2-4/10\""),
      Arguments.of("bytes=2-4", "bytes 2-4/10", "4",
        "Content-Length 4 doesn't match the 3 bytes of Content-Range \"bytes 2-4/10\""),
      Arguments.of("bytes=2-4", "bytes 1-3/10", "3", "Content-Range \"bytes 1-3/10\" should be \"bytes 2-4/10\""),
      Arguments.of("bytes=2-4", "bytes 2-3/10", "2", "Content-Range \"bytes 2-3/10\" should be \"bytes 2-4/10\""),
      Arguments.of("bytes=5-99", "bytes 5-8/10", "4", "Content-Range \"bytes 5-8/10\" should be \"bytes 5-9/10\""),
      Arguments.of("bytes=7-", "bytes 7-8/10", "2", "Content-Range \"bytes 7-8/10\" should be \"bytes 7-9/10\""),
      Arguments.of("bytes=-3", "bytes 6-8/10", "3", "Content-Range \"bytes 6-8/10\" should be \"bytes 7-9/10\""),
      Arguments.of("bytes=-30", "bytes 1-9/10", "9", "Content-Range \"bytes 1-9/10\" should be \"bytes 0-9/10\""),
      Arguments.of("bytes=20-", "bytes 0-9/10", "10",
        "Content-Range \"bytes 0-9/10\": the range requested starts past the end of the object"),
      Arguments.of("bytes=20-29", "bytes 0-9/10", "10",
        "Content-Range \"bytes 0-9/10\": the range requested starts past the end of the object"),
      // The size unknown
      Arguments.of("bytes=2-4", "bytes 1-3/*", "3", "Content-Range \"bytes 1-3/*\" should start at byte 2"),
      Arguments.of("bytes=2-4", "bytes 2-5/*", "4", "Content-Range \"bytes 2-5/*\" should end at byte 4 at the latest"),
      Arguments.of("bytes=7-", "bytes 6-9/*", "4", "Content-Range \"bytes 6-9/*\" should start at byte 7"),
      Arguments.of("bytes=-3", "bytes 6-9/*", "4", "Content-Range \"bytes 6-9/*\" has more than the 3 bytes requested"));
  }

  @ParameterizedTest
  @MethodSource("rejected206s")
  void a206IsRejectedWithItsReason(String range, String contentRange, String contentLength, String reason) {
    assertEquals("Invalid 206 response to the range \"" + range + "\": " + reason,
      partialContent(range, contentRange, contentLength));
  }

  @Test
  void a206MustAnswerARangeAndCarryOneContentRange() {
    MultiMap headers = MultiMap.caseInsensitiveMultiMap().add("Content-Range", "bytes 0-9/10").add("Content-Length", "10");
    assertEquals("Invalid 206 response: the request has no range", ObjectRequests.partialContentProblem(null, 206, headers));
    headers.add("Content-Range", "bytes 0-9/10");
    assertEquals("Invalid 206 response to the range \"bytes=0-\": more than one Content-Range",
      ObjectRequests.partialContentProblem("bytes=0-", 206, headers));
  }

  @Test
  void onlyA206IsChecked() {
    MultiMap none = MultiMap.caseInsensitiveMultiMap();
    assertNull(ObjectRequests.partialContentProblem("bytes=2-4", 200, none), "a 200 carries the whole object");
    assertNull(ObjectRequests.partialContentProblem(null, 200, none));
    assertNull(ObjectRequests.partialContentProblem("bytes=2-4", 204, none));
  }

  private static String partialContent(String range, String contentRange, String contentLength) {
    MultiMap headers = MultiMap.caseInsensitiveMultiMap();
    if (contentRange != null) {
      headers.add("Content-Range", contentRange);
    }
    if (contentLength != null) {
      headers.add("Content-Length", contentLength);
    }
    return ObjectRequests.partialContentProblem(range, 206, headers);
  }

  // --- PutObject headers ---

  @Test
  void noOptionsMeansNoHeaders() {
    assertEquals(List.of(), ObjectRequests.putHeaders(null));
    assertEquals(List.of(), ObjectRequests.putHeaders(new S3PutObjectOptions()));
  }

  @Test
  void contentTypeAndMetadataHeaders() {
    Map<String, String> metadata = new LinkedHashMap<>();
    metadata.put("Owner-Id", "42");
    metadata.put("note", "a value, with spaces");
    List<Map.Entry<String, String>> headers = ObjectRequests.putHeaders(new S3PutObjectOptions()
      .setContentType("image/png").setUserMetadata(metadata));
    assertEquals(List.of(Map.entry("content-type", "image/png"), Map.entry("x-amz-meta-owner-id", "42"),
      Map.entry("x-amz-meta-note", "a value, with spaces")), headers);
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "with space", "colon:", "café", "new\nline", "slash/"})
  void invalidMetadataNames(String name) {
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
      () -> ObjectRequests.putHeaders(new S3PutObjectOptions().setUserMetadata(Map.of(name, "v"))));
    assertTrue(e.getMessage().startsWith("Invalid metadata name"), e.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"café", "line\r\nbreak", "tab\there", "nul\u0000"})
  void invalidMetadataValues(String value) {
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
      () -> ObjectRequests.putHeaders(new S3PutObjectOptions().setUserMetadata(Map.of("name", value))));
    assertEquals("Invalid value for metadata \"name\": use printable US-ASCII", e.getMessage());
  }

  @Test
  void metadataNamesAreCaseInsensitive() {
    Map<String, String> metadata = new LinkedHashMap<>();
    metadata.put("Name", "a");
    metadata.put("NAME", "b");
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
      () -> ObjectRequests.putHeaders(new S3PutObjectOptions().setUserMetadata(metadata)));
    assertEquals("Duplicate metadata name \"name\" (names are case-insensitive)", e.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "text/plain\r\nX-Injected: 1", "téxt/plain"})
  void invalidContentTypes(String contentType) {
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
      () -> ObjectRequests.putHeaders(new S3PutObjectOptions().setContentType(contentType)));
    assertEquals("The content type must be non-empty printable US-ASCII", e.getMessage());
  }

  // --- response metadata ---

  @Test
  void metadataFromResponseHeaders() {
    MultiMap headers = MultiMap.caseInsensitiveMultiMap()
      .add("Content-Length", "1234")
      .add("Content-Type", "text/csv")
      .add("ETag", "\"0123abc\"")
      .add("Last-Modified", "Fri, 20 Nov 2026 10:15:30 GMT")
      .add("X-Amz-Meta-Owner-Id", "42")
      .add("x-amz-meta-note", "hello")
      .add("x-amz-request-id", "not-metadata");
    S3ObjectMetadata metadata = ObjectRequests.metadata(headers);
    assertEquals(1234, metadata.getContentLength());
    assertEquals("text/csv", metadata.getContentType());
    assertEquals("\"0123abc\"", metadata.getEtag());
    assertEquals(Instant.parse("2026-11-20T10:15:30Z"), metadata.getLastModified());
    assertEquals(Map.of("owner-id", "42", "note", "hello"), metadata.getUserMetadata());
  }

  @Test
  void missingOrInvalidHeadersAreLenient() {
    S3ObjectMetadata metadata = ObjectRequests.metadata(MultiMap.caseInsensitiveMultiMap()
      .add("Content-Length", "lots").add("Last-Modified", "yesterday"));
    assertEquals(-1, metadata.getContentLength());
    assertNull(metadata.getContentType());
    assertNull(metadata.getEtag());
    assertNull(metadata.getLastModified());
    assertEquals(Map.of(), metadata.getUserMetadata());
  }

  @Test
  void ofTheRangeMetadataHeadersSetOnlyAcceptRanges() {
    S3ObjectMetadata metadata = ObjectRequests.metadata(MultiMap.caseInsensitiveMultiMap()
      .add("Content-Length", "10").add("Accept-Ranges", "bytes").add("Content-Range", "bytes 2-4/10"));
    assertEquals("bytes", metadata.getAcceptRanges());
    assertEquals(10, metadata.getContentLength());
    assertEquals(-1, metadata.getStatusCode());
    assertEquals(-1, metadata.getRangeStart());
    assertEquals(-1, metadata.getRangeEnd());
    assertEquals(-1, metadata.getObjectSize());
    assertNull(ObjectRequests.metadata(MultiMap.caseInsensitiveMultiMap()).getAcceptRanges());
  }

  @Test
  void a206sMetadataCarriesItsRangeAndTheObjectsSize() {
    S3ObjectMetadata metadata = ObjectRequests.streamMetadata(206, MultiMap.caseInsensitiveMultiMap()
      .add("Content-Range", "bytes 2-4/10").add("Content-Length", "3").add("Accept-Ranges", "bytes"));
    assertEquals(206, metadata.getStatusCode());
    assertEquals(2, metadata.getRangeStart());
    assertEquals(4, metadata.getRangeEnd());
    assertEquals(10, metadata.getObjectSize());
    assertEquals(3, metadata.getContentLength());
    assertEquals("bytes", metadata.getAcceptRanges());

    S3ObjectMetadata unknownSize = ObjectRequests.streamMetadata(206, MultiMap.caseInsensitiveMultiMap()
      .add("Content-Range", "bytes 2-4/*").add("Content-Length", "3"));
    assertEquals(2, unknownSize.getRangeStart());
    assertEquals(4, unknownSize.getRangeEnd());
    assertEquals(-1, unknownSize.getObjectSize());
    assertNull(unknownSize.getAcceptRanges());
  }

  @Test
  void anyOtherResponsesObjectSizeIsItsContentLength() {
    S3ObjectMetadata whole = ObjectRequests.streamMetadata(200, MultiMap.caseInsensitiveMultiMap()
      .add("Content-Length", "10").add("Content-Range", "bytes 2-4/10"));
    assertEquals(200, whole.getStatusCode());
    assertEquals(-1, whole.getRangeStart(), "a 200's Content-Range is ignored");
    assertEquals(-1, whole.getRangeEnd());
    assertEquals(10, whole.getObjectSize());
    assertEquals(10, whole.getContentLength());

    S3ObjectMetadata chunked = ObjectRequests.streamMetadata(200, MultiMap.caseInsensitiveMultiMap());
    assertEquals(-1, chunked.getObjectSize());
    assertEquals(-1, chunked.getContentLength());
  }

  // --- ListObjectsV2 ---

  @Test
  void listQueryAlwaysAsksForUrlEncodingAndSkipsUnsetOptions() {
    assertEquals(List.of(Map.entry("list-type", "2"), Map.entry("encoding-type", "url")), ObjectRequests.listQuery(null));
    assertEquals(List.of(Map.entry("list-type", "2"), Map.entry("encoding-type", "url")),
      ObjectRequests.listQuery(new S3ListObjectsOptions().setPrefix("").setDelimiter("")));
    assertEquals(List.of(Map.entry("list-type", "2"), Map.entry("encoding-type", "url"), Map.entry("prefix", "a b/"),
        Map.entry("delimiter", "/"), Map.entry("max-keys", "3"), Map.entry("continuation-token", "t+/="),
        Map.entry("start-after", "k")),
      ObjectRequests.listQuery(new S3ListObjectsOptions().setPrefix("a b/").setDelimiter("/").setMaxKeys(3)
        .setContinuationToken("t+/=").setStartAfter("k")));
  }

  @Test
  void listOptionsMustBeValidUnicode() {
    assertNull(ObjectRequests.listProblem(null));
    assertNull(ObjectRequests.listProblem(new S3ListObjectsOptions().setPrefix("\u0645\u062c\u0644\u062f/")));
    assertEquals("The prefix is not valid Unicode (unpaired surrogate)",
      ObjectRequests.listProblem(new S3ListObjectsOptions().setPrefix("a\uDC00")));
    assertEquals("The startAfter is not valid Unicode (unpaired surrogate)",
      ObjectRequests.listProblem(new S3ListObjectsOptions().setStartAfter("\uD800")));
  }

  // --- CopyObject ---

  @Test
  void copySourceEncodesTheKeyAsInAPath() {
    assertEquals("/b/dir/sub%20dir/a%2Bb%25c%3Fd%23e.txt",
      ObjectRequests.copySource("b", "dir/sub dir/a+b%c?d#e.txt"));
    assertEquals("/b/%C3%BCn%C3%AFc%C3%B8d%C3%A9/%E6%96%87%E4%BB%B6",
      ObjectRequests.copySource("b", "\u00fcn\u00efc\u00f8d\u00e9/\u6587\u4ef6"));
    assertEquals("/b/symbols%20%26%3D%3B%3A%40%24%2C%27%28%29%2A%21~-_.",
      ObjectRequests.copySource("b", "symbols &=;:@$,'()*!~-_."));
    assertEquals("/b/percent%2520literal", ObjectRequests.copySource("b", "percent%20literal"),
      "a literal % is encoded");
    assertEquals("/b/a//b/", ObjectRequests.copySource("b", "a//b/"), "slashes are kept, as in a path");
  }

  @Test
  void copyKeepingTheMetadataSendsOnlyTheSource() {
    assertEquals(List.of(Map.entry("x-amz-copy-source", "/src/a%20b")),
      ObjectRequests.copyHeaders("src", "a b", "dst", "a b", null));
    assertEquals(List.of(Map.entry("x-amz-copy-source", "/src/a")),
      ObjectRequests.copyHeaders("src", "a", "src", "b", new S3CopyObjectOptions()));
  }

  @Test
  void copyReplacingTheMetadataSendsTheDirectiveContentTypeAndMetadata() {
    assertEquals(List.of(Map.entry("x-amz-copy-source", "/src/a"), Map.entry("x-amz-metadata-directive", "REPLACE"),
        Map.entry("content-type", "video/mp4"), Map.entry("x-amz-meta-title", "Clip")),
      ObjectRequests.copyHeaders("src", "a", "dst", "b", new S3CopyObjectOptions()
        .setMetadataDirective(S3MetadataDirective.REPLACE).setContentType("video/mp4")
        .putUserMetadata("Title", "Clip")));
    // Nothing given: the copy gets no user metadata, and the server's default content type
    assertEquals(List.of(Map.entry("x-amz-copy-source", "/src/a"), Map.entry("x-amz-metadata-directive", "REPLACE")),
      ObjectRequests.copyHeaders("src", "a", "dst", "b", new S3CopyObjectOptions()
        .setMetadataDirective(S3MetadataDirective.REPLACE)));
    // Onto itself: how an object's metadata is changed in place
    assertEquals(List.of(Map.entry("x-amz-copy-source", "/b/k"), Map.entry("x-amz-metadata-directive", "REPLACE")),
      ObjectRequests.copyHeaders("b", "k", "b", "k", new S3CopyObjectOptions()
        .setMetadataDirective(S3MetadataDirective.REPLACE)));
  }

  @Test
  void copyKeepingTheMetadataRejectsMetadataAndCopiesOntoItself() {
    String needsReplace = "A content type or user metadata needs the REPLACE metadata directive (with COPY, the copy "
      + "keeps the source's)";
    assertEquals(needsReplace, assertThrows(IllegalArgumentException.class, () -> ObjectRequests.copyHeaders("b", "a",
      "b", "c", new S3CopyObjectOptions().setContentType("text/plain"))).getMessage());
    assertEquals(needsReplace, assertThrows(IllegalArgumentException.class, () -> ObjectRequests.copyHeaders("b", "a",
      "b", "c", new S3CopyObjectOptions().putUserMetadata("k", "v"))).getMessage());
    String ontoItself = "Copying an object onto itself needs the REPLACE metadata directive";
    assertEquals(ontoItself, assertThrows(IllegalArgumentException.class,
      () -> ObjectRequests.copyHeaders("b", "k", "b", "k", null)).getMessage());
    assertEquals(ontoItself, assertThrows(IllegalArgumentException.class,
      () -> ObjectRequests.copyHeaders("b", "k", "b", "k", new S3CopyObjectOptions())).getMessage());
    // The same key in another bucket, or another key (keys are case-sensitive), is another object
    assertEquals(1, ObjectRequests.copyHeaders("b", "k", "c", "k", null).size());
    assertEquals(1, ObjectRequests.copyHeaders("b", "k", "b", "K", null).size());
  }

  @Test
  void copyReplacingTheMetadataChecksItAsPutObjectDoes() {
    assertEquals("The content type must be non-empty printable US-ASCII", assertThrows(IllegalArgumentException.class,
      () -> ObjectRequests.copyHeaders("b", "a", "b", "c", new S3CopyObjectOptions()
        .setMetadataDirective(S3MetadataDirective.REPLACE).setContentType("t\u00e9xt/plain"))).getMessage());
    assertTrue(assertThrows(IllegalArgumentException.class, () -> ObjectRequests.copyHeaders("b", "a", "b", "c",
        new S3CopyObjectOptions().setMetadataDirective(S3MetadataDirective.REPLACE).putUserMetadata("with space", "v")))
      .getMessage().startsWith("Invalid metadata name"));
    Map<String, String> duplicates = new LinkedHashMap<>();
    duplicates.put("Name", "a");
    duplicates.put("NAME", "b");
    assertEquals("Duplicate metadata name \"name\" (names are case-insensitive)", assertThrows(
      IllegalArgumentException.class, () -> ObjectRequests.copyHeaders("b", "a", "b", "c", new S3CopyObjectOptions()
        .setMetadataDirective(S3MetadataDirective.REPLACE).setUserMetadata(duplicates))).getMessage());
  }
}
