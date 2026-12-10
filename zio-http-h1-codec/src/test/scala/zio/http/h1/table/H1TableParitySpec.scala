/*
 * Copyright 2021 - 2023 Sporta Technologies PVT LTD & the ZIO HTTP contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package zio.http.h1.table

import scala.collection.mutable.ListBuffer

import zio.blocks.chunk.Chunk
import zio.test._

import zio.http.h1.BodyPolicy
import zio.http.h1.H1Decoder
import zio.http.h1.H1Error
import zio.http.h1.H1Head
import zio.http.h1.H1Limits
import zio.http.h1.H1Request

/**
 * Differential harness: the table machine must be observationally identical to
 * [[H1Decoder]] - same accepted requests (method, target, headers, body,
 * framing, trailers), same [[H1Head]] callbacks, same first error *class*, same
 * poisoning, and the same `bufferedBytes` after *every* feed.
 *
 * Every corpus item is run:
 *
 *   - as one feed,
 *   - at every split point (prefix + suffix),
 *   - byte-at-a-time,
 *
 * under both body policies. Error message text is also compared and reported;
 * where it differs, the class comparison is the contract (see the test
 * message).
 */
object H1TableParitySpec extends ZIOSpecDefault {

  override def spec =
    suite("H1TableParitySpec")(
      test("single feed: table machine == H1Decoder for the whole corpus") {
        verdict(runCorpus("single"))
      },
      test("every split point: table machine == H1Decoder for the whole corpus") {
        verdict(runCorpus("splits"))
      },
      test("byte-at-a-time: table machine == H1Decoder for the whole corpus") {
        verdict(runCorpus("bytewise"))
      },
    )

  // ----------------------------------------------------------------- harness

  private def runCorpus(mode: String): List[String] = {
    val mismatches = List.newBuilder[String]
    Corpus.all.foreach { item =>
      val bytes    = wire(item.wire)
      val selected = mode match {
        case "single"   => List(("single", List(bytes)))
        case "splits"   =>
          (0 to bytes.length).toList
            .map(index => ("split@" + index, List(bytes.slice(0, index), bytes.slice(index, bytes.length))))
        case "bytewise" =>
          List(("byte-at-a-time", (0 until bytes.length).toList.map(index => bytes.slice(index, index + 1))))
        case other      => throw new IllegalArgumentException("unknown feed mode: " + other)
      }
      selected.foreach { case (variantName, feeds) =>
        List(BodyPolicy.Buffer, BodyPolicy.Discard).foreach { policy =>
          val label   = item.name + "/" + variantName + "/" + policyName(policy)
          val oracle  = traceDecoder(item.limits, policy, feeds)
          val machine = traceTable(item.limits, policy, feeds)
          mismatches ++= compare(label, oracle, machine)
        }
      }
    }
    mismatches.result()
  }

  private def traceDecoder(limits: H1Limits, policy: BodyPolicy, feeds: List[Chunk[Byte]]): Trace = {
    val heads    = ListBuffer.empty[H1Head]
    val decoder  = new H1Decoder(limits, head => { heads += head; policy })
    val requests = ListBuffer.empty[H1Request]
    val buffered = Vector.newBuilder[Int]
    var failure  = Option.empty[H1Error]
    feeds.foreach { feed =>
      if (failure.isEmpty) {
        decoder.feed(feed) match {
          case Right(decoded) => requests ++= decoded
          case Left(error)    => failure = Some(error)
        }
      }
      buffered += decoder.bufferedBytes
    }
    Trace(
      requests.toList,
      heads.toList,
      failure.map(_.getClass.getSimpleName),
      failure.map(_.message),
      decoder.poisoned,
      buffered.result(),
    )
  }

  private def traceTable(limits: H1Limits, policy: BodyPolicy, feeds: List[Chunk[Byte]]): Trace = {
    val heads    = ListBuffer.empty[H1Head]
    val parser   = new H1TableParser(limits, head => { heads += head; policy })
    val requests = ListBuffer.empty[H1Request]
    val buffered = Vector.newBuilder[Int]
    var failure  = Option.empty[H1Error]
    feeds.foreach { feed =>
      if (failure.isEmpty) {
        parser.feed(feed) match {
          case Right(decoded) => requests ++= decoded
          case Left(error)    => failure = Some(error)
        }
      }
      buffered += parser.bufferedBytes
    }
    Trace(
      requests.toList,
      heads.toList,
      failure.map(_.getClass.getSimpleName),
      failure.map(_.message),
      parser.poisoned,
      buffered.result(),
    )
  }

  private def compare(label: String, oracle: Trace, machine: Trace): List[String] = {
    val out = List.newBuilder[String]
    if (oracle.requests != machine.requests)
      out += label + ": requests differ\n  decoder=" + render(oracle.requests) + "\n  table=" + render(machine.requests)
    if (oracle.heads != machine.heads)
      out += label + ": head callbacks differ\n  decoder=" + render(oracle.heads) + "\n  table=" + render(machine.heads)
    if (oracle.errorClass != machine.errorClass)
      out += label + ": error class differs: decoder=" + oracle.errorClass + " table=" + machine.errorClass
    if (oracle.errorMessage != machine.errorMessage)
      out += label + ": error message differs: decoder=" + oracle.errorMessage + " table=" + machine.errorMessage
    if (oracle.poisoned != machine.poisoned)
      out += label + ": poisoned differs: decoder=" + oracle.poisoned + " table=" + machine.poisoned
    if (oracle.buffered != machine.buffered)
      out += label + ": bufferedBytes differ: decoder=" + oracle.buffered + " table=" + machine.buffered
    out.result()
  }

  private def render(value: Any): String = {
    val text = String.valueOf(value)
    if (text.length <= 400) text else text.take(400) + "..."
  }

  private def verdict(mismatches: List[String]) =
    if (mismatches.isEmpty) assertTrue(true)
    else {
      val message =
        mismatches.take(12).mkString("\n") +
          (if (mismatches.length > 12) "\n... and " + (mismatches.length - 12) + " more" else "")
      TestResult(TestArrow.make[Any, Boolean](_ => TestTrace.fail(message)))
    }

  private def policyName(policy: BodyPolicy): String =
    policy match {
      case BodyPolicy.Buffer  => "Buffer"
      case BodyPolicy.Discard => "Discard"
      case BodyPolicy.Stream  => "Stream"
    }

  private def wire(value: String): Chunk[Byte] =
    Chunk.fromArray(value.getBytes("ISO-8859-1"))

  private final case class Trace(
    requests: List[H1Request],
    heads: List[H1Head],
    errorClass: Option[String],
    errorMessage: Option[String],
    poisoned: Boolean,
    buffered: Vector[Int],
  )

  // ------------------------------------------------------------------ corpus

  private object Corpus {

    final case class Item(name: String, wire: String, limits: H1Limits)

    private val Default = H1Limits.Default

    val all: List[Item] =
      List(
        Item("simple-get", "GET /hello HTTP/1.1\r\nHost: example.com\r\n\r\n", Default),
        Item("fixed-body", "POST /submit HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello", Default),
        Item("fixed-body-cl-zero", "POST /zero HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n", Default),
        Item(
          "chunked",
          "POST /upload HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
          Default,
        ),
        Item(
          "chunked-two-chunks",
          "POST /upload HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n",
          Default,
        ),
        Item(
          "chunked-trailers",
          "POST /upload HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nTrailer: X-Sum\r\n\r\n5\r\nhello\r\n0\r\nX-Sum: 1\r\n\r\n",
          Default,
        ),
        Item(
          "chunked-empty-body",
          "POST /upload HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
          Default,
        ),
        Item(
          "chunk-size-hex",
          "POST /hex HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\na\r\n0123456789\r\n0\r\n\r\n",
          Default,
        ),
        Item(
          "expect-continue",
          "POST /e HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\nbody",
          Default,
        ),
        Item(
          "expect-unsupported",
          "POST /e HTTP/1.1\r\nHost: x\r\nExpect: 200-ok\r\n\r\n",
          Default,
        ),
        Item(
          "pipelined-pair",
          "GET /1 HTTP/1.1\r\nHost: x\r\n\r\nGET /2 HTTP/1.1\r\nHost: x\r\n\r\n",
          Default,
        ),
        Item(
          "malformed-cl-te",
          "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\nhello",
          Default,
        ),
        Item(
          "duplicate-cl",
          "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\nhello",
          Default,
        ),
        Item(
          "obs-fold",
          "GET / HTTP/1.1\r\nHost: x\r\nX-A: 1\r\n  continued\r\n\r\n",
          Default,
        ),
        Item(
          "oversize-request-line",
          "GET /" + ("a" * 300) + " HTTP/1.1\r\nHost: x\r\n\r\n",
          Default.copy(maxRequestLineLength = 256),
        ),
        Item(
          "oversize-header-section",
          "GET / HTTP/1.1\r\nHost: x\r\nX-Long: " + ("v" * 80) + "\r\n\r\n",
          Default.copy(maxHeaderSectionBytes = 64),
        ),
        Item(
          "too-many-headers",
          "GET / HTTP/1.1\r\nHost: x\r\nA: 1\r\nB: 2\r\n\r\n",
          Default.copy(maxHeaderCount = 2),
        ),
        Item(
          "header-name-too-long",
          "GET / HTTP/1.1\r\nHost: x\r\nLong-Header-Name: 1\r\n\r\n",
          Default.copy(maxHeaderNameLength = 8),
        ),
        Item(
          "header-value-too-long",
          "GET / HTTP/1.1\r\nHost: x\r\nA: 123456789\r\n\r\n",
          Default.copy(maxHeaderValueLength = 8),
        ),
        Item("bare-lf", "GET / HTTP/1.1\nHost: x\r\n\r\n", Default),
        Item("lone-cr", "GET / HTTP/1.1\rHost: x\r\n\r\n", Default),
        Item(
          "bad-chunk-terminator",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhelloXX0\r\n\r\n",
          Default,
        ),
        Item(
          "unannounced-trailer",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Sum: 1\r\n\r\n",
          Default,
        ),
        Item(
          "trailer-framing-header",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nContent-Length: 0\r\n\r\n",
          Default,
        ),
        Item("no-host", "GET / HTTP/1.1\r\n\r\n", Default),
        Item("http-1-0", "GET / HTTP/1.0\r\nHost: x\r\n\r\n", Default),
        Item(
          "absolute-form-host-mismatch",
          "GET http://example.com/y HTTP/1.1\r\nHost: other.com\r\n\r\n",
          Default,
        ),
        Item("trailing-bytes", "GET / HTTP/1.1\r\nHost: x\r\n\r\nG", Default),
        Item("high-byte-in-header", "GET / HTTP/1.1\r\nHost: x\r\nX-A: \u0080\r\n\r\n", Default),
        Item(
          "body-too-large",
          "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 20\r\n\r\n01234567890123456789",
          Default.copy(maxUndecodedBytes = 16),
        ),
        Item(
          "absolute-form-default-port",
          "GET http://example.com:80/y HTTP/1.1\r\nHost: example.com\r\n\r\n",
          Default,
        ),
        Item(
          "absolute-form-https-default-port",
          "GET https://example.com/y HTTP/1.1\r\nHost: example.com:443\r\n\r\n",
          Default,
        ),
        Item(
          "absolute-form-port-mismatch",
          "GET http://example.com:8080/y HTTP/1.1\r\nHost: example.com\r\n\r\n",
          Default,
        ),
        Item(
          "absolute-form-malformed-port",
          "GET http://example.com:abc/y HTTP/1.1\r\nHost: example.com\r\n\r\n",
          Default,
        ),
        Item(
          "absolute-form-ipv6-authority",
          "GET http://[::1]:8080/y HTTP/1.1\r\nHost: [::1]:8080\r\n\r\n",
          Default,
        ),
        Item("multiple-host", "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n", Default),
        Item("empty-host", "GET / HTTP/1.1\r\nHost:   \r\n\r\n", Default),
        Item(
          "multiple-expect",
          "POST / HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nExpect: 100-continue\r\n\r\n",
          Default,
        ),
        Item(
          "unsupported-transfer-coding",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n\r\n",
          Default,
        ),
        Item(
          "duplicate-transfer-encoding",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
          Default,
        ),
        Item(
          "trailer-without-chunked",
          "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\nTrailer: X-A\r\n\r\n",
          Default,
        ),
        Item(
          "empty-chunk-size-line",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n\r\n",
          Default,
        ),
        Item(
          "invalid-chunk-size",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
          Default,
        ),
        Item(
          "chunk-size-over-retention",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n14\r\n01234567890123456789\r\n0\r\n\r\n",
          Default.copy(maxUndecodedBytes = 16),
        ),
        Item(
          "trailer-section-limit",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Trailer: 0123456789\r\n\r\n",
          Default.copy(maxTrailerSectionBytes = 16),
        ),
        Item(
          "trailer-count-limit",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nTrailer: X-A, X-B\r\n\r\n0\r\nX-A: 1\r\nX-B: 2\r\n\r\n",
          Default.copy(maxTrailerCount = 1),
        ),
        Item(
          "trailer-name-limit",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nTrailer: X-Trailer-Name\r\n\r\n0\r\nX-Trailer-Name: 1\r\n\r\n",
          Default.copy(maxHeaderNameLength = 8),
        ),
        Item(
          "comma-announced-trailers",
          "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nTrailer: X-A, X-B\r\n\r\n0\r\nX-A: 1\r\nX-B: 2\r\n\r\n",
          Default,
        ),
        Item("request-line-extra-space", "GET /a b HTTP/1.1\r\nHost: x\r\n\r\n", Default),
        Item("invalid-method-char", "G@T / HTTP/1.1\r\nHost: x\r\n\r\n", Default),
        Item("unsupported-version", "GET / HTTP/2.0\r\nHost: x\r\n\r\n", Default),
        Item("header-without-colon", "GET / HTTP/1.1\r\nHost: x\r\nX-A\r\n\r\n", Default),
        Item("whitespace-before-colon", "GET / HTTP/1.1\r\nHost: x\r\nX-A : 1\r\n\r\n", Default),
        Item("invalid-header-name", "GET / HTTP/1.1\r\nHost: x\r\nX@A: 1\r\n\r\n", Default),
        Item("bare-lf-in-headers", "GET / HTTP/1.1\r\nHost: x\nX-A: 1\r\n\r\n", Default),
        Item("lone-cr-in-headers", "GET / HTTP/1.1\r\nHost: x\rX-A: 1\r\n\r\n", Default),
      )
  }
}
