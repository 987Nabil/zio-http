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

import scala.collection.mutable.ArrayBuffer
import scala.collection.mutable.ListBuffer

import zio.blocks.chunk.Chunk

import zio.http.h1.BodyPolicy
import zio.http.h1.H1BodyFraming
import zio.http.h1.H1Error
import zio.http.h1.H1Framing
import zio.http.h1.H1Head
import zio.http.h1.H1Header
import zio.http.h1.H1HeaderBlock
import zio.http.h1.H1Headers
import zio.http.h1.H1Limits
import zio.http.h1.H1Request
import zio.http.h1.H1Validation

/**
 * Prototype of Design 4 for the HTTP/1.1 request path: one monomorphic driver
 * loop over the dense [[H1Table]] matrix, with all phase decisions expressed as
 * `(state, event) -> (next state, action code)`.
 *
 * Shape of the loop: classify the next buffered byte (256-entry class table),
 * look up one `Short`, unpack state and action, dispatch the action through a
 * `tableswitch`. There is no per-state `match` in the loop and no megamorphic
 * call site; the per-message hooks ([[onHead]]) run once per request.
 *
 * Parity with the shipped [[zio.http.h1.H1Decoder]] is deliberate and
 * differential-tested split-by-split: the same buffer retention, the same
 * compaction cursors, the same per-line bounds and the same error classes. It
 * is a prototype: the transport still uses `H1Decoder`.
 *
 * Cut line: everything on the request path is modelled (request line, header
 * section, host/Expect/framing validation, fixed body, chunked body, trailers,
 * pipelining, poisoning and retention overflow). Response decoding is not
 * modelled - it has no state-machine shape in the shipped decoder either and
 * stays a restart-per-feed scan.
 */
final class H1TableParser(
  val limits: H1Limits = H1Limits.Default,
  onHead: H1Head => BodyPolicy = _ => BodyPolicy.Buffer,
) {
  private val CR: Byte = 13
  private val LF: Byte = 10

  private var buffer: Array[Byte]   = new Array[Byte](8192)
  private var start: Int            = 0
  private var end: Int              = 0
  private var poisonedFlag: Boolean = false
  private var compactionCount: Long = 0L

  // -------------------------------------------------------- machine registers

  private var state: Int = H1MachineSpec.ReqLine

  /** Start of the line currently being scanned. */
  private var lineStart: Int = 0

  /** First buffer index not yet examined by the byte loop. */
  private var scanFrom: Int = 0

  /** Monotonic count of buffer bytes examined. */
  private var scannedBytesCount: Long = 0L

  // ---------------------------------------------------- per-message registers

  private var method: String                 = null
  private var target: String                 = null
  private val headerBlockBuilder             = new H1HeaderBlock.Builder
  private var headersStart                   = 0
  private var headerCount                    = 0
  private var headerSectionBytes             = 0
  private var currentHeaders: H1Headers      = H1Headers.Empty
  private var framing: H1BodyFraming         = H1BodyFraming.Empty
  private var bodyLength: Long               = 0L
  private var bodyStart: Int                 = 0
  private var bodySeenBytes: Long            = 0L
  private var chunkRemaining: Long           = 0L
  private var dataStart: Int                 = 0
  private val bodyBuffer                     = ArrayBuffer.empty[Byte]
  private val trailerFields                  = ListBuffer.empty[H1Header]
  private var trailerCount                   = 0
  private var trailerSectionBytes            = 0
  private var announcedTrailers: Set[String] = Set.empty[String]
  private var discardBody: Boolean           = false

  def poisoned: Boolean   = poisonedFlag
  def bufferedBytes: Int  = end - start
  def bufferCapacity: Int = buffer.length
  def compactions: Long   = compactionCount

  private[h1] def scannedBytes: Long = scannedBytesCount

  /** The current machine state; exposed for tests and for tracing. */
  def machineState: Int = state

  def feed(bytes: Chunk[Byte]): Either[H1Error, List[H1Request]] = {
    if (poisonedFlag) Left(H1Error.DecoderPoisoned())
    else {
      append(bytes)
      drain()
    }
  }

  /** Array-slice entry point, mirroring [[zio.http.h1.H1Decoder.feed]]. */
  def feed(bytes: Array[Byte], offset: Int, length: Int): Either[H1Error, List[H1Request]] = {
    if (poisonedFlag) Left(H1Error.DecoderPoisoned())
    else {
      append(bytes, offset, length)
      drain()
    }
  }

  // -------------------------------------------------------------- driver loop

  private def drain(): Either[H1Error, List[H1Request]] = {
    val messages         = ListBuffer.empty[H1Request]
    var failure: H1Error = null
    var running          = true
    while (running && (failure eq null)) {
      val event = nextEvent()
      if (event < 0) running = false
      else {
        val packed = H1Table.cell(state, event)
        if (packed == H1Table.Undefined)
          // Unreachable by the spec test: the driver only emits listed events.
          failure = H1Error.InvalidMessage(
            "undefined transition: " + H1MachineSpec.stateName(state) + "/" + H1MachineSpec.eventName(event),
          )
        else {
          val next   = H1Table.nextStateOf(packed)
          val action = H1Table.actionOf(packed)
          failure = applyAction(action, messages)
          state = if (failure eq null) next else H1MachineSpec.Failed
        }
      }
    }
    if (failure ne null) poison(failure)
    else {
      compactRequestBuffer()
      if (end - start > limits.maxUndecodedBytes) poison(H1Error.RetentionOverflow())
      else Right(messages.toList)
    }
  }

  /**
   * Produces the next event for the current state, or `-1` when the current
   * state needs more bytes.
   */
  private def nextEvent(): Int =
    state match {
      case H1MachineSpec.ReqLine | H1MachineSpec.Headers | H1MachineSpec.ChunkSizeLine | H1MachineSpec.TrailerLine =>
        if (scanFrom >= end) -1 else H1Table.byteClass(buffer(scanFrom) & 0xff)
      case H1MachineSpec.ReqLineCR                                                                                 =>
        if (scanFrom >= end) -1
        else if (buffer(scanFrom) == LF) H1MachineSpec.EvLine
        else H1MachineSpec.EvError
      case H1MachineSpec.HeadersCR | H1MachineSpec.TrailerCR                                                       =>
        if (scanFrom >= end) -1
        else if (buffer(scanFrom) == LF) {
          if (scanFrom - 1 == lineStart) H1MachineSpec.EvEndOfHeaders else H1MachineSpec.EvHeaderField
        } else H1MachineSpec.EvError
      case H1MachineSpec.ChunkSizeCR                                                                               =>
        if (scanFrom >= end) -1
        else if (buffer(scanFrom) == LF) H1MachineSpec.EvChunkSize
        else H1MachineSpec.EvError
      case H1MachineSpec.HeadDecide                                                                                =>
        framing match {
          case H1BodyFraming.Empty    => H1MachineSpec.EvNoBody
          case H1BodyFraming.Fixed(_) => H1MachineSpec.EvFixedBody
          case H1BodyFraming.Chunked  => H1MachineSpec.EvChunkedBody
        }
      case H1MachineSpec.BodyFixed                                                                                 =>
        if ((end - bodyStart).toLong >= bodyLength) H1MachineSpec.EvBodyComplete else -1
      case H1MachineSpec.ChunkData                                                                                 =>
        if (chunkRemaining == 0L) H1MachineSpec.EvChunkSizeZero
        else if ((end - dataStart).toLong < chunkRemaining + 2L) -1
        else H1MachineSpec.EvChunkData
      case _                                                                                                       => -1
    }

  // ------------------------------------------------------------------ actions

  private def applyAction(action: Int, messages: ListBuffer[H1Request]): H1Error =
    action match {
      case H1MachineSpec.ActNone              => null
      case H1MachineSpec.ActScanReqByte       => scanReqByte()
      case H1MachineSpec.ActScanHeaderByte    => scanHeaderByte()
      case H1MachineSpec.ActScanChunkSizeByte => scanChunkSizeByte()
      case H1MachineSpec.ActScanTrailerByte   => scanTrailerByte()
      case H1MachineSpec.ActReqCR             => consumeCR()
      case H1MachineSpec.ActHeaderCR          => consumeCR()
      case H1MachineSpec.ActChunkSizeCR       => consumeCR()
      case H1MachineSpec.ActTrailerCR         => consumeCR()
      case H1MachineSpec.ActParseRequestLine  => parseRequestLineAction()
      case H1MachineSpec.ActParseHeaderField  => parseHeaderFieldAction()
      case H1MachineSpec.ActParseTrailerField => parseTrailerFieldAction()
      case H1MachineSpec.ActValidateHead      => validateHeadAction()
      case H1MachineSpec.ActEmitEmpty         => emitEmpty(messages)
      case H1MachineSpec.ActEmitFixed         => emitFixed(messages)
      case H1MachineSpec.ActEmitChunked       => emitChunked(messages)
      case H1MachineSpec.ActBeginChunked      => beginChunked()
      case H1MachineSpec.ActParseChunkSize    => parseChunkSizeAction()
      case H1MachineSpec.ActConsumeChunk      => consumeChunk()
      case H1MachineSpec.ActFailLineEnd       => H1Error.InvalidMessage("line must end with CRLF")
      case H1MachineSpec.ActFailLoneCR        => H1Error.InvalidMessage("lone CR inside a line")
      case _                                  => H1Error.InvalidMessage("unknown action: " + action)
    }

  // Byte scanning: the bound is checked before the byte is consumed, exactly
  // where the shipped decoder's `scanLine` checks it. Zero allocation on the
  // non-failing path.

  private def scanReqByte(): H1Error =
    if (scanFrom + 1 - lineStart > limits.maxRequestLineLength)
      H1Error.LineTooLong("request line exceeds the bound")
    else {
      scannedBytesCount += 1L
      scanFrom += 1
      null
    }

  private def scanHeaderByte(): H1Error = {
    val bound = limits.maxHeaderSectionBytes - headerSectionBytes - 2
    if (scanFrom + 1 - lineStart > bound)
      H1Error.HeaderSectionTooLarge("header section exceeds the bound")
    else {
      scannedBytesCount += 1L
      scanFrom += 1
      null
    }
  }

  private def scanChunkSizeByte(): H1Error =
    if (scanFrom + 1 - lineStart > limits.maxChunkLineLength)
      H1Error.LineTooLong("chunk-size line exceeds the bound")
    else {
      scannedBytesCount += 1L
      scanFrom += 1
      null
    }

  private def scanTrailerByte(): H1Error = {
    val bound = limits.maxTrailerSectionBytes - trailerSectionBytes - 2
    if (scanFrom + 1 - lineStart > bound)
      H1Error.TrailerSectionTooLarge("trailer section exceeds the bound")
    else {
      scannedBytesCount += 1L
      scanFrom += 1
      null
    }
  }

  private def consumeCR(): H1Error = {
    scannedBytesCount += 1L
    scanFrom += 1
    null
  }

  // Line actions. In every one of them `scanFrom` indexes the LF and
  // `scanFrom - 1` the CR that terminated the line.

  private def parseRequestLineAction(): H1Error = {
    val contentEnd = scanFrom - 1
    parseRequestLine(latin1(lineStart, contentEnd)) match {
      case Left(error)                         => error
      case Right((parsedMethod, parsedTarget)) =>
        method = parsedMethod
        target = parsedTarget
        val next = scanFrom + 1
        headersStart = next
        lineStart = next
        scanFrom = next
        null
    }
  }

  private def parseHeaderFieldAction(): H1Error = {
    val contentStart = lineStart
    val contentEnd   = scanFrom - 1
    parseHeaderFieldRange(contentStart, contentEnd) match {
      case Left(error)                                               => error
      case Right((nameOffset, nameLength, valueOffset, valueLength)) =>
        headerSectionBytes += (contentEnd - contentStart) + 2
        headerCount += 1
        if (nameLength > limits.maxHeaderNameLength)
          H1Error.HeaderNameTooLong(
            "header name exceeds the bound: '" + latin1(nameOffset, nameOffset + nameLength) + "'",
          )
        else if (valueLength > limits.maxHeaderValueLength)
          H1Error.HeaderValueTooLong("header value exceeds the bound")
        else if (headerSectionBytes > limits.maxHeaderSectionBytes)
          H1Error.HeaderSectionTooLarge("header section exceeds the bound")
        else if (headerCount > limits.maxHeaderCount)
          H1Error.TooManyHeaders("too many header fields")
        else {
          headerBlockBuilder.add(nameOffset, nameLength, valueOffset, valueLength)
          val next = scanFrom + 1
          lineStart = next
          scanFrom = next
          null
        }
    }
  }

  private def validateHeadAction(): H1Error = {
    val contentEnd = scanFrom - 1
    currentHeaders = H1Headers.fromBlock(headerBlockBuilder.result(buffer, headersStart, contentEnd))
    val next       = scanFrom + 1
    lineStart = next
    scanFrom = next
    bodyStart = next

    validateRequestHost(target, currentHeaders) match {
      case Left(error) => error
      case Right(_)    =>
        H1Framing.resolve(
          currentHeaders,
          limits,
          isResponse = false,
          statusCode = 0,
          requestMethod = method,
        ) match {
          case Left(error)     => error
          case Right(resolved) =>
            validateExpect(currentHeaders) match {
              case Left(error)           => error
              case Right(expectContinue) =>
                framing = resolved
                resolved match {
                  case H1BodyFraming.Fixed(length) => bodyLength = length
                  case _                           => bodyLength = 0L
                }
                discardBody = onHead(H1Head(method, target, currentHeaders, resolved, expectContinue)) ==
                  BodyPolicy.Discard
                null
            }
        }
    }
  }

  private def parseChunkSizeAction(): H1Error = {
    val contentStart = lineStart
    val contentEnd   = scanFrom - 1
    if (contentStart == contentEnd) H1Error.InvalidMessage("empty chunk-size line")
    else if (contentEnd - contentStart > limits.maxChunkLineLength)
      H1Error.LineTooLong("chunk-size line exceeds the bound")
    else
      H1Validation.parseChunkSize(latin1(contentStart, contentEnd)) match {
        case Left(error) => error
        case Right(size) =>
          if (size > limits.maxUndecodedBytes.toLong)
            H1Error.BodyTooLarge("chunk size exceeds the retention bound")
          else if (bodySeenBytes + size > limits.maxUndecodedBytes.toLong)
            H1Error.BodyTooLarge("chunked body exceeds the retention bound")
          else {
            chunkRemaining = size
            val next = scanFrom + 1
            dataStart = next
            lineStart = next
            scanFrom = next
            null
          }
      }
  }

  private def consumeChunk(): H1Error = {
    val dataEnd = dataStart + chunkRemaining.toInt
    if (buffer(dataEnd) != CR || buffer(dataEnd + 1) != LF)
      H1Error.InvalidMessage("chunk data terminator must be CRLF")
    else {
      if (!discardBody) {
        var i = dataStart
        while (i < dataEnd) {
          bodyBuffer += buffer(i)
          i += 1
        }
      }
      bodySeenBytes += chunkRemaining
      scannedBytesCount += chunkRemaining + 2L
      val next = dataEnd + 2
      lineStart = next
      scanFrom = next
      null
    }
  }

  private def parseTrailerFieldAction(): H1Error = {
    val contentStart = lineStart
    val contentEnd   = scanFrom - 1
    parseHeaderField(latin1(contentStart, contentEnd)) match {
      case Left(error)  => error
      case Right(field) =>
        trailerSectionBytes += (contentEnd - contentStart) + 2
        trailerCount += 1
        if (field.name.equalsIgnoreCase("Content-Length") || field.name.equalsIgnoreCase("Transfer-Encoding"))
          H1Error.AmbiguousFraming("framing header inside trailers: '" + field.name + "'")
        else if (field.name.length > limits.maxHeaderNameLength)
          H1Error.HeaderNameTooLong("trailer name exceeds the bound: '" + field.name + "'")
        else if (field.value.length > limits.maxHeaderValueLength)
          H1Error.HeaderValueTooLong("trailer value exceeds the bound")
        else if (trailerSectionBytes > limits.maxTrailerSectionBytes)
          H1Error.TrailerSectionTooLarge("trailer section exceeds the bound")
        else if (trailerCount > limits.maxTrailerCount)
          H1Error.TooManyTrailers("too many trailer fields")
        else {
          trailerFields += field
          val next = scanFrom + 1
          lineStart = next
          scanFrom = next
          null
        }
    }
  }

  private def beginChunked(): H1Error = {
    bodyBuffer.clear()
    announcedTrailers = announcedTrailerNames(currentHeaders)
    null
  }

  private def emitEmpty(messages: ListBuffer[H1Request]): H1Error = {
    emitRequest(messages, lineStart, emptyChunk, H1Headers.Empty)
    null
  }

  private def emitFixed(messages: ListBuffer[H1Request]): H1Error = {
    val length = bodyLength.toInt
    val body   = if (discardBody) emptyChunk else copyChunk(bodyStart, length)
    bodySeenBytes += bodyLength
    scannedBytesCount += length.toLong
    emitRequest(messages, bodyStart + length, body, H1Headers.Empty)
    null
  }

  private def emitChunked(messages: ListBuffer[H1Request]): H1Error = {
    val parsed      = trailerFields.toList
    val unannounced = parsed.find(header => !announcedTrailers.contains(header.name.toLowerCase))
    unannounced match {
      case Some(header) => H1Error.AmbiguousFraming("unannounced trailer field: '" + header.name + "'")
      case None         =>
        emitRequest(
          messages,
          scanFrom + 1,
          if (discardBody) emptyChunk else Chunk.fromArray(bodyBuffer.toArray),
          H1Headers(parsed),
        )
        null
    }
  }

  // ------------------------------------------------------------------ helpers

  private def emitRequest(
    messages: ListBuffer[H1Request],
    next: Int,
    body: Chunk[Byte],
    trailers: H1Headers,
  ): Unit = {
    messages += H1Request(method, target, currentHeaders, body, framing, trailers)
    start = next
    resetMessage()
  }

  private def resetMessage(): Unit = {
    state = H1MachineSpec.ReqLine
    lineStart = start
    scanFrom = start
    method = null
    target = null
    headerBlockBuilder.reset()
    headersStart = 0
    headerCount = 0
    headerSectionBytes = 0
    currentHeaders = H1Headers.Empty
    framing = H1BodyFraming.Empty
    bodyLength = 0L
    bodyStart = 0
    bodySeenBytes = 0L
    discardBody = false
    chunkRemaining = 0L
    dataStart = 0
    bodyBuffer.clear()
    trailerFields.clear()
    trailerCount = 0
    trailerSectionBytes = 0
    announcedTrailers = Set.empty[String]
  }

  private def poison(error: H1Error): Either[H1Error, Nothing] = {
    poisonedFlag = true
    start = 0
    end = 0
    resetMessage()
    Left(error)
  }

  private def compactRequestBuffer(): Unit =
    if (start > 0) {
      val remaining = end - start
      if (remaining > 0) System.arraycopy(buffer, start, buffer, 0, remaining)
      end = remaining
      lineStart -= start
      scanFrom -= start
      bodyStart -= start
      dataStart -= start
      headersStart -= start
      headerBlockBuilder.rebase(start)
      start = 0
      compactionCount += 1L
    }

  private def append(bytes: Chunk[Byte]): Unit = {
    val length = bytes.length
    ensureAppendCapacity(length)
    if (length > 0) bytes.copyToArray(buffer, end, length)
    end += length
  }

  private def append(bytes: Array[Byte], offset: Int, length: Int): Unit = {
    ensureAppendCapacity(length)
    if (length > 0) System.arraycopy(bytes, offset, buffer, end, length)
    end += length
  }

  private def ensureAppendCapacity(length: Int): Unit = {
    val needed = (end - start) + length
    if (needed > buffer.length) {
      var capacity = buffer.length * 2
      while (capacity < needed) capacity *= 2
      val grown    = new Array[Byte](capacity)
      System.arraycopy(buffer, start, grown, 0, end - start)
      buffer = grown
      end = end - start
      start = 0
    }
  }

  private def latin1(from: Int, until: Int): String = {
    val chars = new Array[Char](until - from)
    var i     = 0
    while (from + i < until) {
      chars(i) = (buffer(from + i) & 0xff).toChar
      i += 1
    }
    new String(chars)
  }

  private def isOWS(byte: Byte): Boolean = {
    val value = byte & 0xff
    value == ' ' || value == '\t'
  }

  private val emptyChunk: Chunk[Byte] = Chunk.fromArray(new Array[Byte](0))

  private def copyChunk(from: Int, length: Int): Chunk[Byte] = {
    val out = new Array[Byte](length)
    System.arraycopy(buffer, from, out, 0, length)
    Chunk.fromArray(out)
  }

  // ---------------------------------------- request-line and head validation

  private def parseRequestLine(content: String): Either[H1Error, (String, String)] = {
    val first  = content.indexOf(' ')
    val second = if (first < 0) -1 else content.indexOf(' ', first + 1)
    if (first <= 0 || second <= first + 1 || second == content.length - 1 || content.indexOf(' ', second + 1) >= 0)
      Left(H1Error.InvalidMessage("invalid request line: '" + content + "'"))
    else {
      val parsedMethod = content.substring(0, first)
      val parsedTarget = content.substring(first + 1, second)
      val version      = content.substring(second + 1)
      if (content.length > limits.maxRequestLineLength) Left(H1Error.LineTooLong("request line exceeds the bound"))
      else if (!H1Validation.isToken(parsedMethod))
        Left(H1Error.InvalidMessage("invalid method: '" + parsedMethod + "'"))
      else if (!H1Validation.isValidTarget(parsedTarget))
        Left(H1Error.InvalidMessage("invalid target: '" + parsedTarget + "'"))
      else if (version != "HTTP/1.1") Left(H1Error.InvalidMessage("unsupported version: '" + version + "'"))
      else Right((parsedMethod, parsedTarget))
    }
  }

  private def parseHeaderFieldRange(start: Int, end: Int): Either[H1Error, (Int, Int, Int, Int)] = {
    val first      = buffer(start) & 0xff
    if (first == ' ' || first == '\t')
      return Left(H1Error.InvalidMessage("obs-fold continuation is forbidden"))
    var colon      = start
    while (colon < end && buffer(colon) != ':') colon += 1
    if (colon >= end || colon == start) return Left(H1Error.InvalidMessage("header field without a colon"))
    val before     = buffer(colon - 1) & 0xff
    if (before == ' ' || before == '\t')
      return Left(H1Error.InvalidMessage("whitespace before the header colon"))
    var i          = start
    while (i < colon) {
      if (!H1Validation.isTokenByte(buffer(i)))
        return Left(H1Error.InvalidMessage("invalid header name: '" + latin1(start, colon) + "'"))
      i += 1
    }
    var valueStart = colon + 1
    var valueEnd   = end
    while (valueStart < valueEnd && isOWS(buffer(valueStart))) valueStart += 1
    while (valueEnd > valueStart && isOWS(buffer(valueEnd - 1))) valueEnd -= 1
    i = valueStart
    while (i < valueEnd) {
      if (!H1Validation.isHeaderValueByte(buffer(i)))
        return Left(H1Error.InvalidMessage("invalid header value"))
      i += 1
    }
    Right((start, colon - start, valueStart, valueEnd - valueStart))
  }

  private def parseHeaderField(content: String): Either[H1Error, H1Header] = {
    val first  = if (content.isEmpty) ' ' else content.charAt(0)
    if (first == ' ' || first == '\t') return Left(H1Error.InvalidMessage("obs-fold continuation is forbidden"))
    val colon  = content.indexOf(':')
    if (colon <= 0) return Left(H1Error.InvalidMessage("header field without a colon"))
    val before = content.charAt(colon - 1)
    if (before == ' ' || before == '\t')
      return Left(H1Error.InvalidMessage("whitespace before the header colon"))
    val name   = content.substring(0, colon)
    val value  = H1Validation.trimOWS(content.substring(colon + 1))
    if (!H1Validation.isToken(name)) Left(H1Error.InvalidMessage("invalid header name: '" + name + "'"))
    else if (!H1Validation.isHeaderValue(value)) Left(H1Error.InvalidMessage("invalid header value"))
    else Right(H1Header(name, value))
  }

  private def validateRequestHost(target: String, headers: H1Headers): Either[H1Error, Unit] = {
    val hostValues = headers.headerValues("Host")
    if (hostValues.isEmpty) Left(H1Error.InvalidMessage("HTTP/1.1 request requires a Host header"))
    else if (hostValues.length > 1) Left(H1Error.InvalidMessage("multiple Host headers"))
    else {
      val host = H1Validation.trimOWS(hostValues.head)
      if (host.isEmpty) Left(H1Error.InvalidMessage("empty Host header"))
      else if (isAbsoluteForm(target)) checkAbsoluteFormHost(target, host)
      else Right(())
    }
  }

  private def isAbsoluteForm(target: String): Boolean =
    target.regionMatches(true, 0, "https://", 0, 8) || target.regionMatches(true, 0, "http://", 0, 7)

  private def checkAbsoluteFormHost(target: String, hostHeader: String): Either[H1Error, Unit] = {
    val https              = target.regionMatches(true, 0, "https://", 0, 8)
    val schemeEnd          = if (https) 8 else 7
    var authorityEnd       = target.length
    var i                  = schemeEnd
    var found              = false
    while (i < target.length && !found) {
      val c = target.charAt(i)
      if (c == '/' || c == '?' || c == '#') {
        authorityEnd = i
        found = true
      } else i += 1
    }
    val authority          = target.substring(schemeEnd, authorityEnd)
    val (uriHost, uriPort) = splitAuthority(authority)
    val (hdrHost, hdrPort) = splitAuthority(hostHeader)
    if (!uriHost.equalsIgnoreCase(hdrHost))
      Left(H1Error.InvalidMessage("Host header conflicts with the absolute-form target authority"))
    else {
      val defaultPort = if (https) 443L else 80L
      (parsePort(uriPort), parsePort(hdrPort)) match {
        case (Right(uriPortValue), Right(hdrPortValue)) =>
          if (uriPortValue.getOrElse(defaultPort) == hdrPortValue.getOrElse(defaultPort)) Right(())
          else Left(H1Error.InvalidMessage("Host header port conflicts with the absolute-form target"))
        case _                                          =>
          Left(H1Error.InvalidMessage("malformed port in the Host header or the absolute-form target"))
      }
    }
  }

  private def splitAuthority(authority: String): (String, Option[String]) =
    if (authority.startsWith("[")) {
      val close = authority.indexOf(']')
      if (close < 0) (authority, None)
      else if (authority.length > close + 1 && authority.charAt(close + 1) == ':')
        (authority.substring(0, close + 1), Some(authority.substring(close + 2)))
      else (authority.substring(0, close + 1), None)
    } else {
      val colon = authority.lastIndexOf(':')
      if (colon > 0) (authority.substring(0, colon), Some(authority.substring(colon + 1)))
      else (authority, None)
    }

  private def parsePort(raw: Option[String]): Either[Unit, Option[Long]] =
    raw match {
      case None        => Right(None)
      case Some(value) =>
        if (value.isEmpty) Left(())
        else {
          var i     = 0
          var acc   = 0L
          var valid = true
          while (i < value.length && valid) {
            val c = value.charAt(i)
            if (c < '0' || c > '9') valid = false
            else if (acc > (Long.MaxValue - (c - '0').toLong) / 10L) valid = false
            else acc = acc * 10L + (c - '0').toLong
            i += 1
          }
          if (valid) Right(Some(acc)) else Left(())
        }
    }

  private def validateExpect(headers: H1Headers): Either[H1Error, Boolean] = {
    val values = headers.headerValues("Expect")
    if (values.isEmpty) Right(false)
    else if (values.length != 1) Left(H1Error.UnsupportedExpectation("multiple Expect headers"))
    else if (H1Validation.equalsIgnoreCase(H1Validation.trimOWS(values.head), "100-continue")) Right(true)
    else Left(H1Error.UnsupportedExpectation("unsupported Expect value: '" + values.head + "'"))
  }

  private def announcedTrailerNames(headers: H1Headers): Set[String] = {
    val values = headers.headerValues("Trailer")
    val names  = Set.newBuilder[String]
    var i      = 0
    while (i < values.length) {
      val parts = values(i).split(",")
      var j     = 0
      while (j < parts.length) {
        val token = H1Validation.trimOWS(parts(j)).toLowerCase
        if (token.nonEmpty) names += token
        j += 1
      }
      i += 1
    }
    names.result()
  }
}
