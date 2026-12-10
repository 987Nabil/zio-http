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

package zio.http.body

import java.nio.charset.StandardCharsets

import zio.blocks.chunk.Chunk
import zio.schema.Schema
import zio.schema.codec.JsonCodec

/** One observation from a [[BodyCursor]]. */
enum Read {

  /** The next chunk of the body. The cursor stays open. */
  case Data(bytes: Chunk[Byte])

  /** The framed body ended; `drained` is the terminal, unforgeable token. */
  case End(drained: Drained)
}

/**
 * The synchronous, one-shot, pull cursor over a request body.
 *
 * This is the user-facing form of Design 5's `NeedBody`: each [[next]] is one
 * `NeedBody(demand)` that the owning virtual thread resolves by blocking, so a
 * handler stays a plain function. No fiber, no queue, no callback.
 *
 * Failures have a single surface: a broken framing throws [[BodyReadException]]
 * (the engine maps it to 400). There is no `Read.Failed` case, because a
 * handler cannot recover a desynchronised connection and a second error
 * representation would only create two spellings to match on.
 *
 * Linearity: Scala 3 has no linear types, so the cursor is one-shot at runtime.
 * Reusing a closed cursor throws [[java.lang.IllegalStateException]] naming the
 * mistake; the type checker separately prevents responding without the
 * [[Drained]] token or an explicit discard.
 */
final class BodyCursor private[body] (private[body] val state: CursorState) {

  /** Bytes handed to the handler so far, for per-handler size limits. */
  def bytesRead: Long = state.bytesRead

  /**
   * Pulls the next chunk. Blocks the calling virtual thread until bytes, end of
   * body, or a framing failure; never buffers more than one chunk.
   */
  def next(): Read = state.pull()

  /** Reads the whole body, returning the terminal token and the bytes. */
  def readAll(): (Drained, Chunk[Byte]) = readUpTo(Long.MaxValue)

  /**
   * Reads the whole body as UTF-8 text. Rejects a body larger than `limit` with
   * [[BodyLimitExceeded]] (mapped to 413) instead of buffering it.
   */
  def text(limit: Int): (Drained, String) = {
    val (drained, bytes) = readUpTo(limit.toLong)
    (drained, new String(bytes.toArray, StandardCharsets.UTF_8))
  }

  /**
   * Decodes the body as JSON with zio-schema. A decode error is a value, not an
   * exception: the body was read successfully, only the payload was wrong.
   */
  def asJson[A](using schema: Schema[A]): (Drained, Either[String, A]) = {
    val (drained, bytes) = readAll()
    val codec            = JsonCodec.schemaBasedBinaryCodec[A]
    (drained, codec.decode(zio.Chunk.fromArray(bytes.toArray)).left.map(_.message))
  }

  /** Reads and discards the rest of the body, returning the terminal token. */
  def drain(): Drained = readUpTo(Long.MaxValue)._1

  /** Refuses the body without reading it; marks the cursor closed. */
  private[body] def discard(response: zio.http.Response): Discarded =
    state.discard(response)

  private def readUpTo(limit: Long): (Drained, Chunk[Byte]) = {
    var accumulated    = Chunk.empty[Byte]
    var total          = 0L
    var drained: Drained = null
    var done           = false
    while (!done) {
      next() match {
        case Read.Data(bytes)  =>
          total += bytes.length.toLong
          if (total > limit) throw new BodyLimitExceeded(limit.toInt, total)
          accumulated = accumulated ++ bytes
        case Read.End(token)   =>
          drained = token
          done = true
      }
    }
    (drained, accumulated)
  }
}

private[body] object BodyCursor {
  val Demand: Int = 64 * 1024
}

private[body] final class CursorState(val source: BodySource, val request: zio.http.Request) {

  private var read   = 0L
  private var status = CursorState.Open

  def bytesRead: Long = read

  def pull(): Read =
    status match {
      case CursorState.Open   => pullOpen()
      case CursorState.Ended  => throw closed("already reached the end of the body")
      case CursorState.Failed => throw closed("already failed")
      case _                  => throw closed("already discarded")
    }

  def discard(response: zio.http.Response): Discarded = {
    status match {
      case CursorState.Open   =>
        status = CursorState.Discarded
        new Discarded(response, read)
      case CursorState.Ended  => throw closed("already reached the end of the body")
      case CursorState.Failed => throw closed("already failed")
      case _                  => throw closed("already discarded")
    }
  }

  private def pullOpen(): Read =
    source.demand(BodyCursor.Demand) match {
      case BodyReply.Bytes(bytes) if bytes.isEmpty => pullOpen()
      case BodyReply.Bytes(bytes)                  =>
        read += bytes.length.toLong
        Read.Data(bytes)
      case BodyReply.End                           =>
        status = CursorState.Ended
        Read.End(new Drained(request.method, request.url, request.headers, request.version, read))
      case BodyReply.Failed(cause)                 =>
        status = CursorState.Failed
        throw new BodyReadException(cause)
    }

  private def closed(reason: String): IllegalStateException =
    new IllegalStateException(
      "request body cursor is one-shot and " + reason +
        "; a body may be read once, so do not reuse the cursor after End, a failure, or a discard",
    )
}

private[body] object CursorState {
  val Open      = 0
  val Ended     = 1
  val Failed    = 2
  val Discarded = 3
}
