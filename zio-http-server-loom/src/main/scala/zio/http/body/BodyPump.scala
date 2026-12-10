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

import zio.blocks.chunk.Chunk

/**
 * The transport-side, demand-driven pump from Design 5, adapted to zio-http 4's
 * synchronous handler contract.
 *
 * This is internal: `Step`, `BodyReply`, `BodySource` and `BodyPump` are the
 * engine seam, not user API. The user-facing form is [[BodyCursor]], which
 * resolves one `NeedBody` per `next()`.
 *
 * For a synchronous handler the demand is resolved eagerly: `BodyCursor.next()`
 * calls `BodySource.demand` and blocks the handler's virtual thread. The `Step`
 * machine remains the shape for the driver and for streaming responses, where
 * nothing has to block.
 */
private[body] sealed trait Step

private[body] object Step {

  /** No observable effect this tick; `k` produces the next step. */
  final case class Continue(k: () => Step) extends Step

  /**
   * The pump needs at most `demand` more body bytes; one [[BodyReply]] answers
   * it.
   */
  final case class NeedBody(demand: Int, k: BodyReply => Step) extends Step

  /**
   * The pump produced response bytes. Response side only; a body cursor never
   * emits it.
   */
  final case class Send(chunk: Chunk[Byte], k: () => Step) extends Step

  /** Terminal step: the message is complete. */
  case object Done extends Step
}

/** One answer to one [[Step.NeedBody]] demand. */
private[body] sealed trait BodyReply

private[body] object BodyReply {
  final case class Bytes(bytes: Chunk[Byte]) extends BodyReply
  case object End                            extends BodyReply
  final case class Failed(cause: Throwable)  extends BodyReply
}

/**
 * The blocking pull seam between the engine and the decoder.
 *
 * `demand(max)` is called only when a cursor asks for bytes, so a handler that
 * discards before its first pull causes zero body reads. A real engine
 * implements this over the connection buffer; `demand` blocks the calling
 * virtual thread until bytes, the framed end, or an error arrives.
 *
 * Internal for now: promoting it to the engine's API is wiring work and is out
 * of scope for this spike.
 */
private[body] trait BodySource {
  def demand(max: Int): BodyReply
}

private[body] object BodySource {

  val Empty: BodySource = new BodySource {
    def demand(max: Int): BodyReply = BodyReply.End
  }

  /**
   * Compatibility bridge for an already-materialised body; buffers, so never
   * the hot path.
   */
  def fromBody(body: zio.http.Body): BodySource = new BodySource {
    private var sent = false

    def demand(max: Int): BodyReply =
      if (sent) BodyReply.End
      else {
        sent = true
        val chunk = body.toChunk
        if (chunk.isEmpty) BodyReply.End else BodyReply.Bytes(chunk)
      }
  }

  /**
   * A scripted in-memory source used by the tests and the ergonomics examples.
   */
  final class Chunked(parts: Chunk[Chunk[Byte]]) extends BodySource {
    private var index  = 0
    private var closed = false
    private var log    = List.empty[Int]

    def demanded: List[Int] = log.reverse

    def remaining: Int = parts.length - index

    def demand(max: Int): BodyReply = {
      log = max :: log
      if (closed) BodyReply.End
      else if (index >= parts.length) {
        closed = true
        BodyReply.End
      } else {
        val part = parts(index)
        index += 1
        BodyReply.Bytes(part)
      }
    }
  }

  object Chunked {
    def apply(parts: Chunk[Byte]*): Chunked = new Chunked(Chunk.fromIterable(parts))
  }
}

private[body] object BodyPump {

  /** Runs a `Step` machine to completion; `Send` chunks go to `onSend`. */
  def drive(start: => Step, source: BodySource)(onSend: Chunk[Byte] => Unit): Unit = {
    var step = start
    var done = false
    while (!done) {
      step match {
        case Step.Continue(k)         => step = k()
        case Step.NeedBody(demand, k) => step = k(source.demand(demand))
        case Step.Send(chunk, k)      =>
          onSend(chunk)
          step = k()
        case Step.Done                => done = true
      }
    }
  }
}
