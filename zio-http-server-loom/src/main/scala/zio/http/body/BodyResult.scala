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

import zio.http.{Halt, Headers, Method, Response, URL, Version}

/**
 * The terminal token produced by reading a request body to its framed end.
 *
 * Unforgeable: the constructor is package-private and the only producers are
 * [[BodyCursor.next]] (`Read.End`) and the bulk helpers. Having one is the
 * compiler's proof that the body was fully consumed, which is why
 * [[Drained.respond]] is the only way to answer a body-carrying handler.
 */
final class Drained private[body] (
  val method: Method,
  val url: URL,
  val headers: Headers,
  val version: Version,
  val bytesRead: Long,
) {

  /** The response for a handler that read the whole body. */
  def respond(response: Response | Halt): BodyResult =
    BodyResult.Consumed(this, response)
}

/**
 * The terminal token produced by refusing a body without reading it.
 *
 * The response is carried here and surfaced by the adapter. Connection
 * disposition (drain the unread bytes and keep alive, or close) is engine-owned
 * and intentionally not part of the user API: a handler cannot know whether the
 * client is still uploading.
 */
final class Discarded private[body] (
  private[body] val response: Response,
  val bytesRead: Long,
)

/**
 * What a body-carrying typed handler must return.
 *
 * There is no tokenless case and no public factory: the only producers are
 * [[Drained.respond]] and [[TypedRequest.discard]], each of which requires the
 * matching terminal step. `BodyResult.NoBody` does not exist — a bodyless
 * handler returns `Response | Halt` directly, so there is nothing to forge.
 */
sealed trait BodyResult

object BodyResult {

  private[body] final case class Consumed(drained: Drained, response: Response | Halt) extends BodyResult

  private[body] final case class Refused(discarded: Discarded) extends BodyResult

  private[body] def responseOf(result: BodyResult): Response | Halt =
    result match {
      case Consumed(_, response) => response
      case Refused(discarded)    => discarded.response
    }
}
