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

import scala.annotation.implicitNotFound

import zio.http.{Handler, Halt, Headers, Method, Request, Response, Status, ToHandler, URL, Version}

/**
 * The typed state of a request at the handler boundary (Design 7).
 *
 * Two states only; "drained" and "discarded" are terminal tokens ([[Drained]],
 * [[Discarded]]), so the compiler carries the proof that the body was dealt
 * with. A bodyless handler returns `Response | Halt` directly and never touches
 * [[BodyResult]].
 */
sealed trait BodyState

sealed trait Bodyless extends BodyState

sealed trait HasBody extends BodyState

/**
 * Evidence that state `S` still has a body that can be pulled or discarded.
 *
 * Sealed, with a given only for [[HasBody]], so a bodyless request cannot be
 * read even in generic code. The `@implicitNotFound` text is what users see when
 * they try; it names the legal alternative.
 */
@implicitNotFound(
  "TypedRequest[${S}] has no readable body. Only TypedRequest[HasBody] can be pulled or discarded: a " +
    "bodyless request has no cursor, and a body that was already drained or discarded is represented by the " +
    "Drained / Discarded token, not by a request. For a bodyless request, respond directly with " +
    "`request.respond(response)`; on a HasBody request, `request.discard(response)` is the explicit refusal.",
)
sealed trait CanConsume[S <: BodyState]

object CanConsume {
  private object HasBodyEvidence extends CanConsume[HasBody]

  implicit val canConsumeHasBody: CanConsume[HasBody] = HasBodyEvidence
}

/**
 * Evidence that a request may be answered directly, which only a bodyless
 * request may be.
 *
 * This is the gate that replaces the old `inline def respond: Nothing`: the
 * failure is an unsatisfiable implicit, so it happens in *every* context,
 * including a helper method whose return type is inferred. A `Nothing`-typed
 * gate could be silently conformed by `Nothing <: BodyResult`.
 */
@implicitNotFound(
  "Cannot respond to TypedRequest[${S}] before its body is drained or discarded. Read it to the end with " +
    "`cursor.readAll()` (or `cursor.drain()`), then `drained.respond(response)`; or refuse it with " +
    "`request.discard(response)`. Answering before the body is read would desynchronise the connection.",
)
sealed trait CanRespondDirectly[S <: BodyState]

object CanRespondDirectly {
  private object BodylessEvidence extends CanRespondDirectly[Bodyless]

  implicit val canRespondDirectlyBodyless: CanRespondDirectly[Bodyless] = BodylessEvidence
}

/**
 * Evidence that a request has no eager body accessor. No instance exists: this
 * type only carries the diagnostic for the v3-style `request.body` port.
 */
@implicitNotFound(
  "TypedRequest has no eager `body` accessor. A v4 request body is pulled, one chunk at a time, so a " +
    "handler never buffers a body it does not need. Use `cursor.readAll()`, `cursor.text(limit)`, or " +
    "`cursor.asJson[A]`; use `cursor.drain()` when you only need the connection to stay in sync.",
)
sealed trait NoEagerBody

/**
 * A [[zio.http.Request]] whose body is a compiler-tracked state.
 *
 * A real class, not an opaque alias: every diagnostic below is a member or
 * evidence error, so it surfaces in every context (an opaque type's extension
 * methods reported "not a member" instead of the pointed message).
 */
final class TypedRequest[S <: BodyState] private[body] (
  private[body] val request: Request,
  private[body] val bodyCursor: BodyCursor,
) {

  def method: Method = request.method

  def url: URL = request.url

  def headers: Headers = request.headers

  def version: Version = request.version

  /** True when the head declared a body (the framing, not the length, decides). */
  def hasBody: Boolean = bodyCursor != null

  /**
   * Diagnostic only. `request.body` was the v3 spelling; v4 pulls instead.
   * No [[NoEagerBody]] instance exists, so this never compiles.
   */
  def body(using NoEagerBody): Nothing =
    throw new UnsupportedOperationException("TypedRequest has no eager body")

  /** The single body handle. One `next()` per `NeedBody`; the cursor is one-shot. */
  def cursor(using CanConsume[S]): BodyCursor = bodyCursor

  /** Reads and discards the rest of the body, then yields the terminal token. */
  def drain()(using CanConsume[S]): Drained = bodyCursor.drain()

  /**
   * Refuses the body without reading it. The one decline verb; the response is
   * carried in the result. Connection disposition is engine-owned.
   */
  def discard(response: Response)(using CanConsume[S]): BodyResult =
    BodyResult.Refused(bodyCursor.discard(response))

  /**
   * The legal answer for a bodyless request. On `TypedRequest[HasBody]` the
   * evidence is absent, so this does not compile.
   */
  def respond(response: Response | Halt)(using CanRespondDirectly[S]): Response | Halt = response
}

object TypedRequest {

  private[body] def bodyless(request: Request): TypedRequest[Bodyless] = {
    if (!request.body.isEmpty)
      throw new IllegalArgumentException(
        "TypedRequest.bodyless requires a request with no body; use TypedRequest.withBody for a framed body",
      )
    new TypedRequest[Bodyless](request, null)
  }

  private[body] def withBody(request: Request, source: BodySource): TypedRequest[HasBody] =
    new TypedRequest[HasBody](request, new BodyCursor(new CursorState(source, request)))

  /**
   * `Route(pattern, handler(myTypedHandler))` works without the user naming any
   * adapter. `Request => Response | Halt` already has a `ToHandler` given, so the
   * instances below delegate to it.
   */
  implicit def hasBodyFunctionIsHandler: ToHandler.Aux[TypedRequest[HasBody] => BodyResult, Any, Any] =
    new ToHandler[TypedRequest[HasBody] => BodyResult] {
      type Ctx  = Any
      type Vars = Any

      def toHandler(run: TypedRequest[HasBody] => BodyResult): Handler[Any, Any] =
        Handler.apply[Request => Response | Halt](request => runHasBody(run, request))
    }

  implicit def bodylessFunctionIsHandler: ToHandler.Aux[TypedRequest[Bodyless] => Response | Halt, Any, Any] =
    new ToHandler[TypedRequest[Bodyless] => Response | Halt] {
      type Ctx  = Any
      type Vars = Any

      def toHandler(run: TypedRequest[Bodyless] => Response | Halt): Handler[Any, Any] =
        Handler.apply[Request => Response | Halt](request => runBodyless(run, request))
    }

  private def runHasBody(
    run: TypedRequest[HasBody] => BodyResult,
    request: Request,
  ): Response | Halt =
    try BodyResult.responseOf(run(withBody(request, BodySource.fromBody(request.body))))
    catch {
      case failure: BodyReadException => BodyReadException.toResponse(failure)
      case failure: BodyLimitExceeded => BodyLimitExceeded.toResponse(failure)
    }

  private def runBodyless(
    run: TypedRequest[Bodyless] => Response | Halt,
    request: Request,
  ): Response | Halt =
    if (request.body.isEmpty) run(bodyless(request))
    else Response.text(Status.BadRequest, "this endpoint does not accept a request body")
}
