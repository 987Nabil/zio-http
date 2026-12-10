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

import zio.blocks.context.Context
import zio.blocks.endpoint.RoutePattern
import zio.blocks.scope.Scope
import zio.test._

import zio.http.ResultType.responseAsResult
import zio.http.{Body, Handler, Method, Request, Response, Route, Routes, Status, handler}

/**
 * Realistic handler code in the new API, so a reviewer can judge ergonomics
 * rather than a toy signature. Routes use `handler(typedHandler)` — no adapter
 * name appears in user code.
 */
object BodyApiErgonomicsSpec extends ZIOSpecDefault {

  private val Limit = 8L

  /** Echo: one `readAll` and one response. No mutable token. */
  private val echo: TypedRequest[HasBody] => BodyResult =
    req =>
      req.cursor.readAll() match {
        case (drained, bytes) => drained.respond(Response(status = Status.Ok, body = Body.fromChunk(bytes)))
      }

  /**
   * Upload with a size limit. The `Content-Length` fast path refuses before the
   * first read; otherwise `text(limit)` refuses while pulling and the adapter
   * turns the limit into a 413.
   */
  private val upload: TypedRequest[HasBody] => BodyResult =
    req =>
      req.headers.toList.find(_._1 == "content-length").flatMap(_._2.toLongOption) match {
        case Some(length) if length > Limit =>
          req.discard(Response.text(Status.PayloadTooLarge, "limit is " + Limit))
        case _                              =>
          req.cursor.text(Limit.toInt) match {
            case (drained, value) => drained.respond(Response.text(Status.Ok, "read " + value.length + " bytes"))
          }
      }

  /**
   * Lookup that never needs the body: discard it explicitly instead of
   * buffering it.
   */
  private val discardAndNotFound: TypedRequest[HasBody] => BodyResult =
    req => req.discard(Response.notFound)

  /** The unchanged v3-style handler, in the same `Routes` as the typed ones. */
  private val legacyEcho = handler { (req: Request) =>
    responseAsResult(Response(status = Status.Ok, body = req.body))
  }

  private val routes: Routes[Any] = Routes(
    Route(RoutePattern(Method.POST, "/typed/echo"), handler(echo)),
    Route(RoutePattern(Method.POST, "/typed/upload"), handler(upload)),
    Route(RoutePattern(Method.POST, "/typed/items"), handler(discardAndNotFound)),
    Route(RoutePattern(Method.POST, "/legacy/echo"), legacyEcho),
  )

  private def run(handler: Handler[Any, Any], request: Request): Response =
    handler.handle(request, Context.empty, (), Scope.global).asInstanceOf[Response]

  def spec = suite("BodyApiErgonomicsSpec")(
    test("echo: readAll and stream exactly those bytes back") {
      val response = run(handler(echo), BodyApiFixtures.post("hello"))

      assertTrue(response.status == Status.Ok, response.body.text == "hello")
    },
    test("size limit: a declared Content-Length over the limit is refused before any read") {
      val response = run(
        handler(upload),
        BodyApiFixtures.postWithContentLength("0123456789", "10"),
      )

      assertTrue(response.status == Status.PayloadTooLarge)
    },
    test("size limit: the streaming path refuses an oversized body through the adapter") {
      val response = run(handler(upload), BodyApiFixtures.post("0123456789"))

      assertTrue(response.status == Status.PayloadTooLarge)
    },
    test("discard-and-404: answer without reading the body") {
      val response = run(handler(discardAndNotFound), BodyApiFixtures.post("payload"))

      assertTrue(response.status == Status.NotFound)
    },
    test("typed and legacy handlers coexist in one Routes without naming an adapter") {
      assertTrue(routes.routes.length == 4)
    },
    test("the full echo handler round-trips a realistic payload") {
      val payload  = "x" * 32_000
      val response = run(handler(echo), BodyApiFixtures.post(payload))

      assertTrue(response.body.text == payload)
    },
  )
}
