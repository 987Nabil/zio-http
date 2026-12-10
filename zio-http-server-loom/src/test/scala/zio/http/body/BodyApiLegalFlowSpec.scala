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
import zio.blocks.context.Context
import zio.blocks.scope.Scope
import zio.test._

import zio.http.{Body, Handler, Request, Response, Status}

/**
 * The runtime half of the contract: one pull per demand, one shot, honest
 * failures.
 */
object BodyApiLegalFlowSpec extends ZIOSpecDefault {

  private def bytes(n: Int): Chunk[Byte] = Chunk.fromArray(Array.fill[Byte](n)(1))

  private def text(value: String): Chunk[Byte] = Chunk.fromArray(value.getBytes("UTF-8"))

  private def failingSource(message: String): BodySource = new BodySource {
    def demand(max: Int): BodyReply = BodyReply.Failed(new RuntimeException(message))
  }

  private def request = BodyApiFixtures.post("body")

  private def run(handler: Handler[Any, Any], request: Request): Response =
    handler.handle(request, Context.empty, (), Scope.global).asInstanceOf[Response]

  def spec = suite("BodyApiLegalFlowSpec")(
    test("readAll returns every byte and the terminal token") {
      val (drained, body) = TypedRequest.withBody(request, BodySource.Chunked(bytes(3), bytes(5))).cursor.readAll()

      assertTrue(drained.bytesRead == 8L, body.length == 8)
    },
    test("text decodes UTF-8 and returns the terminal token") {
      val (drained, value) = TypedRequest.withBody(request, BodySource.Chunked(text("héllo"))).cursor.text(64)

      assertTrue(value == "héllo", drained.bytesRead == 6L)
    },
    test("text rejects a body over the limit and maps to 413") {
      val cursor = TypedRequest.withBody(request, BodySource.Chunked(bytes(5), bytes(5))).cursor

      val error = scala.util.Try(cursor.text(8)).failed.toOption

      assertTrue(
        error.exists(_.isInstanceOf[BodyLimitExceeded]),
        error.exists(e =>
          BodyLimitExceeded.toResponse(e.asInstanceOf[BodyLimitExceeded]).status == Status.PayloadTooLarge,
        ),
      )
    },
    test("asJson decodes with the schema codec") {
      val (drained, decoded) = TypedRequest.withBody(request, BodySource.Chunked(text("42"))).cursor.asJson[Int]

      assertTrue(decoded == Right(42), drained.bytesRead == 2L)
    },
    test("pulling yields every chunk in order and then one End token") {
      val cursor = TypedRequest.withBody(request, BodySource.Chunked(bytes(1), bytes(2))).cursor

      assertTrue(
        cursor.next() == Read.Data(bytes(1)),
        cursor.next() == Read.Data(bytes(2)),
        cursor.next().isInstanceOf[Read.End],
      )
    },
    test("a cursor is one-shot: pulling after End fails loudly instead of reading twice") {
      val cursor = TypedRequest.withBody(request, BodySource.Empty).cursor
      val _      = cursor.next()

      val error = scala.util.Try(cursor.next()).failed.toOption

      assertTrue(
        error.exists(_.isInstanceOf[IllegalStateException]),
        error.exists(_.getMessage.contains("one-shot")),
      )
    },
    test("discarding before the first pull reads zero bytes and carries the response") {
      val source    = BodySource.Chunked(bytes(4))
      val req       = TypedRequest.withBody(request, source)
      val discarded = req.discard(Response.text(Status.PayloadTooLarge, "too large"))
      val response  = BodyResult.responseOf(discarded).asInstanceOf[Response]

      assertTrue(
        source.demanded.isEmpty,
        discarded.isInstanceOf[BodyResult.Refused],
        response.body.text == "too large",
      )
    },
    test("discarding after a partial pull keeps bytesRead honest") {
      val source = BodySource.Chunked(bytes(4), bytes(4))
      val req    = TypedRequest.withBody(request, source)
      val _      = req.cursor.next()
      val result = req.discard(Response.text(Status.ExpectationFailed, "nope"))

      assertTrue(result.asInstanceOf[BodyResult.Refused].discarded.bytesRead == 4L)
    },
    test("discarding twice fails loudly instead of silently re-answering") {
      val req = TypedRequest.withBody(request, BodySource.Chunked(bytes(4)))
      val _   = req.discard(Response.notFound)

      val error = scala.util.Try(req.discard(Response.notFound)).failed.toOption

      assertTrue(
        error.exists(_.isInstanceOf[IllegalStateException]),
        error.exists(_.getMessage.contains("already discarded")),
      )
    },
    test("a framing failure throws BodyReadException from next and from readAll") {
      val pulled =
        scala.util.Try(TypedRequest.withBody(request, failingSource("truncated chunk")).cursor.next()).failed.toOption
      val bulk   =
        scala.util.Try(TypedRequest.withBody(request, failingSource("bad chunk size")).cursor.readAll()).failed.toOption

      assertTrue(
        pulled.exists(_.isInstanceOf[BodyReadException]),
        pulled.exists(_.getMessage.contains("truncated chunk")),
        bulk.exists(_.isInstanceOf[BodyReadException]),
      )
    },
    test("a truncated body maps to 400, not 500") {
      val failure  = new BodyReadException(new RuntimeException("truncated Content-Length"))
      val response = BodyReadException.toResponse(failure)

      assertTrue(response.status == Status.BadRequest)
    },
    test("an empty framed body reads as zero bytes and an empty chunk") {
      val (drained, body) = TypedRequest.withBody(request, BodySource.Empty).cursor.readAll()

      assertTrue(drained.bytesRead == 0L, body.isEmpty)
    },
    test("the bodyless factory rejects a request that actually carries a body") {
      val error = scala.util.Try(TypedRequest.bodyless(BodyApiFixtures.post("unexpected"))).failed.toOption

      assertTrue(error.exists(_.isInstanceOf[IllegalArgumentException]))
    },
    test("the ToHandler adapter runs a HasBody handler and returns its response") {
      val echo = Handler.apply[TypedRequest[HasBody] => BodyResult] { req =>
        val (drained, body) = req.cursor.readAll()
        drained.respond(Response(status = Status.Ok, body = Body.fromChunk(body)))
      }

      val response = run(echo, BodyApiFixtures.post("hello"))

      assertTrue(response.status == Status.Ok, response.body.text == "hello")
    },
    test("the ToHandler adapter returns the discarded response") {
      val route = Handler.apply[TypedRequest[HasBody] => BodyResult](req => req.discard(Response.notFound))

      val response = run(route, BodyApiFixtures.post("ignored"))

      assertTrue(response.status == Status.NotFound)
    },
    test("the bodyless adapter rejects a request that carries a body") {
      val route = Handler.apply[TypedRequest[Bodyless] => Response | zio.http.Halt] { req =>
        req.respond(Response(status = Status.Ok, body = Body.empty))
      }

      val response = run(route, BodyApiFixtures.post("unexpected"))

      assertTrue(response.status == Status.BadRequest)
    },
    test("the bodyless adapter runs when the request has no body") {
      val route = Handler.apply[TypedRequest[Bodyless] => Response | zio.http.Halt] { req =>
        req.respond(Response.text(Status.Ok, "no body"))
      }

      val response = run(route, BodyApiFixtures.postWithContentLength("", "0"))

      assertTrue(response.status == Status.Ok, response.body.text == "no body")
    },
  )
}
