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
import zio.test._

/**
 * The internal `Step` machine: demand is a number, not a queue, and nothing
 * runs until driven.
 */
object BodyPumpSpec extends ZIOSpecDefault {

  private def bytes(n: Int): Chunk[Byte] = Chunk.fromArray(Array.fill[Byte](n)(7))

  def spec = suite("BodyPumpSpec")(
    test("a pump performs no work until the driver takes the first step") {
      var started     = 0
      def start: Step = { started += 1; Step.Done }

      val before = started
      BodyPump.drive(start, BodySource.Empty)(_ => ())

      assertTrue(before == 0, started == 1)
    },
    test("NeedBody forwards its demand verbatim and receives exactly one reply per demand") {
      var demands = List.empty[Int]
      val source  = new BodySource {
        def demand(max: Int): BodyReply = {
          demands = max :: demands
          if (demands.length <= 2) BodyReply.Bytes(bytes(1)) else BodyReply.End
        }
      }

      def loop(n: Int): Step =
        if (n == 0) Step.Done
        else
          Step.NeedBody(
            if (n % 2 == 0) 8 else 4,
            {
              case BodyReply.Bytes(_)  => Step.Continue(() => loop(n - 1))
              case BodyReply.End       => Step.Done
              case BodyReply.Failed(c) => throw c
            },
          )

      BodyPump.drive(loop(2), source)(_ => ())

      assertTrue(demands.reverse == List(8, 4))
    },
    test("Send chunks reach the writer in pump order, before Done") {
      var sent = List.empty[Int]

      val start: Step =
        Step.Send(
          bytes(1),
          () =>
            Step.Send(
              bytes(2),
              () => Step.Done,
            ),
        )

      BodyPump.drive(start, BodySource.Empty)(chunk => sent = chunk.length :: sent)

      assertTrue(sent.reverse == List(1, 2))
    },
    test("the cursor resolves one NeedBody per chunk, so demand and chunk count match") {
      val source  = BodySource.Chunked(bytes(3), bytes(4), bytes(5))
      val request = BodyApiFixtures.post("abc")
      val cursor  = TypedRequest.withBody(request, source).cursor

      var chunks = 0
      var token  = false
      var done   = false
      while (!done) cursor.next() match {
        case Read.Data(_)      => chunks += 1
        case Read.End(drained) => token = drained.bytesRead == 12; done = true
      }

      assertTrue(chunks == 3, token, source.demanded == List.fill(4)(BodyCursor.Demand))
    },
    test("a pump and a cursor over the same scripted source observe the same demand sequence") {
      val pumped    = BodySource.Chunked(bytes(2), bytes(2))
      var pumpSteps = 0

      def loop(n: Int): Step =
        if (n == 0) Step.Done
        else
          Step.NeedBody(
            BodyCursor.Demand,
            {
              case BodyReply.Bytes(_)  => pumpSteps += 1; Step.Continue(() => loop(n - 1))
              case BodyReply.End       => Step.Done
              case BodyReply.Failed(c) => throw c
            },
          )

      BodyPump.drive(loop(2), pumped)(_ => ())

      val cursored = BodySource.Chunked(bytes(2), bytes(2))
      val cursor   = TypedRequest.withBody(BodyApiFixtures.post("abcd"), cursored).cursor
      var done     = false
      while (!done) {
        cursor.next() match {
          case Read.Data(_) => ()
          case Read.End(_)  => done = true
        }
      }

      assertTrue(pumped.demanded == cursored.demanded.take(2), pumpSteps == 2, cursored.demanded.length == 3)
    },
  )
}
