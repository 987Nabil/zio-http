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

import scala.collection.mutable
import scala.collection.mutable.ListBuffer

import zio.blocks.chunk.Chunk
import zio.test._

import zio.http.h1.H1Error

/**
 * Shape, totality and review-artifact checks for [[H1Table]].
 *
 * The totality claim is: for every state, every event the driver can produce
 * ([[H1MachineSpec.allowedEventMask]]) has a defined transition, and every cell
 * outside that domain is [[H1Table.Undefined]]. The reachability walk then
 * proves the state set is exactly the spec's, so no cell is dead by accident.
 */
object H1TableSpec extends ZIOSpecDefault {

  override def spec =
    suite("H1TableSpec")(
      test("the table is dense, packed and in range") {
        val inRange = (0 until H1MachineSpec.StateCount).forall { state =>
          (0 until H1MachineSpec.EventCount).forall { event =>
            val cell = H1Table.cell(state, event)
            cell == H1Table.Undefined ||
            (H1Table.nextStateOf(cell) >= 0 && H1Table.nextStateOf(cell) < H1MachineSpec.StateCount &&
              H1Table.actionOf(cell) >= 0 && H1Table.actionOf(cell) < H1MachineSpec.ActionCount)
          }
        }
        val repacks = (0 until H1MachineSpec.StateCount).forall { state =>
          (0 until H1MachineSpec.EventCount).forall { event =>
            val cell = H1Table.cell(state, event)
            cell == H1Table.Undefined ||
            (((H1Table.nextStateOf(cell) << 8) | H1Table.actionOf(cell)) & 0xffff).toShort == cell
          }
        }
        assertTrue(
          H1Table.cellCount == H1MachineSpec.StateCount * H1MachineSpec.EventCount,
          H1Table.cellCount == 168,
          H1Table.definedCount == 35,
          H1Table.Undefined == (-1).toShort,
          inRange,
          repacks,
        )
      },
      test("the 256-entry byte class table only special-cases CR and LF") {
        val classes = (0 until 256).map(H1Table.byteClass)
        assertTrue(
          H1Table.byteClass('\r') == 1,
          H1Table.byteClass('\n') == 2,
          classes.count(_ == 1) == 1,
          classes.count(_ == 2) == 1,
          classes.count(_ == 0) == 254,
        )
      },
      test("every event the driver can produce in a state has a defined transition") {
        val missing = List.newBuilder[String]
        var state   = 0
        while (state < H1MachineSpec.StateCount) {
          var event = 0
          while (event < H1MachineSpec.EventCount) {
            if (((H1MachineSpec.allowedEventMask(state) >> event) & 1) == 1 && !H1Table.isDefined(state, event))
              missing += H1MachineSpec.stateName(state) + "/" + H1MachineSpec.eventName(event)
            event += 1
          }
          state += 1
        }
        assertTrue(missing.result().isEmpty)
      },
      test("every pair outside the driver's event domain is the deliberate Undefined sentinel") {
        val unexpected = List.newBuilder[String]
        var state      = 0
        while (state < H1MachineSpec.StateCount) {
          var event = 0
          while (event < H1MachineSpec.EventCount) {
            val allowed = ((H1MachineSpec.allowedEventMask(state) >> event) & 1) == 1
            if (!allowed && H1Table.isDefined(state, event))
              unexpected += H1MachineSpec.stateName(state) + "/" + H1MachineSpec.eventName(event)
            event += 1
          }
          state += 1
        }
        assertTrue(unexpected.result().isEmpty)
      },
      test("every state is reachable from ReqLine and Failed is terminal") {
        val seen         = new Array[Boolean](H1MachineSpec.StateCount)
        val queue        = mutable.Queue(H1MachineSpec.ReqLine)
        seen(H1MachineSpec.ReqLine) = true
        var definedCells = 0
        while (queue.nonEmpty) {
          val state = queue.dequeue()
          var event = 0
          while (event < H1MachineSpec.EventCount) {
            val cell = H1Table.cell(state, event)
            if (cell != H1Table.Undefined) {
              definedCells += 1
              val next = H1Table.nextStateOf(cell)
              if (!seen(next)) {
                seen(next) = true
                queue.enqueue(next)
              }
            }
            event += 1
          }
        }
        val unreachable  = (0 until H1MachineSpec.StateCount).filterNot(seen(_)).map(H1MachineSpec.stateName).toList
        assertTrue(
          unreachable.isEmpty,
          definedCells == H1Table.definedCount,
          (0 until H1MachineSpec.EventCount).forall(event => !H1Table.isDefined(H1MachineSpec.Failed, event)),
        )
      },
      test("the textual table dump matches the checked-in review artifact") {
        val actual    = H1Table.dump
        val generated = java.nio.file.Paths
          .get(sys.props("user.dir"), "target", "logs", "h1-table-dump.txt")
          .toAbsolutePath
        java.nio.file.Files.createDirectories(generated.getParent)
        java.nio.file.Files.writeString(generated, actual)
        if (actual == H1TableGolden.text) assertTrue(true)
        else
          TestResult(
            TestArrow.make[Any, Boolean](_ =>
              TestTrace.fail(
                "table dump differs from H1TableGolden; regenerated dump written to " + generated +
                  "\n--- actual ---\n" + actual,
              ),
            ),
          )
      },
      test("the dump is deterministic and covers every state") {
        val first  = H1Table.dump
        val second = H1Table.dump
        assertTrue(
          first == second,
          (0 until H1MachineSpec.StateCount).forall(state => first.contains(H1MachineSpec.stateName(state) + ":")),
        )
      },
      test("array-slice feeds drive the same machine and retain nothing after a message") {
        val raw     =
          ("POST /a HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello" +
            "GET /b HTTP/1.1\r\nHost: x\r\n\r\n").getBytes("ISO-8859-1")
        val parser  = new H1TableParser()
        val targets = ListBuffer.empty[String]
        var failure = Option.empty[H1Error]
        var offset  = 0
        while (offset < raw.length && failure.isEmpty) {
          val length = math.min(7, raw.length - offset)
          parser.feed(raw, offset, length) match {
            case Right(messages) => targets ++= messages.map(_.target)
            case Left(error)     => failure = Some(error)
          }
          offset += length
        }
        assertTrue(
          failure.isEmpty,
          targets.toList == List("/a", "/b"),
          parser.bufferedBytes == 0,
          parser.compactions > 0,
          parser.bufferCapacity <= 8192,
          parser.machineState == H1MachineSpec.ReqLine,
        )
      },
      test("a rejection poisons the machine and later feeds report DecoderPoisoned") {
        val parser = new H1TableParser()
        val first  = parser.feed(Chunk.fromArray("GET / HTTP/1.1\nHost: x\r\n\r\n".getBytes("ISO-8859-1")))
        val second = parser.feed(Chunk.fromArray("GET / HTTP/1.1\r\nHost: x\r\n\r\n".getBytes("ISO-8859-1")))
        assertTrue(first.isLeft, parser.poisoned, parser.bufferedBytes == 0, second == Left(H1Error.DecoderPoisoned()))
      },
    )
}

/**
 * Stable textual dump of [[H1Table]]; regenerate from `H1Table.dump` when the
 * spec changes.
 */
object H1TableGolden {
  val text: String =
    """H1Table v1 (packed Array[Short], cell = (nextState << 8) | action, Undefined = -1)
      |states=12 events=14 cells=168 defined=35 undefined=133
ReqLine:Byte->ReqLine/ScanReqByte CR->ReqLineCR/ReqCR LF->Failed/FailLineEnd Error->Failed/None
ReqLineCR:Line->Headers/ParseRequestLine Error->Failed/FailLoneCR
Headers:Byte->Headers/ScanHeaderByte CR->HeadersCR/HeaderCR LF->Failed/FailLineEnd Error->Failed/None
HeadersCR:HeaderField->Headers/ParseHeaderField EndOfHeaders->HeadDecide/ValidateHead Error->Failed/FailLoneCR
HeadDecide:NoBody->ReqLine/EmitEmpty FixedBody->BodyFixed/None ChunkedBody->ChunkSizeLine/BeginChunked Error->Failed/None
BodyFixed:BodyComplete->ReqLine/EmitFixed Error->Failed/None
ChunkSizeLine:Byte->ChunkSizeLine/ScanChunkSizeByte CR->ChunkSizeCR/ChunkSizeCR LF->Failed/FailLineEnd Error->Failed/None
ChunkSizeCR:ChunkSize->ChunkData/ParseChunkSize Error->Failed/FailLoneCR
ChunkData:ChunkData->ChunkSizeLine/ConsumeChunk ChunkSizeZero->TrailerLine/None Error->Failed/None
TrailerLine:Byte->TrailerLine/ScanTrailerByte CR->TrailerCR/TrailerCR LF->Failed/FailLineEnd Error->Failed/None
TrailerCR:HeaderField->TrailerLine/ParseTrailerField EndOfHeaders->ReqLine/EmitChunked Error->Failed/FailLoneCR
Failed: <none>
      |""".stripMargin
}
