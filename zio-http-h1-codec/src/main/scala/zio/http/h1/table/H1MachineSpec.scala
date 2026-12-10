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

/**
 * The readable half of the table-driven request parser: a total function
 * `(state, event) => next state + action`.
 *
 * The driver ([[H1TableParser]]) produces exactly the events listed in
 * [[H1MachineSpec.allowedEventMask]] for each state, so a missing table cell is
 * a specification bug rather than a runtime possibility. [[H1Table]] compiles
 * this function into a dense `Array[Short]` at init and re-checks that
 * invariant; [[zio.http.h1.table.H1TableSpec]] checks it again plus the
 * reachability of every state.
 *
 * Events are one per consumed byte or one per completed line, never both for
 * the same byte:
 *
 *   - `EvByte`, `EvCR`, `EvLF` are the three byte classes of the 256-entry
 *     class table. A line-scanning state consumes one such event per byte.
 *   - `EvLine`, `EvHeaderField`, `EvEndOfHeaders`, `EvChunkSize` are emitted by
 *     the driver when the byte it just consumed completed a line (so the class
 *     of that byte was `EvLF`). Whether a header line is a field or the empty
 *     terminator is resolved when the event is produced, because that depends
 *     on line length, not on the state.
 *   - `EvBodyComplete`, `EvChunkData`, `EvChunkSizeZero` are progress events
 *     produced without consuming a byte.
 *   - `EvNoBody`, `EvFixedBody`, `EvChunkedBody` are the three outcomes of the
 *     framing decision taken by the `ValidateHead` action.
 *   - `EvError` is the terminal event: an action that rejects moves the machine
 *     through it to [[H1MachineSpec.Failed]].
 */
object H1MachineSpec {

  // ------------------------------------------------------------------ states

  final val ReqLine       = 0
  final val ReqLineCR     = 1
  final val Headers       = 2
  final val HeadersCR     = 3
  final val HeadDecide    = 4
  final val BodyFixed     = 5
  final val ChunkSizeLine = 6
  final val ChunkSizeCR   = 7
  final val ChunkData     = 8
  final val TrailerLine   = 9
  final val TrailerCR     = 10
  final val Failed        = 11

  final val StateCount = 12

  // ------------------------------------------------------------------ events

  final val EvByte          = 0
  final val EvCR            = 1
  final val EvLF            = 2
  final val EvLine          = 3
  final val EvHeaderField   = 4
  final val EvEndOfHeaders  = 5
  final val EvBodyComplete  = 6
  final val EvChunkSize     = 7
  final val EvChunkData     = 8
  final val EvChunkSizeZero = 9
  final val EvNoBody        = 10
  final val EvFixedBody     = 11
  final val EvChunkedBody   = 12
  final val EvError         = 13

  final val EventCount = 14

  // ----------------------------------------------------------------- actions

  final val ActNone              = 0
  final val ActScanReqByte       = 1
  final val ActScanHeaderByte    = 2
  final val ActScanChunkSizeByte = 3
  final val ActScanTrailerByte   = 4
  final val ActReqCR             = 5
  final val ActHeaderCR          = 6
  final val ActChunkSizeCR       = 7
  final val ActTrailerCR         = 8
  final val ActParseRequestLine  = 9
  final val ActParseHeaderField  = 10
  final val ActParseTrailerField = 11
  final val ActValidateHead      = 12
  final val ActEmitEmpty         = 13
  final val ActEmitFixed         = 14
  final val ActEmitChunked       = 15
  final val ActBeginChunked      = 16
  final val ActParseChunkSize    = 17
  final val ActConsumeChunk      = 18
  final val ActFailLineEnd       = 19
  final val ActFailLoneCR        = 20

  final val ActionCount = 21

  // -------------------------------------------------------------------- spec

  /**
   * The whole specification. Unlisted `(state, event)` pairs are
   * [[H1Transition.Undefined]]; the driver never produces them.
   */
  def transition(state: Int, event: Int): H1Transition =
    state match {
      case ReqLine       =>
        event match {
          case EvByte  => H1Transition.Next(ReqLine, ActScanReqByte)
          case EvCR    => H1Transition.Next(ReqLineCR, ActReqCR)
          case EvLF    => H1Transition.Next(Failed, ActFailLineEnd)
          case EvError => H1Transition.Next(Failed, ActNone)
          case _       => H1Transition.Undefined
        }
      case ReqLineCR     =>
        event match {
          case EvLine  => H1Transition.Next(Headers, ActParseRequestLine)
          case EvError => H1Transition.Next(Failed, ActFailLoneCR)
          case _       => H1Transition.Undefined
        }
      case Headers       =>
        event match {
          case EvByte  => H1Transition.Next(Headers, ActScanHeaderByte)
          case EvCR    => H1Transition.Next(HeadersCR, ActHeaderCR)
          case EvLF    => H1Transition.Next(Failed, ActFailLineEnd)
          case EvError => H1Transition.Next(Failed, ActNone)
          case _       => H1Transition.Undefined
        }
      case HeadersCR     =>
        event match {
          case EvHeaderField  => H1Transition.Next(Headers, ActParseHeaderField)
          case EvEndOfHeaders => H1Transition.Next(HeadDecide, ActValidateHead)
          case EvError        => H1Transition.Next(Failed, ActFailLoneCR)
          case _              => H1Transition.Undefined
        }
      case HeadDecide    =>
        event match {
          case EvNoBody      => H1Transition.Next(ReqLine, ActEmitEmpty)
          case EvFixedBody   => H1Transition.Next(BodyFixed, ActNone)
          case EvChunkedBody => H1Transition.Next(ChunkSizeLine, ActBeginChunked)
          case EvError       => H1Transition.Next(Failed, ActNone)
          case _             => H1Transition.Undefined
        }
      case BodyFixed     =>
        event match {
          case EvBodyComplete => H1Transition.Next(ReqLine, ActEmitFixed)
          case EvError        => H1Transition.Next(Failed, ActNone)
          case _              => H1Transition.Undefined
        }
      case ChunkSizeLine =>
        event match {
          case EvByte  => H1Transition.Next(ChunkSizeLine, ActScanChunkSizeByte)
          case EvCR    => H1Transition.Next(ChunkSizeCR, ActChunkSizeCR)
          case EvLF    => H1Transition.Next(Failed, ActFailLineEnd)
          case EvError => H1Transition.Next(Failed, ActNone)
          case _       => H1Transition.Undefined
        }
      case ChunkSizeCR   =>
        event match {
          case EvChunkSize => H1Transition.Next(ChunkData, ActParseChunkSize)
          case EvError     => H1Transition.Next(Failed, ActFailLoneCR)
          case _           => H1Transition.Undefined
        }
      case ChunkData     =>
        event match {
          case EvChunkData     => H1Transition.Next(ChunkSizeLine, ActConsumeChunk)
          case EvChunkSizeZero => H1Transition.Next(TrailerLine, ActNone)
          case EvError         => H1Transition.Next(Failed, ActNone)
          case _               => H1Transition.Undefined
        }
      case TrailerLine   =>
        event match {
          case EvByte  => H1Transition.Next(TrailerLine, ActScanTrailerByte)
          case EvCR    => H1Transition.Next(TrailerCR, ActTrailerCR)
          case EvLF    => H1Transition.Next(Failed, ActFailLineEnd)
          case EvError => H1Transition.Next(Failed, ActNone)
          case _       => H1Transition.Undefined
        }
      case TrailerCR     =>
        event match {
          case EvHeaderField  => H1Transition.Next(TrailerLine, ActParseTrailerField)
          case EvEndOfHeaders => H1Transition.Next(ReqLine, ActEmitChunked)
          case EvError        => H1Transition.Next(Failed, ActFailLoneCR)
          case _              => H1Transition.Undefined
        }
      case Failed        => H1Transition.Undefined
      case _             => H1Transition.Undefined
    }

  /**
   * Bit mask of the events the driver can produce in each state. This is the
   * driver's contract and the reachability domain of the totality test.
   */
  val allowedEventMask: Array[Int] = {
    val masks                                 = new Array[Int](StateCount)
    def allow(state: Int, events: Int*): Unit =
      events.foreach(event => masks(state) |= (1 << event))
    allow(ReqLine, EvByte, EvCR, EvLF, EvError)
    allow(ReqLineCR, EvLine, EvError)
    allow(Headers, EvByte, EvCR, EvLF, EvError)
    allow(HeadersCR, EvHeaderField, EvEndOfHeaders, EvError)
    allow(HeadDecide, EvNoBody, EvFixedBody, EvChunkedBody, EvError)
    allow(BodyFixed, EvBodyComplete, EvError)
    allow(ChunkSizeLine, EvByte, EvCR, EvLF, EvError)
    allow(ChunkSizeCR, EvChunkSize, EvError)
    allow(ChunkData, EvChunkData, EvChunkSizeZero, EvError)
    allow(TrailerLine, EvByte, EvCR, EvLF, EvError)
    allow(TrailerCR, EvHeaderField, EvEndOfHeaders, EvError)
    allow(Failed)
    masks
  }

  private val stateNames: Array[String] = Array(
    "ReqLine",
    "ReqLineCR",
    "Headers",
    "HeadersCR",
    "HeadDecide",
    "BodyFixed",
    "ChunkSizeLine",
    "ChunkSizeCR",
    "ChunkData",
    "TrailerLine",
    "TrailerCR",
    "Failed",
  )

  private val eventNames: Array[String] = Array(
    "Byte",
    "CR",
    "LF",
    "Line",
    "HeaderField",
    "EndOfHeaders",
    "BodyComplete",
    "ChunkSize",
    "ChunkData",
    "ChunkSizeZero",
    "NoBody",
    "FixedBody",
    "ChunkedBody",
    "Error",
  )

  private val actionNames: Array[String] = Array(
    "None",
    "ScanReqByte",
    "ScanHeaderByte",
    "ScanChunkSizeByte",
    "ScanTrailerByte",
    "ReqCR",
    "HeaderCR",
    "ChunkSizeCR",
    "TrailerCR",
    "ParseRequestLine",
    "ParseHeaderField",
    "ParseTrailerField",
    "ValidateHead",
    "EmitEmpty",
    "EmitFixed",
    "EmitChunked",
    "BeginChunked",
    "ParseChunkSize",
    "ConsumeChunk",
    "FailLineEnd",
    "FailLoneCR",
  )

  def stateName(state: Int): String = stateNames(state)

  def eventName(event: Int): String = eventNames(event)

  def actionName(action: Int): String = actionNames(action)
}
