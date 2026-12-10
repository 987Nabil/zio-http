/*
 * Copyright 2026 the ZIO HTTP contributors.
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
package zio.http.h1bench

import java.util.concurrent.TimeUnit

import org.openjdk.jmh.annotations._
import org.openjdk.jmh.infra.Blackhole

import scala.compiletime.uninitialized

import zio.http.h1.H1Decoder
import zio.http.h1.table.H1TableParser

/**
 * A/B of the shipped request decoder against the Design 4 table machine on a
 * single head-only request (request line + padded headers + CRLF), fed in
 * socket-sized slices.
 *
 *   - `decoder`: `H1Decoder.feed(array, offset, length)`.
 *   - `table`: `H1TableParser.feed(array, offset, length)`, one dispatch per
 *     byte plus one action dispatch per event.
 *
 * `head` is the approximate head size in bytes; `chunk` is the number of bytes
 * per feed, i.e. the number of driver entries per request. Both arms use the
 * array-slice entry point so neither pays a `Chunk` allocation per feed.
 */
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 5, time = 300, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 300, timeUnit = TimeUnit.MILLISECONDS)
@Fork(value = 2)
class H1TableParseBenchmark {

  @Param(Array("decoder", "table"))
  var arm: String = uninitialized

  @Param(Array("1024", "8192"))
  var head: Int = 0

  @Param(Array("1", "64", "1024"))
  var chunk: Int = 0

  private var wire: Array[Byte] = null

  @Setup
  def setup(): Unit =
    wire = H1TableParseBenchmark.wire(head)

  @Benchmark
  def parse(bh: Blackhole): Unit = {
    var parsed = 0
    if (arm == "decoder") {
      val decoder = new H1Decoder()
      var offset  = 0
      while (offset < wire.length) {
        val length = math.min(chunk, wire.length - offset)
        decoder.feed(wire, offset, length) match {
          case Right(messages) => parsed += messages.length
          case Left(error)     => throw new IllegalStateException(error.message)
        }
        offset += length
      }
      bh.consume(decoder.bufferedBytes)
    } else {
      val parser = new H1TableParser()
      var offset = 0
      while (offset < wire.length) {
        val length = math.min(chunk, wire.length - offset)
        parser.feed(wire, offset, length) match {
          case Right(messages) => parsed += messages.length
          case Left(error)     => throw new IllegalStateException(error.message)
        }
        offset += length
      }
      bh.consume(parser.bufferedBytes)
    }
    bh.consume(parsed)
  }
}

object H1TableParseBenchmark {

  private val PadValue = "p" * 900

  /** A valid GET whose head is at least `headBytes` bytes and has no body. */
  private[h1bench] def wire(headBytes: Int): Array[Byte] = {
    val builder = new StringBuilder(headBytes + 1024)
    builder.append("GET /bench HTTP/1.1\r\n")
    builder.append("Host: benchmark.local\r\n")
    var index   = 0
    while (builder.length + PadValue.length + 12 <= headBytes) {
      builder.append("X-Pad-").append(index).append(": ").append(PadValue).append("\r\n")
      index += 1
    }
    builder.append("\r\n")
    builder.toString.getBytes("ISO-8859-1")
  }
}
