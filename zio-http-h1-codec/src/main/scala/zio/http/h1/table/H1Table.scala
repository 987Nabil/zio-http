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
 * The compiled half of Design 4: [[H1MachineSpec]] flattened into one dense
 * `Array[Short]`, indexed by `state * EventCount + event`.
 *
 * Each cell packs `(nextState << 8) | action`; [[Undefined]] (`-1`) marks a
 * pair the driver cannot produce. The table is built once at object init,
 * validated there (every event the driver can produce in a state must be
 * defined), and only read afterwards, so the driver's hot loop is one array
 * load plus two bit operations per event with no megamorphic call site.
 *
 * [[dump]] renders the table as stable text; the test suite pins it so any
 * change to the matrix is visible in review.
 */
object H1Table {

  /** Sentinel for a `(state, event)` pair outside the specification. */
  final val Undefined: Short = -1

  /** Dense packed transition table; index is `state * EventCount + event`. */
  private val compiled: Array[Short] = compile()

  /** `0 = regular byte`, `1 = CR`, `2 = LF`; every other byte is regular. */
  private val byteClasses: Array[Byte] = {
    val classes = new Array[Byte](256)
    classes('\r') = 1
    classes('\n') = 2
    classes
  }

  def byteClass(byte: Int): Int = byteClasses(byte).toInt

  /**
   * The packed cell for a pair; [[Undefined]] when the spec has no transition.
   */
  def cell(state: Int, event: Int): Short = compiled(state * H1MachineSpec.EventCount + event)

  def isDefined(state: Int, event: Int): Boolean = cell(state, event) != Undefined

  def nextStateOf(cell: Short): Int = (cell & 0xffff) >> 8

  def actionOf(cell: Short): Int = cell & 0xff

  /** Number of `(state, event)` pairs the spec defines. */
  lazy val definedCount: Int = compiled.count(_ != Undefined)

  /** Number of cells; equal to `StateCount * EventCount`. */
  def cellCount: Int = compiled.length

  /**
   * The reviewable artifact: one line per state listing exactly the events the
   * driver may produce there and what the table does with each, plus a count
   * line. Unlisted events are [[Undefined]] by construction.
   */
  def dump: String = {
    val builder = new StringBuilder(2048)
    builder.append("H1Table v1 (packed Array[Short], cell = (nextState << 8) | action, Undefined = -1)\n")
    builder
      .append("states=")
      .append(H1MachineSpec.StateCount)
      .append(" events=")
      .append(H1MachineSpec.EventCount)
      .append(" cells=")
      .append(cellCount)
      .append(" defined=")
      .append(definedCount)
      .append(" undefined=")
      .append(cellCount - definedCount)
      .append('\n')
    var state   = 0
    while (state < H1MachineSpec.StateCount) {
      builder.append(H1MachineSpec.stateName(state)).append(':')
      var event = 0
      var any   = false
      while (event < H1MachineSpec.EventCount) {
        val packed = cell(state, event)
        if (packed != Undefined) {
          if (any) builder.append(' ')
          builder
            .append(H1MachineSpec.eventName(event))
            .append("->")
            .append(H1MachineSpec.stateName(nextStateOf(packed)))
            .append('/')
            .append(H1MachineSpec.actionName(actionOf(packed)))
          any = true
        }
        event += 1
      }
      if (!any) builder.append(" <none>")
      builder.append('\n')
      state += 1
    }
    builder.toString
  }

  private def compile(): Array[Short] = {
    val cells = new Array[Short](H1MachineSpec.StateCount * H1MachineSpec.EventCount)
    java.util.Arrays.fill(cells, Undefined)
    var state = 0
    while (state < H1MachineSpec.StateCount) {
      var event = 0
      while (event < H1MachineSpec.EventCount) {
        H1MachineSpec.transition(state, event) match {
          case H1Transition.Next(next, action) =>
            require(
              next >= 0 && next < H1MachineSpec.StateCount,
              "next state out of range: " + next + " at " + H1MachineSpec.stateName(state) + "/" +
                H1MachineSpec.eventName(event),
            )
            require(
              action >= 0 && action < H1MachineSpec.ActionCount,
              "action out of range: " + action + " at " + H1MachineSpec.stateName(state) + "/" +
                H1MachineSpec.eventName(event),
            )
            cells(state * H1MachineSpec.EventCount + event) = (((next << 8) | action) & 0xffff).toShort
          case H1Transition.Undefined          => ()
        }
        event += 1
      }
      state += 1
    }
    // Totality at init: a pair the driver can produce must be defined. The test
    // suite re-checks this against the reachable graph.
    state = 0
    while (state < H1MachineSpec.StateCount) {
      var event = 0
      while (event < H1MachineSpec.EventCount) {
        val allowed = (H1MachineSpec.allowedEventMask(state) & (1 << event)) != 0
        require(
          !allowed || cells(state * H1MachineSpec.EventCount + event) != Undefined,
          "missing transition for " + H1MachineSpec.stateName(state) + "/" + H1MachineSpec.eventName(event),
        )
        event += 1
      }
      state += 1
    }
    cells
  }
}
