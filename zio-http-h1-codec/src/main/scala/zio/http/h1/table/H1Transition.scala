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

/** One cell of [[H1MachineSpec]]. */
sealed trait H1Transition extends Product with Serializable

object H1Transition {

  /** A defined transition: the next state and the integer action code. */
  final case class Next(state: Int, action: Int) extends H1Transition

  /** The pair is not part of the specification and cannot be produced. */
  case object Undefined extends H1Transition
}
