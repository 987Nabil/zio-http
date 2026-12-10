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
package zio.http

import java.util.concurrent.TimeUnit

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations._
import org.openjdk.jmh.infra.Blackhole

import zio.blocks.endpoint.{PathCodec, RoutePattern, RouteTree}
import zio.blocks.endpoint.RoutePattern.MethodSyntax

/**
 * Route dispatch cost: boot-compiled [[RouteTable]] from the raw [[Target]]
 * (`arm=table`) vs the `RouteTree` lookup from a `Path` (`arm=tree`).
 *
 * The route count param scales the corpus (32 / 128 / 1024 routes); every
 * lookup also runs `pattern.decode`, so the benchmark consumes the matched
 * route identity and its decoded variables, not just the match.
 */
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1)
class RouteDispatchBenchmark {

  @Param(Array("32", "128", "1024"))
  var routes: Int = uninitialized

  @Param(Array("tree", "table"))
  var arm: String = uninitialized

  private var tree: RouteTree[Route[Any]] = uninitialized
  private var table: RouteTable[Any]      = uninitialized
  private var methods: Array[Method]      = uninitialized
  private var targets: Array[Target]      = uninitialized
  private var paths: Array[Path]          = uninitialized
  private var cursor: Int                 = 0

  @Setup(Level.Trial)
  def setup(): Unit = {
    val generated = (0 until routes).map { index =>
      val prefix                     = s"r$index"
      val pattern: RoutePattern[Any] =
        index % 4 match {
          case 0 => (Method.GET / prefix / PathCodec.int("id")).asInstanceOf[RoutePattern[Any]]
          case 1 => (Method.POST / s"$prefix/static").asInstanceOf[RoutePattern[Any]]
          case 2 =>
            (Method.GET / prefix / PathCodec.int("a") / "sub" / PathCodec.uuid("b"))
              .asInstanceOf[RoutePattern[Any]]
          case _ => (Method.GET / prefix / PathCodec.string("name") / "tail" / "leaf").asInstanceOf[RoutePattern[Any]]
        }
      Route(pattern, Handler.succeed(Response.ok))
    }

    val all = Routes.fromIterable(generated)
    tree = EngineDispatch.buildRouteTree(all)
    table = RouteTable(all)

    val raw = Array(
      "/r0/123",
      "/r1/static",
      "/r2/7/sub/550e8400-e29b-41d4-a716-446655440000",
      "/r3/report/tail/leaf",
      "/r0/not-an-int",
      "/missing/path",
    )
    targets = raw.map(value => Target.parse(value).toOption.get)
    paths = targets.map(_.path)
    methods = Array(
      Method.GET,
      Method.POST,
      Method.GET,
      Method.GET,
      Method.GET,
      Method.GET,
    )
  }

  @Benchmark
  def dispatch(blackhole: Blackhole): Unit = {
    cursor = (cursor + 1) % targets.length
    val method = methods(cursor)
    val target = targets(cursor)
    if (arm == "tree") {
      tree.get(method, paths(cursor)).toOption match {
        case Some(route) =>
          blackhole.consume(System.identityHashCode(route))
          route.pattern.decode(method, paths(cursor)) match {
            case Right(vars) => blackhole.consume(vars.hashCode())
            case Left(_)     => blackhole.consume(-1)
          }
        case None        => blackhole.consume(0)
      }
    } else {
      table.matchTarget(method, target) match {
        case RouteTable.Result.Hit(route, vars) =>
          blackhole.consume(System.identityHashCode(route))
          blackhole.consume(vars.hashCode())
        case RouteTable.Result.Miss             => blackhole.consume(0)
        case RouteTable.Result.Fallback         => blackhole.consume(-1)
      }
    }
  }
}
