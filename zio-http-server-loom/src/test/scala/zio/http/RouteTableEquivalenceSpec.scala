package zio.http

import zio.blocks.context.Context
import zio.blocks.endpoint.{PathCodec, RoutePattern, SegmentCodec}
import zio.blocks.endpoint.RoutePattern.MethodSyntax
import zio.test._

/**
 * Differential proof that the boot-compiled [[RouteTable]] agrees with the
 * `RouteTree` lookup on every route shape the server supports.
 *
 * For a corpus of 50+ routes the spec asserts, per request:
 *   - a table hit returns the very same `Route` instance as `RouteTree.get`,
 *   - the decoded variables equal `pattern.decode(method, path)` on the tree's
 *     path,
 *   - an authoritative table miss means the tree also finds no route.
 *
 * `Fallback` is a failure here: every shape in the corpus must compile, so the
 * table must never defer on these requests.
 */
object RouteTableEquivalenceSpec extends ZIOSpecDefault {

  private def route[V](pattern: RoutePattern[V], name: String): Route[Any] =
    Route(pattern, Handler.succeed(Response.text(name)))

  private val root: Route[Any]          = route(RoutePattern(Method.GET), "root")
  private val health: Route[Any]        = route(RoutePattern(Method.GET, "/health"), "health")
  private val users: Route[Any]         = route(RoutePattern(Method.GET, "/users"), "users")
  private val usersProfile: Route[Any]  = route(RoutePattern(Method.GET, "/users/profile"), "users-profile")
  private val userById: Route[Any]      =
    route(Method.GET / "users" / PathCodec.int("id"), "user-by-id")
  private val userRepos: Route[Any]     =
    route(Method.GET / "users" / PathCodec.int("id") / "repos" / PathCodec.string("repo"), "user-repos")
  private val orderByUuid: Route[Any]   =
    route(Method.GET / "orders" / PathCodec.uuid("id"), "order-by-uuid")
  private val teamMember: Route[Any]    =
    route(
      Method.GET / "teams" / PathCodec.int("team") / "members" / PathCodec.int("member"),
      "team-member",
    )
  private val deepRoute: Route[Any]     =
    route(
      Method.GET / "a" / PathCodec.int("x") / "b" / PathCodec.uuid("y") / "c" / PathCodec.string("z"),
      "deep",
    )
  private val flagRoute: Route[Any]     =
    route(Method.GET / "flags" / PathCodec.bool("enabled"), "flag")
  private val combinedRoute: Route[Any] =
    route(
      Method.GET / "files" / (SegmentCodec.int("n") ~ "-" ~ SegmentCodec.string("name")),
      "combined",
    )
  private val mixedCombined: Route[Any] =
    route(
      Method.GET / "combo" / (SegmentCodec.int("n") ~ "-" ~ SegmentCodec.string("name")),
      "combo-only",
    )
  private val assets: Route[Any]        = route(Method.GET / "assets" / PathCodec.trailing, "assets")
  private val filesTail: Route[Any]     =
    route(Method.GET / "files" / PathCodec.string("name") / PathCodec.trailing, "files-tail")
  private val createUser: Route[Any]    = route(RoutePattern(Method.POST, "/users"), "create-user")
  private val replaceUser: Route[Any]   =
    route(Method.PUT / "users" / PathCodec.int("id"), "replace-user")
  private val deleteUser: Route[Any]    =
    route(Method.DELETE / "users" / PathCodec.int("id"), "delete-user")
  private val pingPong: Route[Any]      =
    route(Method.GET / (PathCodec.literal("ping").orElse(PathCodec.literal("pong"))), "ping-pong")
  private val multiMethod: Route[Any]   =
    route(RoutePattern(Method.Methods(Set(Method.GET, Method.POST)), "/multi"), "multi")
  private val trailingSlash: Route[Any] =
    route(Method.GET / "slash" / PathCodec.int("id"), "slash")
  private val longRoute: Route[Any]     =
    route(Method.GET / "long" / PathCodec.long("id"), "long")
  private val mixInt: Route[Any]        =
    route(Method.GET / "mix" / PathCodec.int("id"), "mix-int")
  private val mixString: Route[Any]     =
    route(Method.GET / "mix" / PathCodec.string("name"), "mix-string")
  private val liteInt: Route[Any]       =
    route(Method.GET / s"lite/x" / PathCodec.int("id"), "lite-int")
  private val liteName: Route[Any]      =
    route(Method.GET / "lite" / PathCodec.string("name"), "lite-name")
  private val transformed: Route[Any]   =
    route(
      Method.GET / PathCodec.literal("transformed").transform((_: Unit) => "value")((_: String) => ()),
      "transformed",
    )
  private val ignored: Route[Any]       =
    route(Method.GET / PathCodec.int("id").unused, "ignored")

  /**
   * Generated static routes keep the corpus broad without a wall of literals.
   */
  private val generated: Seq[Route[Any]] =
    (0 until 40).map { index =>
      val method = index % 3 match {
        case 0 => Method.GET
        case 1 => Method.POST
        case _ => Method.DELETE
      }
      route(RoutePattern(method, s"/gen/$index/leaf"), s"gen-$index")
    }

  private val routes: Routes[Any] =
    Routes.fromIterable(
      Seq(
        root,
        health,
        users,
        usersProfile,
        userById,
        userRepos,
        orderByUuid,
        teamMember,
        deepRoute,
        flagRoute,
        combinedRoute,
        mixedCombined,
        assets,
        filesTail,
        createUser,
        replaceUser,
        deleteUser,
        pingPong,
        multiMethod,
        trailingSlash,
        longRoute,
        mixInt,
        mixString,
        liteInt,
        liteName,
        transformed,
        ignored,
      ) ++ generated,
    )

  private val tree: zio.blocks.endpoint.RouteTree[Route[Any]] = EngineDispatch.buildRouteTree(routes)
  private val table: RouteTable[Any]                          = RouteTable(routes)

  private final case class Probe(method: Method, raw: String)

  private val probes: List[Probe] =
    List(
      Probe(Method.GET, "/"),
      Probe(Method.GET, "/health"),
      Probe(Method.GET, "/health?verbose=1"),
      Probe(Method.GET, "/users"),
      Probe(Method.POST, "/users"),
      Probe(Method.GET, "/users/profile"),
      Probe(Method.GET, "/users/42"),
      Probe(Method.GET, "/users/-7"),
      Probe(Method.GET, "/users/0"),
      Probe(Method.GET, "/users/42?page=2"),
      Probe(Method.PUT, "/users/42"),
      Probe(Method.DELETE, "/users/42"),
      Probe(Method.GET, "/users/42/repos/zio-http"),
      Probe(Method.GET, "/users/not-an-int"),
      Probe(Method.GET, "/users/2147483648"),
      Probe(Method.GET, "/orders/550e8400-e29b-41d4-a716-446655440000"),
      Probe(Method.GET, "/orders/not-a-uuid"),
      Probe(Method.GET, "/teams/7/members/9"),
      Probe(Method.GET, "/teams/7/members/x"),
      Probe(Method.GET, "/a/1/b/550e8400-e29b-41d4-a716-446655440000/c/tail"),
      Probe(Method.GET, "/a/1/b/550e8400-e29b-41d4-a716-446655440000/c/tail/more"),
      Probe(Method.GET, "/flags/true"),
      Probe(Method.GET, "/flags/false"),
      Probe(Method.GET, "/flags/yes"),
      Probe(Method.GET, "/files/12-report"),
      Probe(Method.GET, "/files/12-report.txt"),
      Probe(Method.GET, "/files/12"),
      Probe(Method.GET, "/assets/css/app.css"),
      Probe(Method.GET, "/assets"),
      Probe(Method.GET, "/assets/"),
      Probe(Method.GET, "/files/report/assets/a/b"),
      Probe(Method.GET, "/files/report"),
      Probe(Method.GET, "/ping"),
      Probe(Method.GET, "/pong"),
      Probe(Method.GET, "/pong/extra"),
      Probe(Method.GET, "/multi"),
      Probe(Method.POST, "/multi"),
      Probe(Method.DELETE, "/multi"),
      Probe(Method.GET, "/slash/1"),
      Probe(Method.GET, "/slash/1/"),
      Probe(Method.HEAD, "/health"),
      Probe(Method.HEAD, "/users/42"),
      Probe(Method.HEAD, "/"),
      Probe(Method.GET, "/users/%34%32"),
      Probe(Method.GET, "/files/report%2Fcopy"),
      Probe(Method.GET, "/files/a%20b"),
      Probe(Method.GET, "/long/9223372036854775807"),
      Probe(Method.GET, "/long/not-a-long"),
      Probe(Method.GET, "/mix/7"),
      Probe(Method.GET, "/mix/abc"),
      Probe(Method.GET, "/lite/x/7"),
      Probe(Method.GET, "/lite/x"),
      Probe(Method.GET, "/lite/name"),
      Probe(Method.GET, "/lite/x/not-an-int"),
      Probe(Method.GET, "/transformed"),
      Probe(Method.GET, "/combo/12-report"),
      Probe(Method.GET, "/combo/not-a-combined"),
      Probe(Method.PATCH, "/health"),
      Probe(Method.OPTIONS, "/users"),
      Probe(Method.GET, "/7"),
      Probe(Method.GET, "/0"),
      Probe(Method.GET, "/users//profile"),
      Probe(Method.GET, "/missing"),
      Probe(Method.GET, "/gen/0/leaf"),
      Probe(Method.POST, "/gen/1/leaf"),
      Probe(Method.DELETE, "/gen/2/leaf"),
      Probe(Method.PUT, "/gen/0/leaf"),
      Probe(Method.GET, "/gen/39/leaf"),
      Probe(Method.GET, "/gen/40/leaf"),
      Probe(Method.GET, "/users/42/repos"),
      Probe(Method.GET, "/a/1/b/550e8400-e29b-41d4-a716-446655440000/c"),
      Probe(Method.GET, "/"),
    )

  private def reference(method: Method, raw: String): (Option[Route[Any]], Option[Any]) =
    URL.parse(raw) match {
      case Left(_)    => (None, None)
      case Right(url) =>
        tree.get(method, url.path).toOption match {
          case Some(matched) => (Some(matched), matched.pattern.decode(method, url.path).toOption)
          case None          => (None, None)
        }
    }

  private def probeResult(probe: Probe): TestResult = {
    val target              = Target.parse(probe.raw).toOption.get
    val (refRoute, refVars) = reference(probe.method, probe.raw)
    table.matchTarget(probe.method, target) match {
      case RouteTable.Result.Hit(matched, vars) =>
        assertTrue(
          refRoute.exists(_ eq matched),
          refVars.contains(vars),
        )
      case RouteTable.Result.Miss               =>
        assertTrue(refRoute.isEmpty)
      case RouteTable.Result.Fallback           =>
        assertTrue(false)
    }
  }

  private def hitRoute(method: Method, raw: String): Option[Route[Any]] = {
    val target = Target.parse(raw).toOption.get
    table.matchTarget(method, target) match {
      case RouteTable.Result.Hit(matched, _) => Some(matched.asInstanceOf[Route[Any]])
      case _                                 => None
    }
  }

  override def spec: Spec[TestEnvironment, Any] =
    suite("RouteTableEquivalenceSpec")(
      test("route identity and variables match RouteTree on the whole corpus") {
        probes.foldLeft(assertTrue(true)) { (acc, probe) =>
          acc && probeResult(probe)
        }
      },
      test("the corpus exercises real hits, not only misses") {
        assertTrue(
          hitRoute(Method.GET, "/users/42").contains(userById),
          hitRoute(Method.GET, "/orders/550e8400-e29b-41d4-a716-446655440000").contains(orderByUuid),
          hitRoute(Method.GET, "/teams/7/members/9").contains(teamMember),
          hitRoute(Method.GET, "/assets/css/app.css").contains(assets),
          hitRoute(Method.GET, "/transformed").contains(transformed),
          hitRoute(Method.GET, "/combo/12-report").contains(mixedCombined),
          hitRoute(Method.GET, "/7").contains(ignored),
          hitRoute(Method.HEAD, "/health").contains(health),
          hitRoute(Method.GET, "/missing").isEmpty,
        )
      },
      test("every corpus route shape compiles into the table") {
        val methods = Method.values.toList ++ List(Method.HEAD)
        assertTrue(methods.forall(table.isComplete))
      },
      test("decodes typed int and uuid variables from the raw target") {
        val byId = Target.parse("/orders/550e8400-e29b-41d4-a716-446655440000").toOption.get
        val team = Target.parse("/teams/7/members/9").toOption.get
        assertTrue(
          table.matchTarget(Method.GET, byId) == RouteTable.Result.Hit(
            orderByUuid,
            java.util.UUID.fromString("550e8400-e29b-41d4-a716-446655440000"),
          ),
          table.matchTarget(Method.GET, team) == RouteTable.Result.Hit(teamMember, (7, 9)),
        )
      },
      test("an empty route set is an authoritative miss") {
        val empty = RouteTable(Routes.empty[Any])
        val path  = Target.parse("/anything").toOption.get
        assertTrue(
          empty.isComplete(Method.GET),
          empty.matchTarget(Method.GET, path) == RouteTable.Result.Miss,
        )
      },
      test("a pattern that cannot expand falls back to the RouteTree") {
        // `orElse` only admits literal branches at the type level; bypassing it
        // models a future/lowered pattern shape and must defer, not misroute.
        val capturing =
          PathCodec.int("id").transform((_: Int) => ())((_: Unit) => 0)
        val badCodec  =
          PathCodec
            .Fallback(capturing.asInstanceOf[PathCodec[Unit]], PathCodec.literal("ok"))
            .asInstanceOf[PathCodec[Unit] { type PathVars = SegmentCodec.NoPathVars }]
        val badRoutes = Routes[Any](route(RoutePattern(Method.GET, badCodec), "bad"))
        val badTable  = RouteTable(badRoutes)
        val path      = Target.parse("/anything").toOption.get
        assertTrue(
          !badTable.isComplete(Method.GET),
          badTable.matchTarget(Method.GET, path) == RouteTable.Result.Fallback,
        )
      },
      test("a structurally matched route whose decode fails defers instead of misrouting") {
        val positive      =
          Method.GET / "pos" / SegmentCodec
            .int("id")
            .transformOrFail((value: Int) => if (value > 0) Right(value) else Left("positive"))((value: Int) =>
              Right(value),
            )
        val positiveRoute = route(positive, "positive")
        val positiveTable = RouteTable(Routes[Any](positiveRoute))
        val accepted      = Target.parse("/pos/1").toOption.get
        val rejected      = Target.parse("/pos/-1").toOption.get
        assertTrue(
          positiveTable.matchTarget(Method.GET, accepted) == RouteTable.Result.Hit(positiveRoute, 1),
          positiveTable.matchTarget(Method.GET, rejected) == RouteTable.Result.Fallback,
        )
      },
      test("EngineDispatch routes from the target and defers an undecodable match") {
        val byId      = route(Method.GET / "by-id" / PathCodec.int("id"), "by-id")
        val engine    =
          new EngineDispatch(Routes[Any](byId), Context.empty, DefectHandler.default, TrustedProxyConfig.default)
        val served    = engine.decideTarget(Method.GET, Target.parse("/by-id/42").toOption.get)
        val missing   = engine.decideTarget(Method.GET, Target.parse("/missing").toOption.get)
        // A structurally matching route whose variable decode fails must take
        // the differential `RouteTree` path and answer exactly as before: 404.
        val positive  =
          Method.GET / "pos" / SegmentCodec
            .int("id")
            .transformOrFail((value: Int) => if (value > 0) Right(value) else Left("positive"))((value: Int) =>
              Right(value),
            )
        val failing   =
          new EngineDispatch(
            Routes[Any](route(positive, "positive")),
            Context.empty,
            DefectHandler.default,
            TrustedProxyConfig.default,
          )
        val deferred  = failing.decideTarget(Method.GET, Target.parse("/pos/-1").toOption.get)
        val servedOk  = served match {
          case HeadDecision.Serve(matched, vars, _) => (matched eq byId) && vars == 42
          case _                                    => false
        }
        val missingOk = missing match {
          case HeadDecision.Reject(response, _, _) => response.status == Status.NotFound
          case _                                   => false
        }
        val deferOk   = deferred match {
          case HeadDecision.Reject(response, _, _) => response.status == Status.NotFound
          case _                                   => false
        }
        assertTrue(servedOk, missingOk, deferOk)
      },
    )
}
