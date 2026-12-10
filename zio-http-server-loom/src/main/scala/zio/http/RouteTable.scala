package zio.http

import scala.collection.mutable
import scala.util.control.NonFatal

import zio.blocks.endpoint.{PathCodec, SegmentCodec}

/**
 * Boot-time compiled route dispatch table: a segment trie built once from
 * [[Routes]] and looked up directly from a request [[Target]].
 *
 * Semantics are exactly those of `EngineDispatch.routeTree`
 * ([[zio.blocks.endpoint.RouteTree]]): literals beat dynamic branches at every
 * level, dynamic branches are probed in `SegmentCodec` key order, an exhausted
 * path falls through to a trailing branch, `HEAD` falls back to `GET`, and a
 * later route overrides an earlier one on the same (method, path). A hit
 * returns the same route object the tree would return, and variables are
 * decoded by the route's own `pattern.decode` on `target.path`, so decoded
 * values are identical by construction.
 *
 * The table reads only `Target.segmentCount` / `Target.segment`, so a request
 * that misses never builds a `Path`, a `URL`, or a `Chunk`. A pattern shape the
 * table cannot compile is recorded against its method by the compile step and
 * served by the existing `RouteTree` lookup: [[matchTarget]] answers
 * `Fallback`, and a miss is authoritative only when the method is fully
 * compiled.
 */
private[http] final class RouteTable[Ctx] private (
  private val roots: Map[Method, RouteTable.Node[Ctx]],
  private val incompleteMethods: Set[Method],
) {

  /**
   * True when every pattern shape registered for `method` compiled into the
   * table. `HEAD` additionally requires `GET` to be complete, because a `HEAD`
   * lookup may fall back to the `GET` subtree.
   */
  def isComplete(method: Method): Boolean =
    !incompleteMethods.contains(method) &&
      (method != Method.HEAD || !incompleteMethods.contains(Method.GET))

  /**
   * Route lookup plus variable decode from the raw target. `Hit` carries the
   * matched route and its decoded variables; `Miss` is authoritative only when
   * [[isComplete]] holds for `method`; `Fallback` means the caller must use the
   * `RouteTree`.
   */
  def matchTarget(method: Method, target: Target): RouteTable.Result[Ctx] =
    if (!isComplete(method)) RouteTable.Result.Fallback
    else
      lookup(method, target).orElse {
        if (method == Method.HEAD) lookup(Method.GET, target) else None
      } match {
        case Some(route) =>
          route.pattern.decode(method, target.path) match {
            case Right(vars) => RouteTable.Result.Hit(route, vars)
            case Left(_)     => RouteTable.Result.Fallback
          }
        case None        => RouteTable.Result.Miss
      }

  private def lookup(method: Method, target: Target): Option[Route[Ctx]] =
    roots.get(method).flatMap(node => RouteTable.Node.lookup(node, target, 0))
}

private[http] object RouteTable {

  sealed trait Result[+Ctx]
  object Result {
    final case class Hit[Ctx](route: Route[Ctx], vars: Any) extends Result[Ctx]
    case object Miss                                        extends Result[Nothing]
    case object Fallback                                    extends Result[Nothing]
  }

  /**
   * Compiles `routes` once; never throws for a shape the table cannot model.
   */
  def apply[Ctx](routes: Routes[Ctx]): RouteTable[Ctx] = {
    val builders   = mutable.LinkedHashMap.empty[Method, Builder[Ctx]]
    val incomplete = mutable.Set.empty[Method]

    def rootFor(method: Method): Builder[Ctx] =
      builders.getOrElseUpdate(method, new Builder[Ctx])

    val all   = routes.routes
    var index = 0
    while (index < all.length) {
      val route        = all(index)
      val alternatives =
        try Some(route.pattern.alternatives)
        catch {
          case NonFatal(_) =>
            // An unexpandable pattern cannot be modelled; every method it could
            // have registered falls back to the `RouteTree`.
            incomplete += route.pattern.method
            None
        }
      alternatives.foreach { expanded =>
        if (expanded.isEmpty) {
          // Mirrors `EngineDispatch.rootRouteTree`: the pattern registers a
          // value at the method root, ignoring its (empty) path.
          rootFor(route.pattern.method).value = Some(route)
        } else {
          var altIndex = 0
          while (altIndex < expanded.length) {
            val alternative = expanded(altIndex)
            try {
              var builder = rootFor(alternative.method)
              val steps   = flatten(alternative.pathCodec)
              var step    = 0
              while (step < steps.length) {
                builder = builder.childFor(steps(step))
                step += 1
              }
              builder.value = Some(route)
            } catch {
              case NonFatal(_) => incomplete += alternative.method
            }
            altIndex += 1
          }
        }
      }
      index += 1
    }

    new RouteTable(
      builders.iterator.map { case (method, builder) => method -> builder.freeze() }.toMap,
      incomplete.toSet,
    )
  }

  /**
   * Flattens a path codec to its physical segments exactly like
   * `RouteTree.flattenPathCodec`, dropping `Empty` segments. `Fallback` must
   * already be expanded by `RoutePattern.alternatives`; if one survives, the
   * exception marks the method incomplete and it is served by the tree.
   */
  private def flatten(codec: PathCodec[?]): Array[SegmentCodec[?]] = {
    val buffer                            = mutable.ArrayBuffer.empty[SegmentCodec[?]]
    def loop(current: PathCodec[?]): Unit =
      current match {
        case PathCodec.Segment(codec)         => if (codec != SegmentCodec.Empty) buffer += codec
        case PathCodec.Concat(left, right, _) =>
          loop(left)
          loop(right)
        case PathCodec.Transform(inner, _, _) => loop(inner)
        case PathCodec.Ignored(inner)         => loop(inner)
        case PathCodec.Fallback(_, _)         =>
          throw new IllegalStateException("Fallback paths must be expanded before flattening")
      }
    loop(codec)
    buffer.toArray
  }

  /**
   * Mirrors `SegmentCodec.key`, which is `private[endpoint]`. Used only to
   * order dynamic branches by `SegmentCodec.keyOrdering`, exactly as
   * `SegmentSubtree.merge` orders them.
   */
  private def keyOf(codec: SegmentCodec[?]): SegmentCodec.Key =
    codec match {
      case SegmentCodec.Empty                       => SegmentCodec.Key.Empty
      case SegmentCodec.Literal(value, _, _)        => SegmentCodec.Key.Literal(value)
      case SegmentCodec.BoolSeg(_, _, _)            => SegmentCodec.Key.Bool
      case SegmentCodec.IntSeg(_, _, _)             => SegmentCodec.Key.Int
      case SegmentCodec.LongSeg(_, _, _)            => SegmentCodec.Key.Long
      case SegmentCodec.StringSeg(_, _, _)          => SegmentCodec.Key.String
      case SegmentCodec.UUIDSeg(_, _, _)            => SegmentCodec.Key.UUID
      case SegmentCodec.Trailing                    => SegmentCodec.Key.Trailing
      case combined: SegmentCodec.Combined[?, ?, ?] =>
        SegmentCodec.Key.Combined(SegmentCodec.flatten(combined).map(keyOf))
    }

  /** Mutable build node; frozen into an immutable [[Node]] after insertion. */
  private final class Builder[Ctx] {
    var value: Option[Route[Ctx]] = None
    val literals                  = mutable.LinkedHashMap.empty[String, Builder[Ctx]]
    val dynamics                  =
      mutable.LinkedHashMap.empty[SegmentCodec.Key, (SegmentCodec[?], Builder[Ctx])]

    def childFor(codec: SegmentCodec[?]): Builder[Ctx] =
      codec match {
        case SegmentCodec.Literal(value, _, _) => literals.getOrElseUpdate(value, new Builder[Ctx])
        case other                             =>
          dynamics.getOrElseUpdate(keyOf(other), (other, new Builder[Ctx]))._2
      }

    def freeze(): Node[Ctx] = {
      val literalNodes = literals.iterator.map { case (value, builder) => value -> builder.freeze() }.toMap
      val ordered      = dynamics.iterator.toArray.sortWith { case ((left, _), (right, _)) =>
        SegmentCodec.keyOrdering.compare(left, right) < 0
      }
      val branches     = new Array[Node.Branch[Ctx]](ordered.length)
      var trailing     = Option.empty[Route[Ctx]]
      var index        = 0
      while (index < ordered.length) {
        val (_, (codec, builder)) = ordered(index)
        val node                  = builder.freeze()
        branches(index) = new Node.Branch(codec, node)
        if (codec == SegmentCodec.Trailing) trailing = node.value
        index += 1
      }
      new Node(literalNodes, branches, value, trailing)
    }
  }

  /** Immutable trie level mirroring `SegmentSubtree`. */
  private[http] final class Node[Ctx] private[RouteTable] (
    val literals: Map[String, Node[Ctx]],
    val dynamics: Array[Node.Branch[Ctx]],
    val value: Option[Route[Ctx]],
    val trailingValue: Option[Route[Ctx]],
  )

  private[http] object Node {

    final class Branch[Ctx] private[RouteTable] (val codec: SegmentCodec[?], val node: Node[Ctx])

    /**
     * Mirrors `SegmentSubtree.get`: literals first (falling through to dynamic
     * branches when the literal subtree misses), dynamic branches in key order,
     * and an exhausted path taking the node value or the trailing branch value.
     */
    def lookup[Ctx](node: Node[Ctx], target: Target, index: Int): Option[Route[Ctx]] = {
      val count = target.segmentCount
      if (index >= count) node.value.orElse(node.trailingValue)
      else {
        val segment = target.segment(index)
        node.literals.get(segment).flatMap(child => lookup(child, target, index + 1)) match {
          case some @ Some(_) => some
          case None           =>
            var branchIndex = 0
            var result      = Option.empty[Route[Ctx]]
            val branches    = node.dynamics
            while (result.isEmpty && branchIndex < branches.length) {
              val branch = branches(branchIndex)
              if (branch.codec == SegmentCodec.Trailing) result = lookup(branch.node, target, count)
              else if (SegmentCodec.matchesComplete(branch.codec, segment))
                result = lookup(branch.node, target, index + 1)
              branchIndex += 1
            }
            result
        }
      }
    }
  }
}
