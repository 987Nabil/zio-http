# Request-body API: a demand-driven pump and typed body states

Status: design spike, compiling prototype, no transport wiring
Base: `b29686c7` (`h1-headfirst-058`) — `H1Head` + `BodyPolicy = Buffer | Discard | Stream`
Package: `zio-http-server-loom/src/main/scala/zio/http/body/` (prototype only)
Parent design: `state-machine-http-framework.md`, Designs 5 and 7, "Level-1 API"

## Objective

Answer one question: **what should a user (or an AI) write to read a request body in zio-http 4, given a
synchronous handler and a Loom virtual thread per connection?**

The stack already routes from the request head and can decide a `BodyPolicy` before any body byte is read.
What is missing is the seam between that decision and user code. This spike fixes the seam's shape, proves it
compiles, and pins the illegal programs with compiler tests. It deliberately does not touch `Handler`,
`Request`, `Response`, `Routes`, or `H1Transport`.

## Ground truth

- `Handler.handle(request, context, vars, scope): Response | Halt` is synchronous. No `ZIO` in the type.
- `LoomServer`/`H1Transport` give each connection its own virtual thread. A handler runs on that thread and
  can therefore **block** without pinning a carrier (JDK 25, JEP 491).
- `BodyPolicy.Stream` exists but is reserved: "the synchronous handler contract cannot consume a live body,
  so the decoder treats it as `Buffer`".
- `Body` (zio-blocks) is a pull `Stream` plus `toChunk`/`toArray`/`text` for the buffered case.
- `EngineDispatch.dispatch(head, body, decision)` materialises a `Request` after the head decision.
- `H1Transport.sendContinue` already knows whether the body will be read, so `100-continue` is an event the
  driver can withhold for a head-time rejection.

The last two points are the important ones: the engine can already say "I will not read this body", and the
runtime can already pause the handler. The API just has to stop pretending the body is a value.

## The question in one line

> `BodyPolicy.Stream` for a synchronous handler means **a blocking pull cursor**, not a fiber, a queue, or a
> callback: the handler's virtual thread parks inside `next()` until the decoder has the next chunk.

## Naming (one word per concept)

| concept | name | notes |
|---|---|---|
| typed request | `TypedRequest[S]` | `S = Bodyless \| HasBody` |
| body handle | `BodyCursor` | one per request, one-shot |
| one pull | `Read.Data` / `Read.End` | no error case; see "failure surface" |
| read everything | `cursor.readAll()` | `(Drained, Chunk[Byte])` |
| read text | `cursor.text(limit)` | UTF-8, rejects over limit |
| read JSON | `cursor.asJson[A]` | zio-schema codec, decode error as a value |
| "I read it" | `Drained` + `drained.respond(response)` | the one respond verb |
| "I refuse it" | `TypedRequest[HasBody].discard(response)` | the one decline verb |
| handler result | `BodyResult` | `Consumed` / `Refused`; no tokenless case |
| bodyless handler result | `Response \| Halt` | no token, no wrapper |

Retired spellings (do not reintroduce): `Outcome`, `Pull`, `CanRespond`, `RequestOf`, `BodyAware` at a route,
`Outcome.empty`, `BodyResult.NoBody`, `decline(status)`, `close`.

---

## Options and trade-offs

### A. What the user-facing body API becomes

| option | what the handler gets | early 413/404 | memory | AI/compiler checkable | verdict |
|---|---|---|---|---|---|
| **A1. Keep `request.body: Body`** | the current `Body`; `Stream` only changes the decoder | only by reading the head itself | whole body | no | status quo; does not use the head decision |
| **A2. `Body.asStream` at the edge** | a `zio.blocks.streams.Stream` / `ZStream` | no (forced later) | streamed | no: effectful consumption needs a runtime | rejected |
| **A3. Pull cursor in the handler** | `BodyCursor` with `next(): Read` | yes, before the first `next()` | one chunk | yes, with typed request states | **chosen** |
| **A4. CPS `Step` in the handler** | `NeedBody(demand, k)` continuations | yes | one chunk | total, but unreadable | rejected (Design 5 says "keep `Handler` as-is") |

### B. How much statically type the body

| option | rejects respond-before-drain | rejects read-twice | rejects use-after-discard | ergonomics |
|---|---|---|---|---|
| **B1. No typing, runtime flags** | no | runtime 500 | runtime 500 | best |
| **B2. `TypedRequest[Bodyless \| HasBody]` + terminal tokens** | **yes** | yes for the realistic shape | **yes** | good |
| **B3. Full typestate threading** | yes | yes | yes | hostile |

`B2` is chosen. Its gate is **evidence**, not `Nothing` (see "Why evidence, not `Nothing`").

### C. How the engine selects `Stream` without changing `Route`/`Handler`

| option | signature change | hidden state | legacy handlers | verdict |
|---|---|---|---|---|
| **C1. Body-mode metadata on `Route`** | yes (`Route`/`Routes`) | none | safe, explicit | **recommended for opt-in `Stream`**, out of scope (MUST NOT) |
| **C2. Thread-local bridge** | no | yes | unsafe across thread hops | documented trap; not built |
| **C3. `Body.fromStream` over the connection, materialise on access** | no | none | buffers on access | viable fallback, **not a default** (see below) |

**Default stays `Buffer`/`Discard`.** A non-body-aware route keeps today's behaviour: the engine reads the
framed body (or discards it) before dispatch, so `maxRequestBodySize` is enforced at head time and the
connection is in sync before the handler runs. `Stream` is opt-in per route and needs the route's body mode,
because only then does the engine know the handler will drain or discard.

Why `Stream`-by-default is wrong:

1. **Oversize uploads move from head-time 413 to mid-read failures.** With `Buffer`, the engine compares
   `Content-Length`/counts bytes before the handler and can answer 413 with the connection in sync. With
   `Stream`, nothing is read at dispatch, so the limit can only fire mid-read; a legacy handler that never
   expected that path surfaces it through the defect handler as a **500**.
2. **Keep-alive needs an explicit drain.** If a handler under `Stream` never touches `body`, the engine must
   still consume the framed bytes before the next request or the connection desynchronises. Today that drain
   is the head decision's job; making it implicit for every route re-creates the buffering the policy exists
   to avoid, just later and less visibly.
3. **`Expect: 100-continue` becomes handler-dependent.** Opt-in makes "the handler will read" a static fact,
   which is exactly what the interim response needs.

So: `Buffer`/`Discard` by default, `Stream` only for routes that declare a body-aware handler.

---

## Chosen shape

### The pump (Design 5, internal)

```scala
private[body] sealed trait Step
private[body] object Step {
  final case class Continue(k: () => Step)                      extends Step
  final case class NeedBody(demand: Int, k: BodyReply => Step)  extends Step
  final case class Send(chunk: Chunk[Byte], k: () => Step)      extends Step
  case object Done                                              extends Step
}

private[body] sealed trait BodyReply
private[body] object BodyReply {
  final case class Bytes(bytes: Chunk[Byte]) extends BodyReply
  case object End                            extends BodyReply
  final case class Failed(cause: Throwable)  extends BodyReply
}

private[body] trait BodySource { def demand(max: Int): BodyReply }
```

`demand` is a byte count, not a queue length. `BodyPump.drive` trampolines a `Step` to `Done`; the driver
answers each `NeedBody` with exactly one `BodyReply`. `Send` is response-side only.

Adaptation, and why it is not a compromise:

- `Continue`/`Send` carry `() => Step` instead of a `HandlerState` enum. A prototype has no handler-state type
  to point at; closures are the minimal defunctionalisation and can become an int-indexed table later.
- For a synchronous handler `NeedBody(d, k)` is resolved eagerly: `BodyCursor.next()` calls
  `source.demand(d)` and blocks. That is the whole sync adaptation. The `Step` machine remains for the driver
  and for streaming responses.
- `Step`, `BodyReply`, `BodySource`, `BodyPump` are `private[body]`. They are the engine seam; promoting them
  is wiring work and is deliberately not part of the user API.

### The cursor

```scala
enum Read {
  case Data(bytes: Chunk[Byte])
  case End(drained: Drained)
}

final class BodyCursor {
  def bytesRead: Long
  def next(): Read
  def readAll(): (Drained, Chunk[Byte])
  def text(limit: Int): (Drained, String)          // UTF-8; BodyLimitExceeded over the limit
  def asJson[A](using Schema[A]): (Drained, Either[String, A])
  def drain(): Drained
}
```

One `next()` = one `NeedBody`. The cursor is one-shot at runtime; reuse after `End`, a failure, or a discard
throws `IllegalStateException` naming the mistake.

`asJson` exists because a JSON codec is already on the module's classpath (`zio-schema-json`). A decode error
is a value (`Left(message)`), not an exception: the body was read fine, only the payload was wrong.

### The typed request

```scala
sealed trait BodyState
sealed trait Bodyless extends BodyState
sealed trait HasBody  extends BodyState

final class TypedRequest[S <: BodyState] {          // real class, not an opaque alias
  def method: Method; def url: URL; def headers: Headers; def version: Version
  def hasBody: Boolean
  def body(using NoEagerBody): Nothing              // diagnostic only; no instance exists
  def cursor(using CanConsume[S]): BodyCursor
  def drain()(using CanConsume[S]): Drained
  def discard(response: Response)(using CanConsume[S]): BodyResult
  def respond(response: Response | Halt)(using CanRespondDirectly[S]): Response | Halt
}
```

Terminal tokens are unforgeable (package-private constructors):

```scala
final class Drained(method, url, headers, version, bytesRead) {
  def respond(response: Response | Halt): BodyResult
}
final class Discarded(response, bytesRead)

sealed trait BodyResult
object BodyResult {
  private[body] case class Consumed(drained: Drained, response: Response | Halt)
  private[body] case class Refused(discarded: Discarded)
}
```

`BodyResult` has **no public factory and no tokenless case**. `BodyResult.NoBody` does not exist: a bodyless
handler returns `Response | Halt` directly, so there is nothing to forge. An earlier `Outcome.empty` bypass
was removed for that reason; `BodyApiCompileErrorsSpec` asserts both `NoBody` and `empty` are not members.

### Why evidence, not `Nothing`

The first revision gated `respond` with `inline def respond(...): Nothing = compiletime.error(...)`. That
leaked: `def helper(req, r) = req.respond(r)` infers `Nothing`, and `Nothing` conforms to `BodyResult`, so
`handler(helper)` type-checked. The gate is now an unsatisfiable implicit:

```scala
sealed trait CanRespondDirectly[S <: BodyState]   // given only for Bodyless
sealed trait CanConsume[S <: BodyState]           // given only for HasBody
sealed trait NoEagerBody                          // no instance at all; carries the `.body` diagnostic
```

`@implicitNotFound` supplies the message, and the failure happens at the method definition, before any
expected type is considered. The helper-extraction case is in the compile-fail suite.

### Route integration: `handler(...)`, no adapter name

`TypedRequest`'s companion provides `ToHandler` instances:

```scala
implicit def hasBodyFunctionIsHandler:  ToHandler.Aux[TypedRequest[HasBody]  => BodyResult,      Any, Any]
implicit def bodylessFunctionIsHandler: ToHandler.Aux[TypedRequest[Bodyless] => Response | Halt, Any, Any]
```

They delegate to the existing `ToHandler[Request => Response | Halt]`, so `Route(pattern, handler(echo))`
works and user code never names an adapter. `ToHandler`'s `@implicitNotFound` message lists both shapes.

The body-aware adapter also owns the single failure mapping: it catches `BodyReadException` (400) and
`BodyLimitExceeded` (413) instead of letting them reach the defect handler as a 500.

---

## What `BodyPolicy.Stream` means

| policy | engine behaviour | handler sees | early decision |
|---|---|---|---|
| `Buffer` (default) | read the framed body before dispatch | `Request` with `Body.fromChunk` (today) | head-time only (max size) |
| `Discard` (default for rejects) | consume the framed bytes, keep no copy | `Request` with an empty `Body` (today) | head-time reject |
| `Stream` (opt-in) | do not read before dispatch; hand the handler a live `BodySource` | `TypedRequest[HasBody]` → blocking cursor | first `NeedBody`, so 413/417/404 and `100-continue` happen before a byte is read |

Three consequences:

1. `Expect: 100-continue` moves from "the driver guesses" to "the first `NeedBody` causes the interim
   response". A handler that discards before pulling skips the interim and the upload.
2. `maxRequestBodySize` stays an engine limit; under `Stream` it becomes a handler-level check
   (`Content-Length` or `cursor.bytesRead`/`text(limit)`), which is why `Stream` is not the default.
3. A legacy `Handler` must not be placed on a `Stream` route unless the engine can still drain the unread
   body. That is a route-metadata decision, not something to infer.

---

## Before / after

### Echo — legacy (unchanged, still compiles)

```scala
val legacy = handler { (req: Request) =>
  responseAsResult(Response(status = Status.Ok, body = req.body))
}
```

### Echo — typed, no mutable token

```scala
val echo: TypedRequest[HasBody] => BodyResult =
  req => req.cursor.readAll() match {
    case (drained, bytes) => drained.respond(Response(status = Status.Ok, body = Body.fromChunk(bytes)))
  }

val routes = Routes(Route(RoutePattern(Method.POST, "/echo"), handler(echo)))
```

### Size limit — refuse before reading, or while reading

```scala
val upload: TypedRequest[HasBody] => BodyResult =
  req =>
    req.headers.toList.find(_._1 == "content-length").flatMap(_._2.toLongOption) match {
      case Some(length) if length > Limit =>
        req.discard(Response.text(Status.PayloadTooLarge, "limit is " + Limit))
      case _ =>
        req.cursor.text(Limit.toInt) match {          // BodyLimitExceeded -> 413 in the adapter
          case (drained, value) => drained.respond(Response.text(Status.Ok, "read " + value.length + " bytes"))
        }
    }
```

### Discard-and-404

```scala
val lookup: TypedRequest[HasBody] => BodyResult = req => req.discard(Response.notFound)
```

### Both in one `Routes`

```scala
Routes(
  Route(RoutePattern(Method.POST, "/typed/echo"), handler(echo)),
  Route(RoutePattern(Method.POST, "/legacy/echo"), legacy),
)
```

## Exact diagnostics

Captured from a real `serverLoom` compile; `BodyApiCompileErrorsSpec` asserts these strings.

### 1. Respond before drain (including an inferred-return helper)

```
Cannot respond to TypedRequest[zio.http.body.HasBody] before its body is drained or discarded. Read it to
the end with `cursor.readAll()` (or `cursor.drain()`), then `drained.respond(response)`; or refuse it with
`request.discard(response)`. Answering before the body is read would desynchronise the connection.
```

### 2. Read twice: the eager body accessor

```
TypedRequest has no eager `body` accessor. A v4 request body is pulled, one chunk at a time, so a handler
never buffers a body it does not need. Use `cursor.readAll()`, `cursor.text(limit)`, or `cursor.asJson[A]`;
use `cursor.drain()` when you only need the connection to stay in sync.
```

### 3. Read twice: a second cursor on the terminal token

```
value cursor is not a member of zio.http.body.Drained
```

### 4. Use after discard

```
value cursor is not a member of zio.http.body.BodyResult
```

### 5. Bodyless request

```
TypedRequest[zio.http.body.Bodyless] has no readable body. Only TypedRequest[HasBody] can be pulled or
discarded: a bodyless request has no cursor, and a body that was already drained or discarded is represented
by the Drained / Discarded token, not by a request. For a bodyless request, respond directly with
`request.respond(response)`; on a HasBody request, `request.discard(response)` is the explicit refusal.
```

### 6. Tokenless result and the old factory

```
value NoBody is not a member of object zio.http.body.BodyResult
value empty is not a member of object zio.http.body.BodyResult
```

### 7. Failure surface

One representation: `BodyReadException` (thrown by the cursor) and its mapping helper.

| failure | exception | HTTP | where mapped |
|---|---|---|---|
| truncated `Content-Length`, bad chunk size, reset mid-body | `BodyReadException` | **400** | `BodyReadException.toResponse`, called by the adapter |
| body over a handler limit (`text(limit)`, `bytesRead`) | `BodyLimitExceeded` | **413** | `BodyLimitExceeded.toResponse`, called by the adapter |

There is no `Read.Failed` case. A desynchronised connection is not recoverable by a handler, so returning an
error value would only create a second thing to match on; the one exception type is the surface.

---

## What stays synchronous

- `Handler`, `Request`, `Response`, `Routes`: **unchanged**.
- The handler body: a plain function, no `ZIO`, no callback, no `Future`.
- Blocking point: exactly one, `BodyCursor.next()` (and the bulk helpers that call it). It parks the
  connection's virtual thread, which the handler already owns.
- No fiber, no queue, no thread hop, no `Scope` change.
- Cursor state is confined to the request; one cursor per request, one request per connection at a time.

## Linearity: what the compiler proves

Proven (evidence-based, so it holds in every context, including inferred-return helpers):

- A `TypedRequest[HasBody]` cannot be answered: `CanRespondDirectly[HasBody]` does not exist.
- A `TypedRequest[Bodyless]` cannot be pulled or discarded: `CanConsume[Bodyless]` does not exist.
- A typed request has no eager `.body`: `NoEagerBody` has no instance.
- A `BodyResult` cannot be produced without a `Drained` or a `Discarded`.
- Bodyless handlers cannot construct a `BodyResult` at all; they return `Response | Halt`.

Not proven (runtime, tested):

- Reusing a cursor value after `End`, a failure, or a discard throws `IllegalStateException`.
- Discarding twice throws `IllegalStateException`.

This is the honest boundary of Design 7 in Scala 3: no linear types, so the token is the static proof and
the cursor's one-shot state is the dynamic proof.

## Migration and compatibility

- Nothing in `Handler`/`Request`/`Response`/`Routes` changed. Existing handlers compile and behave identically.
- New code is opt-in: `handler(typedHandler)` in a route; no adapter name, no request wrapper.
- Default policy for non-body-aware routes stays `Buffer`/`Discard`, including the head-time 413.
- `Stream` is opt-in and requires route-level body-mode metadata; the prototype's `BodySource` is the seam it
  will plug into.
- No public type outside `zio.http.body` is touched except the `ToHandler` diagnostic string.

## Prototype map

| file | contents |
|---|---|
| `BodyPump.scala` | `private[body]` `Step`, `BodyReply`, `BodySource`, `BodyPump` |
| `BodyCursor.scala` | `Read`, `BodyCursor` (`next`/`readAll`/`text`/`asJson`/`drain`), one-shot state |
| `BodyResult.scala` | `Drained`, `Discarded`, `BodyResult` |
| `TypedRequest.scala` | states, `CanConsume`, `CanRespondDirectly`, `NoEagerBody`, `TypedRequest`, `ToHandler` instances |
| `BodyFailures.scala` | `BodyReadException`, `BodyLimitExceeded` and their 400/413 mappings |

Tests (all under `zio-http-server-loom/src/test/scala/zio/http/body/`):

| spec | tests | pins |
|---|---|---|
| `BodyApiCompileErrorsSpec` | 16 | 10 rejected programs (respond-before-drain incl. helper extraction, `.body`, second cursor, use-after-discard, bodyless cursor/discard, forged `NoBody`/`empty`) and 6 accepted flows, with exact messages |
| `BodyApiLegalFlowSpec` | 17 | readAll/text/asJson, pull order, one-shot, discard before/after a pull, double discard, framing failure, 400 mapping, empty body, bodyless factory rejection, `ToHandler` adapters |
| `BodyPumpSpec` | 5 | laziness, demand forwarding, `Send` ordering, cursor/pump demand equivalence |
| `BodyApiErgonomicsSpec` | 6 | echo, declared-length 413, streaming 413 through the adapter, discard-and-404, legacy coexistence, 32 KB round-trip |

Verified with:

```
./mill mill.scalalib.scalafmt/checkFormatAll
./mill 'serverLoom.jvm[3.9.0].test.testForked'
```

## Deliberately not in scope

- Wiring `BodyPolicy.Stream` into `H1Transport`/`EngineDispatch`, and route body-mode metadata (C1).
- `Body.fromStream` over the live connection (C3) as a fallback.
- HTTP/2 (it keeps buffering; `Stream` there needs flow-control accounting first).
- Trailers on the request path, `CONNECT`, upgrades.
- Response streaming (`Step.Send` is reserved for it).
- Performance work: no JMH, no allocation measurements. The prediction is one `Read.Data` per chunk and zero
  body reads for a discarded request; the next spike measures it.
- Connection disposition on discard. `close` was removed from the API: a handler cannot know whether the
  client is still uploading, so drain-or-close is engine-owned and lives in `HeadDecision`.

## Open product questions

1. **Should any route default to `Stream`?**
   Recommendation: **no**. Keep `Buffer`/`Discard` as the default so the head-time 413 and the
   drain-before-dispatch invariant survive. Make `Stream` opt-in through route-level body-mode metadata, and
   only after the engine owns drain-on-dispose for declared-stream routes. Stream-by-default converts
   oversize uploads into mid-read failures (500 through the defect path for legacy handlers) and breaks
   keep-alive drain for handlers that never touch the body.

2. **Should the typed shapes become `Handler` variants, or stay `ToHandler` conversions?**
   Recommendation: stay conversions for 4.x. They are additive, need no `Handler` signature change, and the
   route line is `handler(typedHandler)` — the same shape users already write. Revisit if a second body-aware
   API appears (streaming request + response).

3. **Is `BodyResult` the right result type, given `Response` is the normal handler result?**
   Recommendation: yes, for body-carrying routes only. It is the only way to make "respond after drain" a
   type error without touching `Handler`; bodyless routes keep returning `Response | Halt`, so the wrapper
   never spreads to handlers that do not need it.
