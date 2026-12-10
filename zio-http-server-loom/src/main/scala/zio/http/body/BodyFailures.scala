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

import zio.http.{Response, Status}

/**
 * The single framing-failure surface. A truncated `Content-Length`, a bad chunk
 * size, or a reset mid-body means the connection cannot be reused; the handler
 * cannot recover, so the cursor throws this instead of returning an error
 * value.
 *
 * HTTP mapping: **400 Bad Request**, not 500. The client sent a broken body;
 * this is not a server defect. [[toResponse]] is the one place that decision is
 * made, and it is what the typed-handler adapter returns.
 */
final class BodyReadException(val cause: Throwable)
    extends RuntimeException("request body read failed: " + cause.getMessage, cause)

object BodyReadException {
  def toResponse(cause: BodyReadException): Response =
    Response.text(Status.BadRequest, "malformed request body")
}

/**
 * A handler-level limit, raised by [[BodyCursor.text]] (and available to any
 * caller that checks `bytesRead`). Distinct from [[BodyReadException]]: the
 * body may be perfectly valid, the policy refused it.
 *
 * HTTP mapping: **413 Payload Too Large**.
 */
final class BodyLimitExceeded(val limit: Int, val read: Long)
    extends RuntimeException("request body exceeds the " + limit + " byte limit (read " + read + ")")

object BodyLimitExceeded {
  def toResponse(cause: BodyLimitExceeded): Response =
    Response.text(Status.PayloadTooLarge, "request body exceeds the " + cause.limit + " byte limit")
}
