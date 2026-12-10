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

import zio.http.{Body, Headers, Method, Request, URL, Version}

/** Shared request fixtures for the body API specs. */
object BodyApiFixtures {

  def post(text: String): Request =
    Request(Method.POST, URL.root, Headers.empty, Body.fromString(text), Version.`HTTP/1.1`)

  def postWithContentLength(text: String, length: String): Request =
    post(text).addHeader("content-length", length)

  def empty: Request =
    Request(Method.POST, URL.root, Headers.empty, Body.empty, Version.`HTTP/1.1`)
}
