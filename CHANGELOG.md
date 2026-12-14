<!--
SPDX-License-Identifier: MIT
SPDX-FileCopyrightText: 2026 Andrew Stevens
-->

# Changelog

Notable changes per release.

## Unreleased

Authentication before anything else, a key store that fails as a `503`
rather than a wave of `401`s, provider errors that no longer reach clients
verbatim, and a Terraform-built Valkey that budget enforcement can use.

Upgrading: `serve` now refuses `TOLLGATE_DATABASE__MAX_CONNECTIONS` below 4, an
`ACQUIRE_TIMEOUT` outside 1 ms to 2147483647 ms, and a Postgres connection that
drops startup options (see Changed). Gemini models other than
`gemini-3.8-flash` need a `[[providers.models]]` thinking row, an explicit
`service_tier` other than the string `"default"` is refused on
`/v1/chat/completions`, native Vertex requests are checked against an
allowlist, `https://` media and client `labels` on native Vertex are refused
by default, Gemini model ids are matched without case (see Changed), camelCase
keys are refused on `/v1/chat/completions` with `upstream = vertex`, a bare
model id there is priced and budgeted as `google/<id>` (see Changed), native
Vertex `maxOutputTokens: 0` is refused (see Security), and a native Vertex path
must be exactly `publishers/google/models/{model}:generateContent` (see
Security). The dev compose stack has moved to ports 23432, 23379 and 23080, so
a local `.env` that points at 5432 or 6379 needs updating, and duration
settings take one whole number and one unit (both in Changed). A custom
OpenAI-compatible upstream whose `2xx` carries no positive integer
`prompt_tokens` is now charged each such request's full reservation (see
Fixed). Deployments that relied on `HTTPS_PROXY` or `ALL_PROXY` must set
`TOLLGATE_PROVIDERS__EGRESS_PROXY` before upgrading. Otherwise provider
traffic, which earlier releases sent through that proxy, connects directly
wherever the network allows it. A provider base URL reached over `http://`
through `HTTP_PROXY` cannot keep that path: with `egress_proxy` set, an enabled
Anthropic base URL and a custom OpenAI-compatible upstream must be `https://`.

The Terraform module now creates Memorystore for Valkey with cluster mode
disabled (see Fixed). The mode is fixed at creation, so `terraform apply`
deletes the existing instance and creates a new one, possibly at a new address,
then updates Cloud Run to point at it. Apply the module and the new image in
the same `terraform apply`, in a quiet window; the module now needs version
6.37 or later of the `hashicorp/google` provider (see Changed), so if your own
lock file selects an older one, run `terraform init -upgrade` first. Until it
finishes, which took about 18 minutes in testing, budgeted requests answer
`503`; that includes single-budget requests on v0.2.0 or earlier, which work
against a cluster-mode instance today. A gateway instance that starts during
that time cannot reach Valkey and does not boot, so with
`cloud_run_min_instances = 0`, requests that need a new instance fail until the
apply completes. The new instance starts empty: `serve` rebuilds every counter
from the Postgres ledger at startup, and reservations in flight during the
switch are lost. If the new image is deployed before the instance is replaced,
the new revision fails its startup probe and does not take traffic. `serve` now
refuses to start against any Valkey that rejects a script touching two keys
with `CROSSSLOT`, or that fails that check for another reason (see Changed).

Two of the further Terraform fixes (see Fixed) change an existing deployment in
place. For them, `terraform plan` replaces the database URL secret version (the
new one is created before the old one is deleted; the password is the same, now
URL-encoded) and sets `deletion_policy = "ABANDON"` on the Cloud SQL user and
on the private services connection. They do not change the Cloud SQL instance
or database, or deploy a Cloud Run revision. Running instances keep the URL
they started with, and new instances read the new version. Anything else in the
plan comes from the Valkey change above. To destroy a deployment, set
`deletion_protection = false` and apply first (see Changed).

### Security

- Every request to `/v1`, any path under `/v1/`, and any path under `/console/`
  is authenticated before any route, extractor or handler runs. Without a valid
  key the answer is `401` (or `503` if the key store cannot answer), shaped for
  the path's family, and it no longer
  reveals which providers are enabled (the streaming routes returned `503`
  "upstream is not configured" first), the admission mode (`501` on a streaming
  chat request under `exact`), the `anthropic-beta` allowlist, the route table
  (`404` and `405` with `Allow`) or body-size limits (`413`).
- Only the exact key shape Tollgate issues is looked up. Anything else is refused
  without a database query.
- A provider's non-2xx response no longer reaches the client. The buffered
  routes returned the provider's status and body verbatim (on the
  `/v1/{provider}/{path}` route inside its `{"response": ..}` envelope), which
  could name the cloud project, region and resource path, and the provider's
  account state. Every route, buffered or streaming, now answers with a status
  classified by fault, a reason header and a fixed message (see Changed). The
  provider's error type and code are logged, and the first 2 KiB of its body
  only at TRACE on request. The same applies to a pre-flight count refusal,
  whose message `exact` admission used to pass back inside a `400`.
- Error events inside a stream that began with `200` no longer reach the
  client verbatim. The relay used to forward the provider's bytes unchanged;
  it now forwards only events it can classify as safe (parsing CR, LF and CRLF
  line ends and multi-line data per the SSE specification), and ends the
  client's stream with one fixed error event on an error or anything it cannot
  classify. Metering still reads the provider's original stream to its end
  (within the idle and maximum-duration limits), even if the client
  disconnects after that.
- A `200` on a stream route that is not an event stream (or is compressed) is
  a `502` `upstream_error` before the stream starts, charged its reservation.
  A buffered `200` whose body is an error (not a JSON object, a non-null
  top-level `error`, or Anthropic's `"type": "error"`) is a `502` too.
- Native Vertex `fileData` URIs are checked in both admission modes. This
  closes a code-level hole: under `exact` admission the gateway forwarded any
  `fileUri` as sent, so a key holder could have Vertex read, on the operator's
  behalf, any object the operator's project can see. There is no evidence it
  was exploited. Which Google identity performs the read is unverified (probe
  P5). A `gs://` URI is now accepted only in a bucket
  listed in `providers.media.gcs_buckets` (empty by default); a URI on a
  `googleapis.com` host or `storage.cloud.google.com` (Cloud Storage over
  https, which would reach a bucket off the allowlist), a URI carrying
  credentials, and any other scheme are refused with a `403` and the new reason
  `forbidden_source`, before the pre-flight count and with fixed text that does
  not repeat the URI.
- Breaking: other `https://` `fileData` URIs on native Vertex are refused with
  a `400` until media support lands. Remote media is unbounded and what a URL
  serves can change between the pre-flight count and the generation, so no
  reservation can bound it.
- Breaking: `labels` on native Vertex are refused unless the operator sets
  `providers.vertex.allow_client_labels = true` (default false;
  `TOLLGATE_PROVIDERS__VERTEX__ALLOW_CLIENT_LABELS`), because they land in the
  operator's billing export. When allowed, the 64-entry and 63-character limits
  apply.
- Native Vertex keys in Google-defined objects must be strict lowerCamelCase or
  strict snake_case. Looser spellings Google also reads (`file__data`,
  `File_Data`, `file_data_`) were rewritten to `fileData` on the forwarded body
  while `fast` admission read the client's bytes and saw no media; they are now
  refused with a `400`, and `fast` admission decides on the body that is
  forwarded. The media check also ignores case and underscores in keys.
- On `/v1/chat/completions` with `upstream = vertex`, a message `content`
  array may carry only `{"type": "text", "text": ...}` parts; any other part
  type (`file`, `input_file`, `file_url`, `imageUrl`, ...) or an extra key in a
  part is a `400`. String content is unchanged.
- Refusals for a bad upstream path or a native Vertex path without a model no
  longer repeat the client's path.
- Native Vertex accepts only the path
  `publishers/google/models/{model}:generateContent`, with a model id of 1 to
  256 ASCII letters, digits, `.`, `_` and `-` starting with a letter or digit,
  and builds the upstream URL from that id one path segment at a time, for both
  the call and the `exact` pre-flight count. Before this, a percent-encoded path
  could change the upstream request so that what was forwarded differed from
  what was priced. Any other path is now a `400` before any provider call.
  Breaking: paths naming another publisher, or with other segments before
  `models/`, used to be forwarded and are now refused.
- The refusal of an unknown `anthropic-beta` value no longer repeats the
  client's string.
- Breaking: on `/v1/chat/completions` with `upstream = vertex`, a top-level
  key containing an uppercase ASCII letter is a `400`, as is one inside
  `google`, `extra_body`, `extra_body.google` or `thinking_config`. Vertex may
  read camelCase aliases (`maxTokens`, `extraBody`, `candidateCount`,
  `serviceTier`) that bypassed the snake_case checks and the reservation. In
  the same objects, a key that matches a checked field once case and
  underscores are ignored but is not spelled exactly as it (`maxtokens`,
  `max__tokens`, `max_tokens_`, `service__tier`), or two keys that differ only
  in case or underscores, is also a `400`. A custom upstream is unchanged.
- Breaking: native Vertex `generationConfig.maxOutputTokens: 0` is a `400`.
  Google may read 0 as unset, leaving generation uncapped behind its
  reservation. (`max_tokens` / `max_completion_tokens` of 0 on
  `/v1/chat/completions` already reserve and forward the 4096 default.)
- Native Vertex: two keys in one Google-defined object that differ only in
  case or underscores (`fileDATA` beside `fileData`, `pARTS` beside `parts`)
  are a `400`; Google's choice between them is not documented, so the media
  check could have read a different one. `videoMetadata`, `executableCode`,
  `codeExecutionResult`, a part's `mediaResolution` and the `parts` of a
  `functionResponse` are now canonicalised and checked like the other
  Google-defined objects. A `fileData` that is not an object is a `403`.
- On `/v1/messages` and `/v1/chat/completions`, the refusals of a
  `cache_control` TTL and of an unpriced model no longer repeat the client's
  TTL or model id. The legacy `/v1/{provider}` route's unpriced refusal still
  returns the client's own `model` field in its body, unchanged from before.
- RUSTSEC-2026-0459 (SQLite before 3.54.0, in `libsqlite3-sys`) does not
  reach the binary. `libsqlite3-sys` is in `Cargo.lock` only through sqlx's
  SQLite driver, which Tollgate does not enable, so `cargo audit` ignores the
  advisory, as it already ignores RUSTSEC-2023-0071 (`rsa`, through the MySQL
  driver). CI now fails if either driver, or either of those crates, enters
  the build graph, so each ignore is checked against its reason on every run.
- `quinn-udp` is updated to 0.5.16 for RUSTSEC-2026-0538 (a receive loop that
  can spin after a truncated datagram on some non-Linux targets). It is in
  `Cargo.lock` only through reqwest's HTTP/3 support, which Tollgate does not
  enable, so it is not compiled into the binary; the update keeps
  `cargo audit` clean without another ignore.
- `url` is updated to 2.5.9 for RUSTSEC-2026-0592 (a stack overflow in
  `Url::origin()` on a URL with many nested `blob:` prefixes), with
  `form_urlencoded` 1.2.3, which `url` 2.5.9 requires. Tollgate is not
  affected: neither Tollgate nor any dependency that uses `url` (reqwest,
  tower-http, redis, sqlx) calls `Url::origin()`. A native Vertex
  `fileData.fileUri` is parsed as a URL, but only its scheme, host and
  credentials are read. The update keeps `cargo audit` clean without another
  ignore. One behaviour change: a configured upstream base URL with `^` in its
  path is now sent with `%5E` in its place.
- Tollgate no longer depends on `chrono` or `humantime`, which RustSec lists
  as unmaintained (RUSTSEC-2026-0543 and RUSTSEC-2026-0542). Timestamps use
  the `time` crate, through sqlx's `time` feature, at 0.3.47 or later, which
  carries the fix for RUSTSEC-2026-0009. Duration settings are read by
  Tollgate's own parser in place of `humantime-serde`. Budget counter keys in
  Valkey, spend windows and the values sent to Postgres are unchanged, so old
  and new instances can run side by side during a rollout.
- The Dockerfile pins its base images (`rust:1.88-slim-bookworm` and
  `gcr.io/distroless/cc-debian13:nonroot`) and the `docker/dockerfile:1.7`
  syntax frontend by digest as well as tag, so two builds of the same commit
  use the same base images. Dependabot now watches the two FROM pins and
  proposes a new distroless digest when that image is rebuilt, which is how CA
  bundle and Debian fixes reach the runtime image. The rust builder is moved by
  hand with the MSRV, and the syntax line is moved by hand. Rebuilding an
  existing release no longer picks up a newer base image; to take a base-image
  fix before the next release, move the digest in the Dockerfile you build
  from. CI now fails if the syntax line, a FROM image or an image used by
  `COPY --from` or `RUN --mount` has no digest.
- The runtime image moves from Debian 12 to Debian 13:
  `gcr.io/distroless/cc-debian13:nonroot` (was `cc-debian12`). Distroless
  ended support for its Debian 12 images in September 2026 and no longer
  updates them. The builder stays on `rust:1.88-slim-bookworm`; a binary built
  against Debian 12's glibc runs on Debian 13's newer one.

### Added

- `x-tollgate-request-id` on every response on `/v1` and `/console/*`: a random
  id generated per request, never taken from the client, and on every log line
  for an authenticated request (not on `tollgate demo`, which has no gate, nor
  on the `500` for a panic in the gate itself).
- `x-tollgate-reason: upstream_rate_limited` on a `429` when the provider is
  rate limiting the deployment, with `Retry-After` when the provider sent a whole
  number of seconds (clamped to 1 to 60, re-written rather than copied).
- A WARN log line, `upstream refused the request`, for every provider refusal,
  with the request id, the provider's error type and code, and the provider's
  own request id. The provider's body is opt-in at TRACE under
  `tollgate::upstream_body` and never exported over OTLP.
- `x-tollgate-reason: forbidden_source` on a `403`, on every route.
- Config: `providers.media.gcs_buckets`, the `[[providers.models]]` table
  (`upstream`, `model`, `thinking`, `max_thinking_tokens`),
  `providers.openai.pin_service_tier` and
  `providers.vertex.allow_client_labels`. See `docs/OPERATIONS.md`.
- Config: `providers.egress_proxy` (`TOLLGATE_PROVIDERS__EGRESS_PROXY`), an
  explicit forward proxy that carries every provider call, buffered and
  streaming. Empty, the default, means direct connections. The value is
  `http://host:port` or `https://host:port`, with the port always given (not
  0) and at most a single trailing `/`; a user name and password are accepted
  with `https://` only. Anything else is refused when `serve` starts, before
  it connects to Postgres, with an error that names the setting and never the
  value. While a
  proxy is set, an enabled Anthropic base URL and a custom OpenAI-compatible
  base URL must be `https://`. A startup `info` line names the egress path,
  direct or the proxy, without credentials. The Terraform `provider_env`
  variable refuses a value holding a URL with a user name or password. See
  `docs/OPERATIONS.md`, reference architecture B.

### Fixed

- The Terraform module created Memorystore for Valkey in cluster mode, which
  refuses any script whose keys sit in different hash slots, even with a single
  shard. Budgeted requests matching more than one budget have answered `503`
  on such an instance since v0.0.1, and every budgeted request has since
  v0.2.2, when each counter gained a second key. The module now sets
  `mode = "CLUSTER_DISABLED"`, and picks the instance's primary address by its
  connection type rather than by its position in the list, failing the apply
  unless exactly one primary is found.
- A fresh Terraform deploy with the default `db-f1-micro` tier failed, since
  v0.0.1: the module set no Cloud SQL edition, and with none set Cloud SQL
  creates a PostgreSQL 16 instance as Enterprise Plus, which refuses that tier. The module
  sets the edition from the tier: Enterprise Plus for tiers starting
  `db-perf-optimized-`, Enterprise for everything else. Tiers that need Hyperdisk (the C4A, C4, C4D
  and N4 series) are not supported, because the module uses an SSD persistent
  disk; the `cloud_sql_tier` description says so.
- The database password went into the database URL secret unencoded. A
  generated password containing `#` or `?` gave a URL the gateway could not
  parse, and one containing `%` followed by two hex digits gave the wrong
  password, so the gateway did not boot. That was more than half of generated
  passwords, since v0.0.1. The module now URL-encodes the password in
  the secret; the password itself is unchanged.
- `terraform destroy` could not complete. Since v0.0.1, Cloud SQL refused to
  drop the database while connections were open and the `tollgate` user once it
  owned tables, the private services connection could not be deleted for
  several hours after the instance, and Cloud Run's provider-default deletion
  protection refused the service with no way to turn it off. The database, the
  user and the connection now carry `deletion_policy = "ABANDON"`, and Cloud
  Run's protection follows the new `deletion_protection` variable;
  `docs/OPERATIONS.md` has the steps. On a deployment created before
  this release, the database keeps its old setting, so its teardown needs one
  `terraform state rm`, also in `docs/OPERATIONS.md`.
- Every `terraform plan` proposed an in-place update to the Cloud Run service
  that changed nothing, because the provider reads back a service-level
  `scaling` block the module does not set. The module ignores changes to that
  block until it can require a provider that fixes this (7.13.0).
- A key store that cannot answer (Postgres down, the lookup pool exhausted, a
  lookup over its deadline) is a `503` with `x-tollgate-reason: backend_error`,
  not a `401`. A lookup that hit a schema mismatch is the same `503` rather than
  a panic.
- `generationConfig.candidateCount` above 1 on native Vertex was reserved as
  one candidate and could settle at several times its reservation. It is now
  refused, like `n > 1` on `/v1/chat/completions`.
- Allowlisted `anthropic-beta` values were accepted on `/v1/messages` and then
  dropped, so a request depending on one silently did not get it. They are now
  forwarded on the Messages call, buffered and streaming (every header
  instance, comma-split, deduplicated), and not on the `exact` pre-flight
  count.
- A native Vertex `2xx` with no `usageMetadata` object, or with no positive
  `promptTokenCount` in it, was charged only its reserved prompt leg (or,
  where it carried other counts but no prompt count, only what those counts
  cost, recorded as `allowed`), although a reply without usage does not show
  what the request cost. It is now charged its full reservation and recorded
  as `estimated`, with or without candidates, and logged at WARN,
  `vertex 2xx reported no usage; charging the reservation`. In a live check
  every `2xx` Vertex returned reported usage, including replies with no output
  and replies stopped for safety, so this is not expected in normal operation.
  A non-`2xx` is still charged what it reports, and the Anthropic routes still
  charge a buffered `2xx` whose usage costs nothing its reserved prompt leg.
  The ERROR line for usage that cannot be trusted now reads
  `upstream usage is implausible, self-contradictory or missing; charging the reservation`.
- On `/v1/chat/completions` and `/v1/openai/chat/completions`, with either
  upstream, a `2xx` with no `usage` object, or with no positive integer
  `prompt_tokens` in it, was charged only its reserved prompt leg, or, where
  it carried other counts but no prompt count, only what those counts cost
  (the latter recorded as `allowed`). It is now charged its full reservation
  and recorded as `estimated`, and logged at WARN,
  `openai 2xx reported no usage; charging the reservation`. A non-`2xx` is
  still charged what it reports. A custom upstream that never reports usage is
  now charged its reservation on every request, and one that reports
  `prompt_tokens` as 0 for a prompt served wholly from its own cache would
  have each such request charged its reservation too. In a live check every
  `2xx` the Vertex OpenAI-compatible endpoint returned reported a positive
  `prompt_tokens`, so with `upstream = vertex` this is not expected in normal
  operation. A stream on `/v1/chat/completions` whose usage report has no
  positive integer `prompt_tokens`, which was charged that report's cost (as
  little as 1 micro), is now charged its reservation in the same way, with
  the WARN `openai stream reported no usage; charging the reservation`.
- On the OpenAI-compatible streaming route, a connection that fails once it
  is established (for an `https://` provider, once the TLS session is up),
  whether or not the request was written, is now charged its reservation as
  `estimated`, as on the buffered and Anthropic routes; earlier releases
  released it.

### Changed

- The Terraform module needs version 6.37 or later of the `hashicorp/google`
  provider, up from 6.24. It now asks for the Memorystore endpoints with
  `desired_auto_created_endpoints` in place of the deprecated
  `desired_psc_auto_connections`, which on a cluster-mode-disabled instance
  makes every `terraform plan` propose replacing the instance. The lock file
  already selects 6.50.0.
- The Terraform module has a `deletion_protection` variable (default `true`)
  for the Cloud SQL instance and the Cloud Run service, which were always
  protected. While it is `true`, `terraform destroy` is refused at the Cloud
  Run service, before anything holding data is deleted. Set it to `false` and
  apply before `terraform destroy`. A first deploy also needs it `false` until
  the service has started; the README has the sequence.
- `serve` refuses to start against a Valkey that rejects a script touching two
  keys, which is what a server in cluster mode does, and says so. A server that
  gives a reply only a cluster sends (`CLUSTERDOWN`, `TRYAGAIN`) is refused the
  same way. Any other failure of that startup check also stops `serve`, with the
  server's error, except that a server that is loading its data, running a long
  script, not answering in time, or is a replica that has lost its primary gets
  about 15 seconds to recover first. A server you run yourself in cluster mode,
  or one that cannot run scripts, is now refused at boot instead of answering
  `503` to every budgeted request. The check uses the keys `tollgate:probe:a`
  and `tollgate:probe:b`, so a Valkey ACL user needs access to them (a
  `~tollgate:*` key pattern covers them).
- Provider clients now ignore `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`,
  `NO_PROXY` and their lower-case forms, which earlier releases honoured,
  including for the metadata token request; a warning at startup, before
  `serve` connects to Postgres, names any that are set to a non-empty value.
  `NO_PROXY` no longer exempts any provider host; with `egress_proxy` set
  every provider call uses it. The proxy carries provider calls only: the GCP
  metadata token request, Postgres, Valkey and any OTLP collector are reached
  directly. `egress_proxy` accepts a user name and password only with an
  `https://` proxy; such a value is a secret, so load it from Secret Manager.
- The buffered provider client now has a 10 second connect timeout, as the
  streaming client already did, with or without an egress proxy. A connection
  that is not established in time is released, since nothing was sent. With
  `TOLLGATE_PROVIDERS__REQUEST_TIMEOUT` under 10 seconds, that timeout fires
  first on the buffered client and the request is charged as `estimated`.
- The GCP metadata token request is bounded at 10 seconds, covering the whole
  fetch. When it expires, the request fails before anything is sent to the
  provider and is released.
- Breaking: duration settings (`TOLLGATE_HTTP__REQUEST_TIMEOUT`,
  `TOLLGATE_HTTP__SHUTDOWN_GRACE`, `TOLLGATE_DATABASE__ACQUIRE_TIMEOUT`,
  `TOLLGATE_RELOAD__INTERVAL`, `TOLLGATE_RETENTION__WINDOW`,
  `TOLLGATE_PROVIDERS__REQUEST_TIMEOUT`, and the same keys in
  `tollgate.toml`) take one whole number followed by `ms`, `s`, `m`, `h` or
  `d`, such as `15s`, `10m` or `90d`. Every value in `.env.example` and the
  docs still parses, and each of the five units means what it meant before.
  Compound values (`1m30s`), fractions (`1.5h`), spaces inside a value, any
  other unit name (such as `5min`, `2hr`, `90days`, `1wk` or `5µs`), the units
  `ns`, `us`, `w`, `M` and `y`, and a bare `"0"` string in `tollgate.toml` were
  accepted before and are now refused at startup with a message naming the
  setting. A bare non-negative whole number, such as
  `TOLLGATE_RELOAD__INTERVAL=0`, was already refused; its message now names
  the unit it needs (`0s`).
- Breaking: on `/v1/chat/completions` with `upstream = vertex`, a bare model id
  is priced, budgeted, recorded in the ledger and logged under the
  `google/`-prefixed id it is forwarded as, so `gemini-x` and `google/gemini-x`
  are one model with one price. Each spelling used to take its own price row and
  `model:` budget, so a client could pick the cheaper row or step around a
  model-scoped budget by changing spelling. Re-price bare ids as `google/<id>`
  under provider `openai`, and move `model:openai:<id>` budgets to
  `model:openai:google/<id>`: a bare-id price row or budget now matches nothing,
  and the gateway logs a warning naming each such price row at startup and on
  the reload that changes the set, and counts each such budget in
  `tollgate_unmatchable_budgets`. Ledger rows written before the change keep the
  spelling they were recorded under. A custom upstream is unchanged.
- Breaking: a Gemini model on either Vertex route (native, or
  `/v1/chat/completions` with `upstream = vertex`) is refused with a `400`
  unless a thinking rule covers it. Only `gemini-3.8-flash` (and
  `google/gemini-3.8-flash`) is built in, as `within_output_cap`, because only
  it was proven live to count thinking against the output cap. Add a
  `[[providers.models]]` row for any other: `within_output_cap`, or `additive`
  with `max_thinking_tokens`, which reserves that many more output tokens (or
  the request's larger explicit thinking budget). `additive` without
  `max_thinking_tokens` refuses startup.
- Gemini model ids are matched without ASCII case, for the Gemini check and the
  thinking-rule lookup, on both Vertex routes. On `vertex-openai` a rule is
  looked up by the id that is forwarded, so a bare `gemini-x` and
  `google/gemini-x` share one rule (an operator row for either covers both),
  and two rows that name the same forwarded model in any case or spelling
  refuse startup.
- A request body carrying an integer outside the 64-bit signed and unsigned
  ranges is refused with a `400` on native Vertex (checked as a parsed value),
  `/v1/chat/completions` and `/v1/messages` (re-serialised before they are
  forwarded), rather than checked or forwarded as the nearest float.
- Breaking: on `/v1/chat/completions` a `service_tier` that is present and not
  exactly the string `"default"` is refused, including `"auto"`, `null`,
  numbers, arrays and other casings. A custom upstream at
  `api.openai.com` now gets `service_tier: "default"` on every request
  (`providers.openai.pin_service_tier`, default on for that host only). Vertex
  never gets the field.
- Breaking: native Vertex requests are checked against an allowlist. Top-level
  `cachedContent`, `routingConfig`, `modelConfig`, `modelArmorConfig`, `model`
  and unknown fields are refused; `tools` may carry only
  `functionDeclarations`, `toolConfig` only `functionCallingConfig`;
  `generationConfig` accepts the text-generation fields listed in the README
  (`responseModalities` only `["TEXT"]`, `thinkingBudget` -1 or more), and
  `labels` only when the operator allows them (see Security). Duplicate JSON keys and
  two spellings of one field are refused, and keys in Google's own objects must
  be strict lowerCamelCase or snake_case. The checks run on the parsed body with
  those objects read as camelCase; the client's bytes are then forwarded
  unchanged (key order in schemas included), which is the same request
  because every ambiguous body was refused and Google's parser accepts both
  spellings (a live check showed a snake_case `max_output_tokens` honoured).
- On `/v1/chat/completions` with `upstream = vertex`, Google settings in a
  top-level `google` object or a literal `extra_body.google` object are limited
  to `thinking_config`; both at once, `cached_content`, and any other
  `extra_body` member are refused. A top-level `cached_content` or
  `candidate_count` is refused too (`400`, fixed text), since whether Vertex
  reads either there is unverified. A custom upstream is unaffected.
- `GatewayCore::evaluate_authenticated` takes the validated `anthropic-beta`
  list, `AnthropicProvider::forward_stream` takes it too, `ParsedRequest` gains
  `anthropic_beta` and `external_media`, and `ProviderError` and `Outcome`
  gain `Forbidden`. The
  crate is not published, so this only matters to a fork.

- Streams: the client receives only `data:` and `event:` lines from the
  provider, re-terminated with LF; provider comments, `id:` and `retry:` lines
  are dropped (Tollgate
  sends its own `:` keepalive, at most every 15 seconds, when it drops a
  provider's). An event name outside the protocol's known set ends the
  client's stream; on `/v1/chat/completions` any event name does, as neither
  OpenAI nor Vertex sends one. The `stream settled` log line gains
  `client_ended`.
- The stream meters' line splitting is linear in the bytes received however
  they are chunked (it rescanned the held line on every chunk), and the Anthropic meter now
  discards the rest of an over-long line, as the OpenAI meter did.
- Provider refusals are classified by fault on every route:
  - `400`, `413` and `422` keep their status, with `bad_request`;
  - `429` stays `429`, with `upstream_rate_limited`;
  - `401`, `403`, `404` and every other non-2xx become `502` with
    `upstream_error`. The streaming routes used to pass the provider's status
    through, so a rotated provider key showed clients a `401` that looked like
    their own key had failed.
  - On `/v1/{provider}/{path}`, a provider error that used to come back as
    `{"response": {"error": ..}, "tollgate": {..}}` with the provider's status is
    now, for example, a `400` with `{"error": "the provider rejected this
    request; ...", "status": 400}` and `x-tollgate-reason: bad_request`.
  - These responses carry no `x-tollgate-cost` or `x-tollgate-overhead-us`; the
    settlement and ledger row are unchanged.
- With OTLP set, one span is exported per authenticated request on `/v1` and
  `/console/*` (the per-request span was previously at DEBUG and filtered out).
- `tollgate_requests_total` gains the `key_store_error` decision. It is not
  exposed by `tollgate demo`.
- `unauthenticated` now also counts unknown paths, wrong methods and
  `/v1/messages/` sub-paths refused for their key, and no longer counts a store
  failure.
- API-key lookups run on their own pool, a quarter of
  `TOLLGATE_DATABASE__MAX_CONNECTIONS` (at most 4). The total is unchanged, so
  the shared pool is smaller: the default 10 becomes 8 shared and 2 for lookups.
  `serve` refuses a value below 4 (admin commands do not).
- `TOLLGATE_DATABASE__ACQUIRE_TIMEOUT` is also the lookup connections'
  server-side `statement_timeout`, and the gate answers `503` at most 250 ms
  after it. `serve` refuses a value outside 1 ms to 2147483647 ms.
- `serve` refuses to start if the lookup connections do not report that
  `statement_timeout`, which happens when a connection pooler drops startup
  options. Connect directly, or pass startup options through.
- `/v1/messages/` sub-paths (`count_tokens`, `batches`) answered `404` to
  anyone; they now need a key like every `/v1` path, and read `x-api-key` like
  `/v1/messages`, so an Anthropic SDK with a valid key still gets the `404`.
- Every `/console/*` refusal from `serve` carries `x-tollgate-reason` (the
  `tollgate demo` console is unchanged): `unauthenticated` on
  the `401`, `backend_error` on every `503` (including the request timeout's,
  which now has a JSON body), `bad_request` on a `404` or `405`.
- The console page reports "Gateway temporarily unavailable." on any refusal
  other than `401`, rather than showing an empty dashboard.
- Store failures are logged at most once a minute, with a count of the ones
  skipped, instead of once per request.
- `KeyStore::lookup` returns `Result<Option<KeyRecord>, KeyStoreError>` and
  `GatewayCore::authenticate` returns `Result<String, AuthError>`. The crate is
  not published, so this only matters to a fork.
- The Anthropic adapter's buffered call refuses any path other than `messages`
  and always targets `/v1/messages`.
- When native Vertex or the OpenAI-compatible Vertex upstream is enabled,
  `serve` refuses at startup, before the database is touched, a
  `TOLLGATE_PROVIDERS__VERTEX__PROJECT` and `__LOCATION` that do not form a
  valid URL. Such a deployment used to start and then fail every Vertex
  request.
- The dev compose stack publishes on new loopback ports: Postgres on
  `127.0.0.1:23432` (was 5432), Valkey on `127.0.0.1:23379` (was 6379) and the
  `app` profile's gateway on `127.0.0.1:23080` (was 8080), so it no longer
  collides with services already on the usual ports. Each can be moved with
  `TOLLGATE_DEV_PG_PORT`, `TOLLGATE_DEV_VALKEY_PORT` or
  `TOLLGATE_DEV_HTTP_PORT`. A local `.env` copied from an earlier
  `.env.example` still points at 5432 and 6379 and needs its
  `TOLLGATE_DATABASE__URL` and `TOLLGATE_REDIS__URL` updating. A host command
  (`serve`, `admin ...`) run without `.env` exported takes the URLs, unless
  already set in the environment, from a `--config` file or `tollgate.toml` if
  one sets them, and otherwise from the built-in `127.0.0.1:5432` and
  `127.0.0.1:6379`, so export it first with `set -a; source .env; set +a`.
  Ports inside the stack, the production Terraform and the built-in defaults
  (including the `0.0.0.0:8080` bind) are unchanged.
- The development examples bind or publish only on the host's loopback
  address: `.env.example` sets `TOLLGATE_HTTP__BIND=127.0.0.1:8080` (was
  `0.0.0.0:8080`) and the `docker run` example in DEVELOPMENT.md publishes on
  `127.0.0.1:8080`. To reach a gateway from another machine, set
  `TOLLGATE_HTTP__BIND` or the published address explicitly. A `.env` copied
  from an earlier `.env.example` keeps `0.0.0.0:8080` until you change it.

## v0.3.0

Streams charged what they measured, Vertex locations that resolve, and budgets
that are enforced as set or reported when they cannot be.

Upgrading requires migration 0011, which can refuse to run and starts enforcing
per-key budgets that were previously ignored. Read the upgrade note under Fixed
first.

### Added

- `admin budget set --allow-unpriced`, to set a model's cap before its price.
- The `tollgate_unmatchable_budgets` gauge on `/metrics` (not exposed by
  `tollgate demo`), counting budgets that cannot match some or all of their
  requests.
- The compose file can run Tollgate itself: `docker compose -f
  compose/docker-compose.yaml --profile app up -d --build`. The service is behind
  the `app` profile, so a plain `up -d` still starts only Postgres and Valkey and
  nothing crash-loops before `.env` exists. It publishes on `127.0.0.1:8080`, like
  the dependencies.
- `TOLLGATE_DATABASE__AUTO_MIGRATE` (default off, dev only): `serve` applies
  pending migrations at boot, after all config checks (billing, pepper, the
  OpenAI-compatible upstream, the Vertex project and location, admission mode,
  Redis URL), so a mistake in any of those stops the process before it touches
  the schema. Migrations do run before the Redis connection, the schema and
  budget checks and binding the port, and against whatever database URL is
  configured. The compose `app` profile sets it.
  Production should keep running `admin migrate` explicitly.
- `TOLLGATE_DEMO_BIND_ALL`: `tollgate demo` honours the IP in
  `TOLLGATE_HTTP__BIND` instead of forcing loopback, which a container needs. It
  prints a warning banner whenever the demo is not on loopback. The bind address
  defaults to `0.0.0.0:8080`, so the flag on its own listens on every interface.
- `scripts/demo.sh` runs the demo in Docker when cargo is missing or
  `USE_DOCKER=1`, publishing on `127.0.0.1` only.

### Changed

- When a `/v1/chat/completions` stream reports usage more than once, it is
  charged the dearest of its reports, each costed whole, rather than the last.
  A stream whose prompt or output count falls from one report to the next is
  treated as self-contradictory and charged the reservation.
- Every stream settled by the relay logs a `stream settled` line with how it
  ended (`done`, `eof`, `client_gone`, `slow_client`, `idle_or_max`,
  `upstream_error`, `drain_expired`, `drain_aborted`), whether the finish, usage
  and end marker were seen, and the decision: at `debug` for a stream that was
  measured, ended at the provider's end marker and was not drained, `info`
  otherwise. Client disconnects were previously logged only at `debug`.
- When Vertex is in use, `serve` refuses a location that is not lowercase
  letters, digits and hyphens, and a project that is neither a project number
  nor a project ID, before connecting to anything. Both are built into the URL,
  and the location into the hostname, of requests that carry Tollgate's Google
  access token. Native Vertex with an empty project or location is now refused
  at boot too, instead of failing on the first request.
- OpenTelemetry moves to 0.33 (`tracing-opentelemetry` 0.34). A
  `TOLLGATE_TELEMETRY__OTLP_ENDPOINT` without a scheme, such as `collector:4317`,
  is rewritten to `https://` by the new exporter, and this build has no TLS, so
  Tollgate now refuses any endpoint that is not `http://host:port` or
  `unix:///path`, with a message saying what to set. The message names only the
  scheme of the refused value, never the value itself, since an endpoint can
  carry credentials or a token. An empty value now disables
  export; before, it fell back to the `OTEL_EXPORTER_OTLP_*` variables and then
  `http://localhost:4317`. Transient export failures are now retried (up to
  three times, with backoff).
- `serve` now validates the billing config, the API-key pepper, the
  OpenAI-compatible upstream settings, the Vertex project and location, the
  admission mode and the Redis URL before it connects to Postgres or Valkey, so
  a config mistake is reported as such rather than behind a connection error.

### Fixed

- A per-key budget set with its key id in any form the uuid parser accepts
  other than lowercase with hyphens (upper case, no hyphens, braces, a
  `urn:uuid:` prefix) was accepted
  and stored as typed, and never enforced: the key ran under the wider budgets
  only. Ids are now stored and loaded in canonical form, and migration 0011
  converts existing rows and adds a constraint so no other form can be stored.
  **Upgrade note:** budgets that were silently not enforced start enforcing,
  against the spend already recorded this period, as soon as an instance loads
  them: an instance already running at its next config reload after 0011 is
  applied, or at restart if `TOLLGATE_RELOAD__INTERVAL` is `0s`. An instance of
  this version cannot start until 0011 is applied. A key over its intended cap
  is refused straight away. To see which budgets this affects before migrating:
  `SELECT id, scope_id, period, limit_micros FROM budgets WHERE scope_type =
  'api_key' AND scope_id !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$';`.
  The migration refuses, listing the rows, if an id is not a UUID at all or two
  budgets name the same key and period in different forms; fix those and run it
  again. Two rows for the same scope and period that still reach the gateway are
  merged to the stricter one, with a warning.
- `admin budget set` refuses `provider:` and `model:` scopes that could never
  match: a provider this build does not have, or a model with no current price
  (`--allow-unpriced` stages a model's cap before its price). Every budget that
  cannot match some or all of its requests is logged at startup and when the set
  changes on reload, and counted by the new gauge. That includes a budgeted
  model also priced under a second name with no budget at least as hard of its
  own. A Vertex
  budget while `/v1/chat/completions` also reaches Vertex is logged but not
  counted, since no budget can clear it: those requests are scoped as `openai`. The `budget.set` audit row now records the scope as
  stored, with the typed form, `--allow-unpriced` and whether the model was
  priced (null for other scopes) in its metadata. A rejected key id is no longer echoed back.
- Streams on `/v1/chat/completions` that finished but whose client then
  disconnected or stopped reading are now charged their measured usage instead
  of their full reservation. The common case is a client that stops reading as
  soon as it sees `finish_reason`, before `data: [DONE]`: once the finish has
  arrived, Tollgate now keeps reading the upstream for up to 10 seconds after
  it notices the client has stopped, to receive the usage and `[DONE]`. An
  upstream error or timeout after the finish still charges the reservation.
- A stream on `/v1/chat/completions` is now measured only when the upstream
  sent a non-empty `finish_reason` with no output after it, a usage report in or
  after that chunk, and `data: [DONE]`. A connection that closed cleanly without
  them used to be treated as finished, which under-charged a stream cut
  mid-generation on an upstream that reports usage on every chunk. Some rows
  that read `allowed` before may now read `estimated`, and a custom upstream
  that never sends `finish_reason` or `[DONE]` is charged its reservation on
  every stream. Usage is assumed to be cumulative across a stream.
- Vertex requests for the `global`, `us` and `eu` locations now go to the hosts
  Google documents for them: `aiplatform.googleapis.com` for `global` and
  `aiplatform.{us,eu}.rep.googleapis.com` for the multi-regions, instead of a
  `{location}-aiplatform.googleapis.com` host Google does not list. The native
  adapter, the token count and the OpenAI-compatible endpoint all use the same
  host. Thanks to Florian Valéry for the `global` fix.

## v0.2.3

Telling the caller whose fault a refusal is, and leaving a trace of it.

### Fixed

- A failure of the pre-flight token count under `exact` admission is now reported
  as an upstream error (`502`, `upstream_error`) rather than a backend one
  (`503`, `backend_error`). The count is a round trip to the provider, so the old
  labelling sent an operator to look at Valkey and Postgres while the fault was
  upstream. Buffered and streaming paths agree.
- A count endpoint that REFUSES the request now surfaces as a `400`, not a `502`.
  Both count adapters discarded the HTTP status, so a body the provider rejected
  as malformed was reported as a provider outage, and SDKs retried it three times
  before surfacing what was really a client bug.
- Refusals made before forwarding now reach the ledger, at zero cost, on the
  streaming routes as well as the buffered one. Streaming previously recorded
  nothing for a refusal at all, so an hour of budget denials, unpriced models, or
  a provider's count endpoint being down read as an hour in which no requests
  arrived, and the ledger is the only place a refused request is visible. The
  decision words match the buffered path: `unpriced`, `rejected_budget`, `error`.
  A parse failure is still not recorded on either path, since the request never
  resolved to a model.
- **Provider calls use HTTP/2.** `reqwest` has been built without its default
  features since the first release, to make the TLS backend an explicit choice,
  and that quietly left `http2` out with it. Every outbound provider request in
  every release up to now was HTTP/1.1, so the busiest path in the product had
  no connection multiplexing.
- Vertex `:countTokens` is sent an allowlisted body rather than the caller's
  `generateContent` body unchanged. Verified against live Vertex: the endpoint
  rejects `safetySettings`, `labels`, `toolConfig` and `cachedContent` with a
  400, and an SDK-built body routinely carries `safetySettings`, so `exact`
  admission on Vertex refused every request. It accepts and counts `contents`,
  `systemInstruction`, `tools` and `generationConfig`, which is what is now sent.
- Structured-output requests on Vertex were going to be under-reserved. A
  `responseSchema` lives inside `generationConfig` and is counted as prompt
  material (live: 1 token bare, 51 with a small four-property schema attached),
  so the count has to include it. `system_instruction` in Google's snake-case
  spelling is now read as well as the camelCase form, for the same reason:
  missing it drops the system prompt from the reservation while the request
  still carries it.

### Changed

- **Outbound TLS now trusts the image's CA store rather than a bundle compiled
  into the binary.** This follows from moving to `reqwest` 0.13, whose rustls
  feature uses the platform verifier. Trust rotates when you rebase instead of
  needing a rebuild, and a private CA installed in the image is honoured, so a
  TLS-inspecting egress proxy works where it previously could not. The reverse
  is now also true: an image without CA certificates cannot reach any provider.
  The distroless runtime image ships them.
- **The minimum supported Rust version is 1.88**, up from 1.85. The old floor
  was holding the `redis` client five minor versions back, since 1.2.3 onward
  require 1.88, so every dependabot update to the client that talks to the
  budget store had to be rejected. The client itself is unchanged in this
  release; the bump is what makes updating it possible.
- **A panic fails its request instead of the process.** The release profile no
  longer sets `panic = "abort"`, and a catch-panic layer turns a panic into a
  `500` for the request that caused it. Previously a panic anywhere, including
  inside a dependency and on one request for one key, took the whole gateway
  down. Symbols are kept (`strip = "debuginfo"`) so an abort is diagnosable.
- **The dev compose file binds Postgres and Valkey to loopback.** They were
  published on every interface, which on a laptop on an untrusted network is an
  open database and an open unauthenticated Valkey. If you were reaching either
  from another host, that stops working on purpose.
- **Cloud Build no longer pushes a `:latest` tag.** A mutable tag makes a deploy
  irreproducible. A Cloud Deploy target referencing `:latest` needs repointing
  at the immutable tag.
- **`valkey_shard_count` now refuses any value but 1**, and the Terraform
  provider list no longer requires `google-beta`, which nothing used. An
  existing tfvars setting more than one shard will fail `plan`: budget counter
  keys are not hash-tagged, so a multi-shard Valkey refuses the reserve script
  with `CROSSSLOT` rather than scaling anything.
- The `redis` client is built without its default features, keeping only what
  the Lua reserve and settle paths need.
- `hmac` and `sha2` move to the 0.12/0.10 generation, which is the one `sqlx`
  already pulls in for SCRAM. That removes five duplicate crates and leaves one
  SHA-256 implementation in the binary. Key hashing is unchanged: still
  HMAC-SHA256 under the pepper, so no issued key is affected.

### Added

- **The audit trail is written.** `audit_log` has existed since migration 0002
  with append-only triggers, and nothing wrote to it, so key issuance,
  revocation, budget changes and price changes left no record beyond their
  effect. All four now append a row. The principal is the OS user and host the
  command ran as: enough to correlate a change with a shell history, not a claim
  that anyone was authenticated, and `SECURITY.md` says so rather than implying
  otherwise. No secret is recorded.
- **`/metrics` reports something.** `serve` previously exposed `tollgate_up`
  alone, so anyone who built a dashboard found nothing to put on it. It now
  exports
  `tollgate_requests_total` by decision, `tollgate_cost_micros_total`, and
  `tollgate_budget_limit_micros` per configured budget. A scrape reads process
  memory only: exporting spend would put the observability path on the same
  Postgres and Valkey that fail during the incident you are trying to see.
- CI runs the Valkey enforcement battery against a real server. Those tests cover
  the Lua that actually reserves and settles budgets, and until now were run only
  by hand, so nothing stopped the enforcement path regressing between releases.
  They stay `#[ignore]`d, so a developer without a server is not blocked.
- The advisory job runs on a weekly schedule and denies warning-class findings
  (unmaintained, unsound, yanked). `.cargo/audit.toml` mirrors those settings so
  a local `cargo audit` gives the same answer CI gives.
- **A Terraform module applied as shipped now has a way to enable a provider.**
  Every provider defaults to disabled, so a first `apply` produced a gateway
  that served health, metrics and the console and refused every proxied request.
  The new `provider_env` map sets `TOLLGATE_*` variables on the Cloud Run
  container, and refuses any secret-shaped name, because values passed that way
  are stored in Terraform state in plaintext.

## v0.2.2

Long-context pricing, and a budget counter that survives losing its cache.

There is no v0.2.1. The work was cut as one release rather than shipped in
pieces.

Upgrading from v0.2.0 requires migration 0010.

### Added

- **Long-context tiering, per model.** Several current models bill the whole
  request at a higher rate once the prompt crosses a size threshold, commonly 2x
  on input and 1.5x on output above 200k tokens. A price is one rate per class
  and cannot express that, so before this release every long request on such a
  model was under-charged by the tier multiple. Migration 0010 puts the threshold
  and separate input and output multiples on the price row, resolved field by
  field against a deployment default. Set them with `admin price set
  --long-context-threshold --long-context-input-permille
  --long-context-output-permille`. Off until set, because a model may not tier at
  all and defaulting to an uplift would invent a charge.
- `admin price set` prints the tier the model will actually run with, marking
  fields inherited from the deployment default.
- A soft budget now logs a WARN when it is exceeded, so `--hard-stop false`
  produces a cap that reports rather than one that is silently inert.

### Fixed

- **A lost Valkey counter no longer resets a budget.** The reserve script used
  `INCRBY`, which recreates a missing key at the reserve amount, so a flush, a
  failover to a cold replica, or an eviction silently restarted every budget's
  period until someone restarted the gateway. Reserve now refuses on an absent
  counter, rebuilds it from the ledger, and retries once; if the ledger cannot be
  reached the request is refused rather than admitted unenforced. Settle skips a
  counter that vanished instead of resurrecting it holding one request's delta.
- **`--hard-stop` could not be set to false.** A bare `bool` in the CLI derive is
  a presence flag, so `--hard-stop false` was an error and absence gave true.
  Soft budgets existed in the schema and in the enforcement path and could not be
  created.
- A reservation on an upstream whose cache convention is unverified now sizes the
  prompt at double, matching what the billing already assumes there. Without it,
  such a request could settle at the long-context multiple against a reservation
  taken at 1x.
- A deployment-wide long-context multiple above 1.0x with a threshold of 0 is
  refused at boot. It re-rated nothing and suppressed the under-charge warning
  too, so it looked configured and did neither.
- `admin price set --long-context-threshold 0`, the documented per-model disable,
  was refused on any model that had ever been given a multiple.

### Changed

- `--hard-stop` now takes a value. A script passing it as a bare flag will break;
  pass `--hard-stop true` or drop it, since budgets are hard by default.
- `x-tollgate-reason` now uses one vocabulary on every route. The native
  Anthropic path used to emit the SDK's error kind, so a budget refusal on
  `/v1/messages` reported `permission_error` while the same refusal on
  `/v1/chat/completions` reported `budget_exceeded`, and an alert keyed on the
  latter missed every Claude refusal. The response body is unchanged: it still
  carries Anthropic's vocabulary so SDK exception classes resolve.
- A price book loads whole or not at all. One model resolving to an invalid tier
  is fatal at boot, and on a reload keeps the previous book rather than swapping
  in a partial one.
- The Cloud Run request timeout in the Terraform module goes from 60s to 960s. It
  predated streaming, so every stream was being killed by the platform at one
  minute and charged its full reservation. The Valkey instance now sets
  `maxmemory-policy noeviction`.
- Every path that creates a budget counter now goes through one script, which
  refuses to overwrite a counter live traffic just created and stamps the
  creation with a random generation. A reservation records the generation it saw
  and a settlement declines if it has moved, so a settlement in flight across a
  cache loss cannot subtract a reservation the rebuilt counter never held.
- A prompt above the long-context threshold on a model with no tier configured
  logs a possible under-charge on the streaming path as well as the buffered one.
- A price row whose own multiples are stranded against a zero threshold is warned
  about on every config reload.
- An Anthropic stream that reports an error before generating anything is charged
  its reserved prompt leg rather than its full worst-case reservation. Restricted
  to Anthropic, which has a pre-generation signal; on the OpenAI path a client
  that disconnects before the terminal usage chunk is indistinguishable from one
  that never started, so every abnormal end there still charges the reservation.

### Upgrading

Complete the rollout before relying on the counter repair. A v0.2.0 instance
still recreates a missing counter at the reserve amount and settles without
checking a generation, so during a mixed rollout the old behaviour is live on the
old instances. Restart once the rollout is finished.

### Documentation

A full pass for accuracy. The README no longer claims `exact` admission is a
strict cap without qualification, the routes and their accepted auth headers are
documented, the price example sets cache rates rather than silently falling back
to a 10x over-charge, and several statements that were never true have been
corrected or removed. `docs/OPERATIONS.md` gains the table-ownership step its
least-privilege recipe was missing, without which partition maintenance fails
silently and the ledger stops recording weeks later. `SECURITY.md` gains a threat
model.

## v0.2.0

Streaming, an OpenAI-compatible endpoint, a native Anthropic route, and
prompt-cache pricing. See the release notes for detail.

## v0.1.2

Metering corrections. Vertex thinking and tool-use tokens were dropped from the
output leg, and Anthropic cached requests were under-counted by roughly 99%. Both
were live under-charges.

## v0.1.1 and earlier

The budget-enforcement core, provider adapters, console, config hot-reload and
ledger retention. See the Git history.
