# Rules for idiomatic Vert.x Java libraries (v2, 2026-12-05)

Each library repository keeps an identical copy of this file (docs/VERTX_LIBRARY_RULES.md, referenced from AGENTS.md) and its own facts only in the library profile (§0) at the top of its AGENTS.md. If this file and a library's AGENTS.md disagree, the agent stops and asks the owner. Changes to this file go to the master copy first, then to every library unchanged. MUST = no exceptions without an owner decision recorded in the plan; SHOULD = deviation allowed with a recorded reason; MAY = optional. Written for any coding agent or human.

## 0. Library profile (per library, in AGENTS.md)

Purpose and reference behaviour; API package / impl package (io.github.emadalblueshi.vertx.<name> / ….impl); minimum Java (= Vert.x 5 minimum) and CI JDKs; codegen/docgen yes or no with reason; time and size conventions; applicable core principles; approved internal Vert.x APIs (type/method, the one impl class, reason); pinned test servers and external profile; clean soaks required before an RC; version and tag format (never changed once used); visibility and publishing; links to known issues and known workarounds.

## 1. Core principles (same wording and numbering everywhere)

Each library's plan has one section per principle: "Rn. rule text" / "In this library:" (concrete cases) / "Enforced by:" (tests). A case without "Enforced by" is a gap until tested. An inapplicable principle keeps its number: "Not applicable: <reason>".

- R1. Every future completes: on success, failure, timeout, close(), undeploy of the owning verticle, Vertx.close(), cancel and connection loss (incl. reconnect/drain); never pending forever, never completed twice; every wait the library itself starts is bounded by the library; waits on the network are bounded by the connection idle timeout, which the docs require in production; any exception is a recorded known issue.
- R2. Every failure tells the truth: not stored, stored or unknown, never confused; distinguishable without parsing a message; docs say how to resolve unknown; never "not stored" without proof; never a silently different result.
- R3. Every message follows its delivery guarantee (messaging libraries only): at-most-once never redelivers, at-least-once never loses an acknowledged message, only allowed and detectable duplicates.
- R4. Every resource is released: connections, streams, file handles, pooled buffers, timers, handlers and server-side state the library created (subscriptions, consumers, incomplete multipart uploads), on success, every failure path, cancel, close(), undeploy and Vertx.close().

## 2. Scope and API design

- Scope written down (in scope / non-goals) in AGENTS.md and the plan; every new public method or option justified against it, else ask the owner; fewer options with good defaults; never a vendor-SDK clone.
- Feel at home (MUST): official-looking Vert.x client; API shape checked against official clients' sources (core HttpClient, pg/sql client, mail, redis), comparison recorded with the decision.
- Futures only (io.vertx.core.Future); no callbacks, no CompletableFuture, no blocking public methods; pure sync computations (e.g. presigning) allowed and documented.
- Large data via ReadStream/WriteStream with real backpressure, never fully buffered; buffered conveniences have a documented size cap.
- Static create(...) factories; close() returns Future<Void>, idempotent, calls after close fail cleanly.
- Options: fluent setters, getters, copy constructor, defaults; with codegen @DataObject + @JsonGen(publicConverter = false), JsonObject constructor, toJson(); secrets incl. nested key material never in toJson()/toString().
- New capability = trailing @Nullable options overload; never change an existing signature after the first RC.
- Codegen (if used): every API interface @VertxGen (policy test), only codegen-legal types, Java-only conveniences @GenIgnore(PERMITTED_TYPE) next to a legal equivalent, @Nullable/@Fluent/@CacheReturn as official clients do.
- Protocol's own operation names; public types carry the library prefix, no clashes (policy test).
- One units convention per library.
- Exceptions extend VertxException; server errors may skip stack traces via fillInStackTrace; sync argument errors IllegalArgumentException/NullPointerException (IllegalStateException for a closed dependency, never a raw executor exception); async ops fail their future, never throw.
- Reject before any request what servers would silently ignore or misread.

## 3. Package layout and encapsulation

API package only public; everything else ….impl; module-info exports only the API (requires transitive io.vertx.core when exposed); impl classes package-private where possible, public ones on an owner-approved allowlist; no API signature mentions an impl type; all enforced by a policy test.

## 4. Vert.x runtime rules

- Capture the caller's context at call time; complete on it for event-loop, worker, virtual-thread and non-Vert.x callers; stream handlers too.
- Only context-bound futures on the public path (no context-less Promise.promise(), succeeded/failedFuture, Future.all/any/join); guard test scans src/main.
- Assemble a whole exchange in one task on the caller's context.
- Never block the event loop; heavy CPU via executeBlocking. No own threads, executors or static Vertx.
- Shutdown paths are equal: close(), undeploy of the creating verticle and Vertx.close() behave the same, incl. cleanup requests (aborts, unsubscribes); if cleanup needs requests after closing starts, the library owns those resources' lifecycle so Vert.x can't close them first; users never asked to compensate (e.g. "call close() in stop()").
- Late consumers still get the outcome: a stream that fails before its consumer attaches keeps the failure and delivers it once, on its context, to the next handler; a pipe/collect started after a failure or cancel fails instead of hanging; inherited Vert.x default methods returning Futures (pipeTo, collect, pipe().to) are overridden and bound to the caller's context, enforced by a policy guard and a binding check in the context harness.
- Bounded close: wait for cleanup at most a fixed documented grace, then close the transport; the timer must survive the creating context's close (e.g. Vertx.timer), proven by a test.
- No total-request timeout that cuts legitimate long operations; stalled peers caught by the connection idle timeout, documented with trade-offs; no default that cuts legitimate work.
- Internal APIs (io.vertx.core.internal) only owner-approved, confined to the fewest impl classes, listed in a guard test (fails on unused entries), re-verified with named tests on every Vert.x upgrade.
- No deprecated Vert.x/JDK APIs in src/main (enforced). Intentional cancels/resets never log (log-capture test).

## 5. Security, privacy and logging

- Log only via Vert.x/JUL logger, sparingly, operational warnings only; never payloads.
- Nothing produced (logs, messages, details, toString, toJson) contains credentials, tokens, authorization values, signatures, signed URLs or key material; redaction by value before truncation; log-capture test over every path with a positive control.
- Netty wire logging documented as never for production; warn once when on.
- Consumer privacy (MUST): no file, commit message, tag, release note, issue, PR, CI log or published artifact names or describes any application using the library or its business. Before every release, a report-only scan covers all files on all branches, commit messages, tags, release notes and assets, issues and PRs, PR refs and orphaned commits served by SHA, CI run metadata and logs, every published artifact (POM, sources, javadoc, snapshots). A history rewrite doesn't reach PR refs, forks, CI logs or published artifacts: list what only the owner, GitHub Support or nobody can remove before changing anything.

## 6. Testing

- Deterministic only (MUST): no timing dependence; control order explicitly (scripted streams, withheld replies, fixed socket buffers, signals); timeouts only a safety net; a test that can hang sets an idle timeout and asserts only order-independent facts; flaky test = bug fixed at root, never retried/re-run/disabled.
- Controls prove every fix (MUST): show the test that fails when the fix is removed or the choice reversed; a choice no test can tell apart is a coverage gap closed before release.
- No vacuous tests: prove the precondition before asserting absence (e.g. Vert.x writes the secret in clear); negative tests assert failure type and message.
- Context harness: every public method for all four caller kinds, success and failure, stream handlers, backpressure and shutdown paths.
- Real servers: pinned images (never latest), opt-in external profile from env vars (skipped when unset); server differences as overridable per-backend expectations, each proven by a swapped-expectations control run.
- One abstract suite per area, one subclass per backend. Transfers verified by digest. Test data generated at runtime.
- Netty leak detection paranoid in every run, zero reports, plus a control test that leaks on purpose.
- mvn clean verify green on every CI JDK plus the release-profile dry run before any commit.

## 7. Soak and release

- Soak: on-demand 8 h mixed verified workload covering every public operation, dedicated server, never in regular CI; quiescent checkpoints assert flat heap and direct memory, stable threads and file descriptors, zero leaked connections/requests, zero leftover server state in every bucket/stream used, zero leak reports; new operations join the workload, validated by a short run, before the gate run.
- The soak runs on the exact release commit; any code or dependency change after it requires a new soak.
- Feature freeze once scope is complete: until 1.0.0 only bug fixes, dependency fixes, docs corrections; exceptions are recorded owner decisions shipped in a new RC; only blockers (breaking R1–R4) hold a release.
- Release sequence: 1) release commit sets the version (nothing under src changes); 2) 8-hour soak of that commit; 3) merge into the default branch keeping commits (merge commit or fast-forward, never squash); 4) backend workflows and the release dry run (signs with the real key, uploads nothing, verifies every signature) green on the default branch; 5) tag v<version> on the soaked commit, push only that tag, CI fails unless the tag matches the pom version; 6) inspect the Central Portal deployment (artifacts, signatures, checksums, POM URLs), then publish manually (immutable); 7) GitHub release from the tag (pre-release for an RC), GitHub releases are the release notes, no CHANGELOG; 8) default branch back to the next -SNAPSHOT.
- Gates before an RC: scope complete; R1–R4 sections with no open gaps; docs complete; leak detection clean; all backend suites green; required clean soak(s) on the release commit; privacy scan clean; one independent review pass.
- Gates before 1.0.0: verified against the real production service; Kubernetes staging period with no API change. After 1.0.0: japicmp or revapi API compatibility check in CI.

## 8. Dependencies, upstream bugs and workarounds

- Pinned latest stable versions; no deprecated tools, actions or plugins anywhere (a deprecation warning is fixed, not tolerated); snapshots only for testing upstream fixes, never in a release.
- Upgrade checklist (every Vert.x/Netty bump): re-verify internal APIs with their named tests, full build on all JDKs with paranoid leak detection, all backend suites, short soak (full soak before an RC), revisit known issues and workarounds.
- No workarounds at all (MUST), fixes at the root: library uses an upstream API wrongly → fix the library; correct fix is the upstream's public documented API used as intended → root fix, explained as intended usage; only internal APIs, Netty-channel access or tricks could get around an upstream bug → stop, report upstream, document a known issue, owner decides between waiting and shipping with it documented. Owning a resource's lifecycle through an approved internal API, as the upstream itself does, is design, recorded as an owner decision.
- Upstream bugs: minimal standalone reproducer depending only on the upstream library (outside the repo); check the upstream's current branches and snapshots; library-neutral report (version, context, steps, expected, actual, analysis, suggested fix) reviewed by the owner; the owner files it; the plan's Known issues records the link, snapshot status, user-facing mitigation and removal condition.

## 9. Documentation

- README: purpose, requirements, dependency snippet, compiling quick start, manual link, compatibility statement, "Running in Kubernetes" (memory sizing from measured numbers, connection/pool sizing, graceful shutdown and what each shutdown path does to in-flight work, idle-timeout guidance, readiness vs liveness, monitoring hooks).
- The manual covers every public operation with compiling examples that consume or cancel every stream they open.
- Docs never promise what the code doesn't do; every caller-facing rule backed by a test or recorded server behaviour; known issues stated where callers hit them.
- No commit hashes in docs, javadoc or comments: commits by subject, releases by tag.

## 10. Working process

- One step at a time: design → diff → mvn clean verify on all CI JDKs + release dry run → owner reviews and commits; the agent never commits, pushes or files anything upstream.
- Feature work on a branch off the default branch; the default branch moves only at release (fast-forward).
- Every decision recorded in the plan as "owner decision (date)" with library-focused reasons; AGENTS.md mirrors the plan's scope and release lines.
- Working tree receives only the approved diff; scratch, downloads, logs and reproducers stay outside; no third-party source copied in; git status checked before reporting.
- After idle or compaction, re-verify the base against HEAD.
- Ask the owner before adding a dependency, using an unlisted internal API, changing the public API, adding anything outside scope, or anything that could be a workaround.
- Reports state facts only after checking them (e.g. through the API), never assumptions.

## 11. Agent neutrality

AGENTS.md is the only instructions file. No file, folder, doc, comment or file name is specific to, or names, a particular coding agent; any found is reported to the owner.
