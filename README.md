# qits-eventstream-javalib

The platform's **event bus client**, published as the `qits-eventstream` jar. A service that carries
this jar can announce that something happened, and can be told when something happened elsewhere.
The far end is
[qits-events](https://github.com/QuicklyIterateTheSoftware/qits-events-platform-service), which stores the log and
broadcasts the stream; everything here is the client half of that.

**It enables event STREAMING. It does not do event sourcing.** There is no event store here, no
aggregate, no replay, and the one table it owns is a retry queue that is *empty* when things are
working. The module was called `eventsourcing` for its first four commits, inside qits-ci, and the
name is the only thing about it that changed on the way out. The superproject's
`eventsourcing-plan.md` and `event-causation-plan.md` — where the design is argued — still carry the
old spelling, because they are documents that were written rather than code that runs.

    <dependency>
        <groupId>eu.wohlben.qits</groupId>
        <artifactId>qits-eventstream</artifactId>
        <version>1.0.0-SNAPSHOT</version>
    </dependency>

Quarkus, JDK 25. A consumer needs no other wiring: the jar carries its own beans index, its own
config defaults and its own database. It is a **Quarkus extension** (qits-1770): Quarkus resolves
its build half, `eu.wohlben.qits:qits-eventstream-deployment`, from the jar's own descriptor, so a
consumer never names that artifact — it only has to be reachable in the same Maven repository.

## The whole public surface

Seventeen types, plus `EventSelectionException`. Everything else in here is how they are kept.

| | |
|---|---|
| `QitsEvent` | something that happened. Implement it on a record. |
| `QitsEventBus` | `publish(event)` / `publish(event, parentEventId)`. Inject it. |
| `QitsEventListener<E>` | consume one event type. Implement it on a bean. |
| `QitsRawEventListener` | consume frames for names chosen at runtime. |
| `QitsDurableEventListener` | consume **exactly once**, catching up on what the stream missed. |
| `CausationScope` | the ambient cause, for carrying an edge across a thread. |
| `CausationHeader` | the same cause on the wire — `X-Qits-Causation-Id`, for carrying an edge across a service. |
| `CausedRow` | the same cause in a table: an entity whose rows record the event they were written because of. |
| `CausationStamp` | the JPA entity listener that fills a `CausedRow` at persist. |
| `@Uncaused` | the written opt-out, read by the qits-arch-rules suite and by nobody at runtime. |
| `CatchupSweeper` | explicitly catch up or rebuild one durable projection by its consumer id. |
| `CatchupResult` | whether that named catch-up reached the log head, or why it did not. |
| `EventSelection` | which events of one name a consumer wants, by conditions on the payload. |
| `EventSelectionEvaluator` | whether an event matches a selection. |
| `EventSelectionGrammar` | the compact text form of a selection, as a CLI takes it. |
| `EventStreamBearer` | who the service is to qits-events. Shipped over its own `quarkus.oidc-client.qits`; declare a bean of it only to take the token from somewhere else. |
| `PublishObserver` | told about every publish, before the enabled check. A test seam: the contracts kit's `PublishedEvents` implements it, and production has no bean of it. |

Two `@Provider` filters, `CausationClientFilter` and `CausationServerFilter`, apply the header
automatically; nobody names them, so they are not in the table.

### Publishing

```java
public record BuildSuccessful(String repoId, String runId, Instant finishedAt) implements QitsEvent {
  // The interface's four methods are excluded from the payload, so the record's own components are
  // the whole wire body. An event may hold its eventId as an ordinary component; the mix-in hides
  // the accessor, and identity travels in the envelope. A component called `name` or `signature`
  // would override the interface's and rename the event on the wire, so the build refuses one.
}

@Inject QitsEventBus bus;

bus.publish(new BuildSuccessful(repoId, runId, finishedAt));
```

`publish` **never throws and never blocks for long**. It attempts the idempotent
`PUT /events/api/events/{id}` inline, and if that does not land within
`qits.eventstream.publish-timeout` (5s) the event goes to the outbox and a scheduled sweeper owns
delivery from there. A caller therefore never sees a delivery failure and never has to decide what
to do about one — which is what lets a publish sit in the middle of a business transition without
becoming a way for that transition to fail.

"Not long" survives an edge switchover too (qits-428): the inline attempt rides one out — refused
or reset connections, a `503 Retry-After` — for `qits.eventstream.publish-retry-budget` (5s) and
no longer, then hands the event to the outbox, which is the durable path and retries under the full
30-second budget. So the inline call is bounded by that budget plus one attempt's own deadline.

### Consuming

```java
@ApplicationScoped
public class BuildSuccessfulListener implements QitsEventListener<BuildSuccessful> {

  @Override public Class<BuildSuccessful> eventType() { return BuildSuccessful.class; }

  @Override public void onEvent(BuildSuccessful event) { ... }
}
```

That is the whole registration. No channel name, no annotation, no configuration. The subscriber
collects every listener bean at startup, subscribes to the union of their event names, and dials
qits-events' `/events/stream` on `StartupEvent`. **An application with no listener beans never dials
at all** — there is nothing to subscribe to.

**Delivery is at-most-once and the stream is live-only.** A listener is not a queue consumer: it
sees what is broadcast while it is connected, and events that occurred during a disconnect are not
replayed. So a listener may do anything that tolerates being skipped, and nothing that must happen
exactly once — for that, see *Consuming durably* below.

`onEvent` runs on a worker thread, **one frame at a time and in stream order, per listener**: each
listener has a lane of its own, and its next frame is delivered only once it has returned from the
one before, so a listener never sees two calls at once and never sees a later event first
(qits-2843). Different listeners run independently of one another. A throw is logged and swallowed
rather than taking the socket down, and costs that frame only — the frames behind it on that
listener's lane are still delivered.

The price of that order is that **a slow listener holds back its own stream**: a frame that blocks
for seconds delays that listener's next frame by seconds, and one that never returns stops that
listener's live delivery for good. Every other listener in the process carries on. Anything slow
still belongs on the listener's own executor — see *Causation* below for what that costs and how to
pay it — and what a hand-off gives up is exactly the order: two events handed to a pool may run in
either order again.

Because lanes are independent, **two listeners are not ordered against each other**: on one frame,
neither may assume the other has already seen it.

### Consuming frames instead of types

`QitsRawEventListener` names a `Set<String>` of event *names* at runtime and receives the
`EventFrame` itself. **Reach for it only when the interest is genuinely unknowable at startup** — a
trigger engine whose selections live in files inside other repositories, an audit sink. A raw
listener that could have named its event type is a typed listener with extra steps.

The subscribe frame is the **union** of every typed listener's signature and every raw listener's
current set, sorted. The literal `"*"` (`QitsRawEventListener.ALL`) anywhere in that union collapses
the whole frame to `["*"]`: once one consumer wants everything, narrowing the wire buys nothing, and
the surplus frames are dropped in dispatch at no cost to anyone else.

`signatures()` is asked per subscribe **and per frame**, which is what makes the set dynamic. One
edge follows from that and is worth knowing: a *widened* set takes effect for dispatch immediately
but reaches qits-events only at the next reconnect, since the subscription lives on the connection
and nothing re-dials on a listener changing its mind. **A listener whose interest can grow should
return `Set.of(ALL)` once and filter for itself.**

Dispatch order is **typed first, raw second**, and it is a contract rather than an accident. Both
run for a frame both want, each listener gets it once, and containment is symmetric: a throw out of
`onFrame`, or out of `signatures()`, costs that listener and nobody else. Live, the order is the
order each frame's deliveries are queued in: every listener runs on its own lane, so a typed
listener still busy with an earlier frame can see this one after a raw listener has.

### Consuming durably

When missing an event would be a defect rather than a nuisance — a build that never triggers a
deployment, a release nobody rolls out — implement `QitsDurableEventListener` instead:

```java
@ApplicationScoped
public class BuildSuccessfulSubscriber implements QitsDurableEventListener {

  @Override public String consumerId() { return "deployments.build-successful"; }

  @Override public Set<String> signatures() { return Set.of("BuildSuccessful"); }

  @Override public boolean selects(EventFrame frame) { ... }   // optional; default is everything

  @Override public void onFrame(EventFrame frame) { ... }
}
```

**The guarantee is exactly-once *effect* per (listener, event id).** Every arrival — a live frame and
a row read back from the log — goes through one funnel: in a single transaction the library claims
the event in `consumed_event` and then calls `onFrame`. A second arrival finds the claim and is
dropped. A handler that throws rolls its claim back with it, so the event stays owed and is offered
again; the handler's own database writes join that transaction, so the effect and the claim commit
together.

**A catch-up sweep pages the log forward** from a per-listener watermark, every
`qits.eventstream.catchup-interval` and once at startup — which is the cutover case. That is what
makes a restart, a redeploy or a dropped connection a delay instead of a hole.

The sweep pages in the order qits-events **stored** rows (`order=stored`), resuming after the id of
the last row it read — never by the publisher's `occurredAt` (qits-3633). An outbox that could not
deliver stores its row minutes later with the original instant; paged by `occurredAt` that row
landed behind a watermark already past it, and four verdicts were lost that way on 2026-12-09. This
needs a qits-events that answers `order=stored`; an older one answers `400` and the sweep waits.

Four things follow, and each of them has bitten somebody:

- **`consumerId()` is storage.** It keys both tables, so it must survive class renames — which is why
  it is a string you choose. Changing it makes a brand-new consumer; reusing one makes a listener
  inherit another's history.
- **A new consumer starts at the head of the log**, not at the epoch. `replayFromEpoch()` is the
  opt-in for a consumer whose point is the whole history.
- **Only selected events are stored.** The watermark is what makes that safe: catch-up re-reads only
  what is above it, so widening a predicate later cannot resurrect ancient history. Claims below the
  watermark are pruned.
- **Ordering is yours.** Live frames reach each listener in stream order, and a sweep pages the log in log order,
  but the two channels are not ordered against each other: catch-up delivers late and out of stream
  order relative to live frames, and the library does not reorder. A handler whose effect is last-writer-wins must check the tip before
  acting — deploy only if this build is still the newest green one for its repository and branch.

#### The stall watchdog, and saying so out loud

**A sweep that stops coming back used to stop the module forever.** On 2026-09-08 a self-deploying
service left its `eventstream-catchup-startup` thread parked in a PostgreSQL socket read — a
half-open connection from the blue-green cutover overlap, with no JDBC socket timeout to end it.
`catchUp()` was `synchronized` and the scheduled tick runs `SKIP`, so that one thread held the
monitor for six hours: nothing was consumed, every release of the window silently failed to deploy,
and every health check stayed green. Only a restart healed it.

The sweeps are still serialized — two of them paging one watermark was never wanted — but on a lock
rather than a monitor, and **a tick that finds the lock held looks at the holder instead of queueing
behind it**. Past `qits.eventstream.sweep-stall-budget` it logs an ERROR naming the sweep, its
thread and how long it has held, then interrupts that thread. On a *virtual* thread that is a real
cure: measured on Temurin 25.0.4.1, a blocking socket read unblocks in 1ms with
`java.net.SocketException: Closed by interrupt`. On a *platform* thread it is not, which is why the
ERROR and the check below are the other half rather than a nicety. Nothing is left half-done by a
kill: the watermark only ever moves on a whole page, so the interrupted sweep's events are simply
still owed and the next sweep offers them again.

**`eventstream-catchup` is a `@Readiness` check this jar ships**, and DOWN means one of two things:
a sweep has held the lock past its budget, or no sweep has completed within the staleness horizon
(three catch-up intervals, never less than the stall budget). A sweep merely *running* is UP — a
consumer draining a day of backlog is alive by definition — and so is an application with the module
dark or with no durable listener at all, because a library must never make a consumer red over a
feature it does not use. With nothing completed yet the horizon runs from process start, which is
the boot grace: a service starting into a real backlog is UP until it has had a whole horizon to
finish its first sweep.

A consumer with `quarkus-smallrye-health` gets the check for free — no registration, it is discovered
from this jar's index — and a consumer without it gets an inert bean ArC removes. It is `@Readiness`
and deliberately not `@Liveness`: readiness takes the instance out of rotation, which is the honest
statement ("this process is not consuming"), while liveness asks for a restart, and a library that
shipped one would be a library that can restart its consumers' processes. The in-process cure is the
interrupt; a consumer that wants a restart on top of it wires this fact into its own liveness check.
The complementary real fix — a JDBC `socketTimeout` on the datasource — is not in this jar.

#### Rebuilding a projection at startup

An ordinary durable consumer retains its watermark and handled-event claims across restarts. That is
the right answer for an effect that must happen once, but it cannot rebuild a projection whose own
database was cleared: retained claims would make qits-eventstream skip the historic events that the
empty projection needs.

A listener whose purpose is a replayable projection returns `true` from `replayFromEpoch()`. Its
first ordinary sweep writes the epoch watermark **and pages to the current log head in that same
call**; it does not wait for the next `catchup-interval`. An application that must gate readiness on
that fact may inject `CatchupSweeper` and call:

```java
CatchupResult result = catchup.rebuildFromEpoch("platform-edge.deployment-active");
if (result.reachedLogHead()) {
  // the projection has processed the complete log snapshot; make routes visible
}
```

`rebuildFromEpoch` is allowed only for a listener that opted into `replayFromEpoch()`. It clears
that consumer's `consumer_watermark` and `consumed_event` claims together, writes the epoch, and
replays to a page explicitly marked final by qits-events. It also pauses live durable delivery while
the reset and replay run, so no stream callback can claim a row between them. It intentionally
re-invokes handlers: reset the projection's own store first, or make its handler an idempotent
replacement.

For a retained projection, `catchUp("consumer-id")` returns the same `CatchupResult` without
clearing state. `REACHED_HEAD` is the only success status; `UNAVAILABLE`, `FAILED` and `INCOMPLETE`
must keep a bootstrap gate closed. The existing count-returning `catchUp()` remains the scheduled
all-listener API for callers that do not need a readiness certificate.

### Causation

The envelope carries a nullable `parentId` — the event that caused this one — and `publish` is the
only place it is resolved. **The precedence rule, whole: an explicit non-null argument wins; a null
or absent one falls back to `CausationScope.current()`; outside any scope the event is a root.** So
`publish(e)` *is* `publish(e, null)`.

The dispatcher runs every listener for a frame inside one `CausationScope` of that frame's id, so a
listener that publishes *on the dispatch thread* records the edge with nobody passing an argument. A
hand-off to your own executor leaves that scope behind — a plain `ThreadLocal` does not follow work,
deliberately — so carry it:

```java
UUID cause = CausationScope.current();                     // on the dispatch thread
executor.submit(() -> CausationScope.with(cause, () -> bus.publish(followUp)));
```

or pass it: `bus.publish(followUp, cause)`. What is not an option is doing neither and believing the
chain was recorded: **a dropped parent is a root event, and that loss cannot be backfilled from
anything.**

`CausationScope.with(null, …)` is the deliberate detach — a statement about a region, as against
`publish(e, null)`, which only means "I have no argument to pass". The asymmetry is settled.

#### Across a service boundary

A chain does not end at a REST call. Two `@Provider` filters carry the scope over HTTP as the
`X-Qits-Causation-Id` header (`CausationHeader.NAME`), and a consumer registers nothing:

- `CausationClientFilter` — every REST-client request sent inside a scope carries the header. A
  header the caller set itself wins, mirroring `publish(event, parentEventId)`.
- `CausationServerFilter` — a request carrying the header runs its resource method inside
  `CausationScope` of that id, and the worker thread is left as it was found. Absent and malformed
  read as "no cause"; causation is advisory and never fails a request.

So event 1 in service A triggering a REST call whose handler in service B publishes event 2 records
`1 → 2` with neither service passing anything. The header name sits in the gateway's reserved
`X-Qits-*` namespace, so an outside caller cannot forge a cause: qits-gateway strips the prefix at
the edge, and service-to-service traffic never passes the gateway.

The filters need the REST server or client to exist — a consumer without them never instantiates
either — and they ride the request thread. A blocking resource method (the platform's shape) sees
the scope; an async method whose continuation migrates threads inherits the executor caveat above.
A caller building requests by hand stamps the header itself:

```java
UUID cause = CausationScope.current();
if (cause != null) request.header(CausationHeader.NAME, cause.toString());
```

#### Into the rows

A row written while a cause is ambient can record it, so tracing walks from a table back into the
chain — the persistence spelling of the same scope. Participation is per entity:

```java
@Entity
@EntityListeners(CausationStamp.class)
public class WorkspaceRow extends PanacheEntity implements CausedRow {

  @Column(name = "causation_id")
  public UUID causationId;

  @Override public UUID causationId() { return causationId; }
  @Override public void causationId(UUID id) { this.causationId = id; }
}
```

The service owns the migration that adds the nullable column, exactly as it owns its table.
`@PrePersist` fires when `persist()` is called, **on the calling thread** — not later at flush — so
the scope a request filter or the dispatcher established is still standing when the stamp reads it.
The familiar rules apply unchanged: a value the author set wins; outside any scope the column stays
null (a rootless row); and the stamp is **insert-only** — the column answers "which event caused
this row to exist", and updates do not rewrite creation history. The column can never be a foreign
key: the event it names lives in qits-events' store.

An interface plus a listener rather than a mapped superclass, because entities have spent their
single inheritance already — on `PanacheEntity` or a base of their own.

Nothing here warns about an entity that forgot to participate. That is the qits-arch-rules suite's
job (in qits-integrations-quarkus-javalib): its rules require every `@Entity` to either implement
`CausedRow` or carry `@Uncaused`, so forgetting fails a build and opting out is one reviewable
line.

#### Observing publishes in tests

`QitsEventBus.publish` tells every `PublishObserver` bean about the event and its resolved parent
(the rule above) **before** it looks at `qits.eventstream.enabled`, so a `%test` profile that keeps
the module dark still observes. An observer that throws is a WARN; the other observers and the
publish carry on. With no observer bean — production — nothing changes.

The contracts kit ships the one a test wants, `PublishedEvents` in
`eu.wohlben.qits.eventstream.contracts`. The kit is a test-scope dependency and a bean archive (it
carries a Jandex index), so a consumer's `@QuarkusTest` just injects it:

```java
@Inject PublishedEvents published;

published.start();                         // clears, opens a window
service.approve(request);
assertEquals(List.of("ReleaseApproved"), published.stop());   // distinct names, sorted
```

It records `QitsEvent.name()` — the wire name — from any thread while a window is open, and keeps
nothing outside one.

### Selecting events by their payload

`EventSelection` says which events of one name a consumer wants, by conditions on the payload. It is
plain Java and Jackson, with no bean and no Quarkus, so a CLI can use it as well as a service.
qits-ci's `when:` engine is the origin; this one drops its repository aliasing and adds array
paths. Declared waits (qits-1153) are the first user.

```java
EventSelection waitFor = EventSelectionGrammar.parse(
    "EntityTransitioned", List.of("entities[].number=qits-123 entities[].status=VERIFIED"));

boolean hit = EventSelectionEvaluator.matches(waitFor, frame);           // an EventFrame
JsonNode payload = EventSelectionEvaluator.parsePayload(frame.payload()); // parse once …
boolean same = EventSelectionEvaluator.matches(waitFor, frame.name(), payload); // … test many
```

- **The event name** matches exactly. A selection names one event; `*` is refused.
- **Groups are ORed, conditions in a group ANDed.** No groups: every event of the name matches.
- **Text form**, one string per group, whitespace between conditions — the `qits observe --filter`
  syntax: `path=value`, `path^=value` (prefix), `path?` (present), `!path` (absent). Quote a value
  with spaces or an empty one: `title="two words"`, `note=""`.
- **JSON form**, for an HTTP body: `{"event":"…","when":[[{"path":"…","op":"exact|prefix|exists","value":…}]]}`.
  `exists` takes `"value":true` or `false`; `exact` and `prefix` take a string.
- **Paths** are field names joined by dots. Values compare as strings: a JSON string by its text,
  anything else by its JSON literal (`attempt=2`, `blocked=false`). JSON null counts as absent.
- **Arrays.** `name[]` means "some element of the array at `name`": `entities[].status=VERIFIED`.
  All conditions in a group through the same `name[]` must hold on **the same element**, so the
  example above needs one entity that is both qits-123 and VERIFIED. A path that walks into an array
  without `[]` is absent. A missing or empty array has no elements, so every condition through it
  fails, `!entities[].x` included; write `!entities` to say there is no list.
- **Checked at construction.** An invalid selection cannot exist: the constructor, the text parser
  and `EventSelection.fromJson` throw `EventSelectionException` with a message fit for the caller.
  Caps: 16 groups, 8 conditions per group, 8 path segments, 256 characters per path, 1024 per value.

`EventSelection`, `EventSelection$Condition` and `EventSelection$Op` are registered for reflection
by this library's extension (qits-2055), so a native consumer that binds a selection from JSON
registers nothing for them.

## Configuration

Shipped as `META-INF/microprofile-config.properties` at **ordinal 100**, so the consuming
application (250) and the environment (300) override any of it. A library jar's own
`application.properties` would be ignored, which is why the defaults live where they do.

| key | default | |
|---|---|---|
| `qits.events.url` | `https://events.qits.${QITS_DOMAIN}` (`%dev`/`%test`: `http://${QITS_ENVIRONMENT:dev}-qits-events:8080`) | qits-events' public name, through the edge — see "The address rule" below. Scheme + host + port, **no path**. This module appends `/events/api/events/{id}` and `/events/stream` itself, swapping the scheme to `ws(s)` for the second. A path here yields a doubled one and a 404 nothing retries out of. |
| `qits.eventstream.enabled` | `true` | the master switch. |
| `qits.eventstream.publish-timeout` | `PT5S` | the inline attempt's deadline, after which the outbox owns the event. |
| `qits.eventstream.publish-retry-budget` | `PT5S` | how long the **inline** attempt rides out an edge switchover before the outbox owns the event. Capped at qits-http-core's `qits.http.retry.budget` (30s); `PT0S` makes it a single try. The outbox's resend and the catch-up reads keep the full budget. |
| `qits.eventstream.max-attempts` | `5` | the **refusal** budget, counting the inline attempt: five means the PUT plus four sweeps against a service that is answering. An attempt that got no answer spends none of it. |
| `qits.eventstream.sweep-interval` | `10s` | how often the sweeper looks. A floor on how late a retry can be, never a cause of an early one. |
| `qits.eventstream.shutdown-drain` | `PT5S` | how long the `ShutdownEvent` observers wait for a sweep in flight — outbox or catch-up, one deadline shared by both — to reach its next row or page and stop, while the `eventstream` persistence unit is still open (qits-2716). From that event on no sweep starts, and a sweep cut short says so at DEBUG, never ERROR. Past the bound the wait ends with one WARN naming what was abandoned; whatever it had not settled stays owed. |
| `qits.eventstream.redial-initial-backoff` | `PT1S` | doubled per consecutive failure. |
| `qits.eventstream.redial-max-backoff` | `PT30S` | the cap. |
| `qits.eventstream.stream-ping-interval` | `PT30S` | how often the stream is pinged. Keeps a quiet stream alive through a swarm VIP, which forgets a flow idle for fifteen minutes and tells neither end. |
| `qits.eventstream.stream-silence-limit` | `PT90S` | a stream that sent no frame and no pong for this long is closed and redialled. |
| `qits.eventstream.catchup-interval` | `PT30S` | how often each durable consumer's watermark is paged forward. The worst-case lateness of an event the **stream** did not deliver. |
| `qits.eventstream.catchup-at-startup` | `true` | also sweep once at boot — the cutover cure. On its own thread, so it never delays a start. A test suite turns it off. |
| `qits.eventstream.sweep-stall-budget` | `PT5M` | how long one sweep may hold the catch-up lock before the watchdog names it in an ERROR, interrupts its thread and puts the `eventstream-catchup` readiness check DOWN. Generous on purpose: a long sweep draining a real backlog is normal, and only "no honest sweep runs this long" is the fault. |
| `qits.eventstream.prune-horizon` | `P1D` | how far below the watermark a handled-event claim is kept. Pure overlap; generous because the comparison mixes two clocks. |
| `qits.eventstream.publisher` | the application's `groupId:artifactId` | the `publisher` stamped on every envelope. **Not** in the properties file: the default is recorded at build time (below). |

The four before it do nothing at all in an application with no durable listener.

**`qits.eventstream.publisher` defaults to the consuming application's own Maven coordinates**
(`eu.wohlben.qits:qits-ci-service`), which no runtime config holds and a native image has no pom to
read. The extension's build step reads them off the application model during augmentation and
records them as a runtime default, at SmallRye's lowest ordinal — so it is the same in JVM mode, in
a native image and under `@QuarkusTest`, and anything real overrides it: the application property,
or `QITS_EVENTSTREAM_PUBLISHER` in the deployment. A value in this jar's own properties file would
shadow the default for every consumer at once, which is why there is none.

### The address rule: qits-events' public name, and two exceptions

**`qits.events.url` defaults to `https://events.qits.${QITS_DOMAIN}`** (qits-428, qits-1417): every
call crosses the edge like every other call on the platform, and nothing dials the internal network.
The `PUT` and the catch-up reads are HTTP/1.1 over TLS on 443; the stream is the same origin with the
scheme swapped to `wss://`, and the subscriber always spells the port out (443 for `wss`, 80 for
`ws`), because Vert.x's websocket client dials a portless address on port 80 whatever the scheme.
The edge forwards the upgrade through its own stream pool and answers a refused one with
qits-events' own status.

- **No `QITS_DOMAIN`, no boot — in production.** There is no domain fallback: qits-deployments
  injects `QITS_DOMAIN` into every container, and a process without it has no public name to dial, so
  it fails at startup on the unresolvable expression instead of guessing. `%dev` and `%test` keep the
  previous default, `http://${QITS_ENVIRONMENT:dev}-qits-events:8080`, so a local `quarkus:dev` and
  every consumer's suite resolve the key without a domain; a suite that actually dials qits-events
  hands its stub's address in through config, as this one does.
- **The edge answers a call without an acceptable bearer `401`** before qits-events is involved. With
  no `quarkus.oidc-client.qits` the library sends nothing and the bearer says so (below); a bearer
  that is sent and refused — `401` or `403` on the upgrade, a `PUT` or a read — is one WARN a minute
  from `CredentialRefusal`, naming `quarkus.oidc-client.qits` and the `QITS_RESOURCE_IDP_*` variables
  it reads, rather than a silent redial. A refused `PUT` is still a *refusal* for the outbox (it
  spends the attempt budget), so fix the client before the rows give up.
- **Exception E1: qits-edge pins its internal alias.** Its own `application.properties` sets
  `qits.events.url=http://${QITS_ENVIRONMENT:dev}-qits-events:8080` (qits-1403): the edge's catch-up
  is what its admission waits behind, so dialling qits-events through itself would be a boot that
  waits for itself.
- **Exception E2: qits-events dials itself at `http://localhost:8080`.** qits-events does not consume
  this library today; if it ever does, it pins `qits.events.url=http://localhost:8080` in its own
  `application.properties` — a call to itself, which neither leaves the process nor crosses the edge.

No other consumer overrides the key; a host-run process that reaches qits-events some other way sets
`QITS_EVENTS_URL`.

**The switch ships ON, and the darkness belongs to the consumer.** A library that shipped dark is a
library whose first deployment discovers it was never wired up. The `%dev` / `%test` `false` belongs
in the consuming application's `application.properties`, exactly where it goes for OTel — so a
`quarkus:dev` with no qits-events on the far side makes no dials rather than retries. Off means
`publish()` is a debug log, neither sweeper does anything, the subscriber never dials and no durable
listener is offered anything. There is no half-enabled state.

### Who the calls say they are: the service's own `qits` client

Every call this jar makes — the `PUT`, the catch-up's reads, the stream's upgrade — carries
`Authorization: Bearer <token>` from **the consuming service's own named OIDC client `qits`**
(qits-1328, epic qits-543 6a), read through `OidcClients.getClient("qits")`. The jar has no client
settings of its own and brings `quarkus-oidc-client` with it; the consumer configures the client,
the way every service already does for its other peer calls — from the `idp:client` resource in its
`.config/qits/deployments.yml`:

    quarkus.oidc-client.qits.auth-server-url=${QITS_RESOURCE_IDP_URL:https://idp.qits.${QITS_DOMAIN}/idp}
    quarkus.oidc-client.qits.discovery-enabled=false
    quarkus.oidc-client.qits.token-path=token
    quarkus.oidc-client.qits.client-id=${QITS_RESOURCE_IDP_CLIENT_ID:dev-qits-<app>}
    quarkus.oidc-client.qits.credentials.secret=${QITS_RESOURCE_IDP_CLIENT_SECRET:}
    quarkus.oidc-client.qits.grant.type=client
    quarkus.oidc-client.qits.grant-options.client.audience=qits-platform
    quarkus.oidc-client.qits.early-tokens-acquisition=false

One token serves every call until it expires (`TokensHelper`); a publish mints nothing.

**There is no fallback, and no forwarded user/roles header pair.** No client configured, a
disabled client, a mint that failed: the call is not made, and the bearer says which client is
missing in one WARN a minute. A publish counts as *unreachable* — the row stays in the outbox and is
retried at the cap, spending none of the refusal budget; a catch-up read is unavailable and the
watermark stays; the stream counts a failed dial and redials on its backoff, forever. Configure the
client and all three recover by themselves. A token that is sent and refused (`401`/`403`, typically
the edge) is said the same way, once a minute, by `CredentialRefusal`.

A service whose token comes from elsewhere declares its own `@ApplicationScoped EventStreamBearer`;
the shipped one is a `@DefaultBean` and yields.

### The database, and the resource a deployment must declare

This jar owns its **own** named datasource, persistence unit and Flyway lineage — `eventstream`,
migrations at `db/eventstream/migration` — and never shares the consuming service's database or its
migration history. Three tables: `outbox_event` for the publishing half, `consumed_event` and
`consumer_watermark` for the durable-consuming one. **The store is PostgreSQL**, reached through the platform's generic resource
contract:

    quarkus.datasource.eventstream.db-kind=postgresql
    quarkus.datasource.eventstream.jdbc.url=${QITS_RESOURCE_EVENTSTREAM_URL}
    quarkus.datasource.eventstream.username=${QITS_RESOURCE_EVENTSTREAM_USERNAME}
    quarkus.datasource.eventstream.password=${QITS_RESOURCE_EVENTSTREAM_PASSWORD}

**The pool ships the platform's resilience baseline, so a consumer restates nothing** — the patient
driver, validation at borrow and a 15s acquisition timeout, all at ordinal 100 and all overridable
at 250 like everything else here:

    quarkus.datasource.eventstream.jdbc.driver=eu.wohlben.qits.db.PatientPgDriver
    quarkus.datasource.eventstream.jdbc.acquisition-timeout=15S
    quarkus.datasource.eventstream.jdbc.validate-on-borrow=true

`PatientPgDriver` delegates to `org.postgresql.Driver` and, while the database is not there, keeps
asking for up to 14s instead of failing at once — under the acquisition timeout, so a caller that
outlasts it still gets the database's real refusal. It comes with this jar (`qits-db-core`, runtime
scope), because a default that names a class is only a default if the jar brings the class along.
The doctrine and the measurements are in the superproject's `docs/project-setup-quinoa-angular.md`.

**Adding this jar to a deployable adds one line to its deployment spec.** The consuming repository
declares the resource in `.config/qits/deployments.yml` —

    resources: postgresql:eventstream:<database>

— and qits-deployments creates the role and the database before the cutover, then injects those
three variables into the container. **The resource must be named `eventstream`**: the variable names
follow the name, so a spec that calls it anything else leaves this jar's expressions unresolved.

**The triple has no defaults, and that is the refuse-to-boot stance.** An unset variable is an
unresolvable expression, so the process dies at Flyway naming what is missing rather than opening
some fallback store nobody meant. There is no local file to fall back to any more — which retires
the `${user.home}` default that once cost a rollout, since a container with no `HOME` resolved it to
`?` and only the packaged artifact in its real environment ever found out.

**`enabled=false` does not stop the datasource.** Quarkus opens the connection and runs Flyway at
boot regardless, so a consuming **test suite** must point `quarkus.datasource.eventstream` at a
database of its own — the resource variables are a deployment fact and a suite has none.

## What is on the wire

The `PUT` body, and — plus the row's id — what comes back out of the stream:

```json
{"description":null,"environment":"dev","name":"BuildSuccessful",
 "occurredAt":"2026-07-31T12:46:03Z","onBehalfOf":"9b2c6a1e-…",
 "originTraceId":"4bf92f3577b34da6a3ce929d0e0e4736","parentId":"6c3f2b1a-…",
 "payload":"{\"repoId\":\"…\",\"runId\":\"…\"}","publisher":"eu.wohlben.qits:qits-ci-service"}
```

`payload` is the event's own fields as a canonical JSON **string** — a string, not a nested object,
because the server stores and compares it verbatim and never has to parse it. Everything `QitsEvent`
declares is excluded from it: identity, causation, the environment and the publisher travel in the
envelope.

`environment` is the tier this process publishes from: `qits.environment` — the MicroProfile
spelling of the `QITS_ENVIRONMENT` the deployer injects into every environment-tier service — or
the literal `platform` where a deployment injects none, which is the platform plane's own
definition of itself. Resolved by `QitsEventBus` at the same single point the cause is, stored on
the outbox row for the same reason the parent is (the server compares it, so a sweep must resend
what the inline attempt sent), and never a `QitsEvent` method.

`publisher` is the service that dispatched the event (qits-1770): `qits.eventstream.publisher`,
which defaults to the application's `groupId:artifactId` (see Configuration) and is overridden by
the application property or `QITS_EVENTSTREAM_PUBLISHER`. Stamped at the same single point,
stored on the outbox row (`publisher`, V5) and resent from there — a sweep never re-reads it, so a
reconfiguration between the attempt and the retry cannot turn the retry into a different request.
On the way in, `EventFrame.publisher()` carries it, null from an older qits-events or for an
event published before the field existed.

`originTraceId` and `onBehalfOf` are the **call chain** the event was published in (qits-2694):
the trace id of the chain's first call and the bearer subject the chain acts for, from
qits-http-core's `ChainContext` (`X-Qits-Origin-Trace-Id` / `X-Qits-On-Behalf-Of` on a REST hop;
see qits-integrations-quarkus-javalib's README). Both nullable. `QitsEventBus` stamps them from
`ChainContext.outgoing()` at the same single point as the cause — inside a request or a listener
that is its chain; outside any scope (a scheduler) a chain starting at the current span, with
nobody on whose behalf — stores them on the outbox row (`origin_trace_id`, `on_behalf_of`, V6) and
resends the stored values. On the way in, `EventFrame.originTraceId()`/`onBehalfOf()` carry them,
and the dispatcher and the durable funnel run every listener inside `ChainContext.with(...)` of the
frame's chain, next to its `CausationScope`: a REST call or an event a listener makes inherits the
chain of the event it handles. A frame without a well-formed origin is handled outside any chain; a
malformed on-behalf-of is dropped. The values are honoured as they arrive because only a service can
state them: qits-events takes them only on the `qits:system` bus publish. A hand-off to your own
executor leaves the chain behind exactly as it leaves the cause — carry it with
`ChainContext.with(ChainContext.current(), …)`.

**Canonical means the string is a function of the value and of nothing else.** Keys sorted, no
insignificant whitespace, absent fields omitted rather than written as explicit nulls. qits-events
compares `name` + `occurredAt` + `payload` + `parentId` + `environment` + `publisher` + `originTraceId` + `onBehalfOf` byte-for-byte to tell an idempotent replay
(200) from a reused UUID (400), so two serializations of one event that differ by a space are, to
the far end, a contradiction. `CanonicalJson` therefore builds its **own** `ObjectMapper` and sets
every knob explicitly. Read AGENTS.md before touching any of it.

`eventId` is fixed at construction and **never regenerated**. It is the `{id}` of the PUT, which is
the only reason a retry is safe: a request whose response was lost replays as a 200 instead of
writing the event twice.

## The outbox

**Failure-path only, and empty in a healthy process.** A publish that lands writes nothing; a row
that is delivered on retry is deleted. So the row count is a health signal rather than a log — the
log is qits-events — and a monitoring check on this table is asking a real question.

Attempts are spaced `1s · 4^(n-1)`, capped at five minutes, held per row in `next_attempt_at`.

**Giving up is bounded by refusals, never by unreachability.** The two failures are different
evidence and the outbox treats them so:

| what came back | what it means | what the outbox does |
|---|---|---|
| 200 / 201 | in the log | delete the row |
| 400 | a UUID was reused | `FAILED` at once, with a WARN |
| any other status | something answered and said no | retry, and spend one of `max-attempts` |
| nothing at all | the bus is unreachable | retry **forever**, at the schedule's five-minute cap |
| no request: the body could not be built here | a packaging or programming error — in a native image, missing reflection | retry **forever** like silence, spending no budget, but WARN on every attempt and hold `eventstream-publish` DOWN |

The last row is why the table has two counters. `attempts` is every try and is what the backoff is
spaced by; `refusals` counts only the tries that got an answer, and it is the only one the budget
bounds. The split was bought on 2026-08-10: a publisher aimed at an alias that did not resolve spent
its whole budget on `ConnectException`s and left `FAILED` rows behind — events that never reached
the bus, and a hole no consumer-side bookkeeping can recover. *The bus is the record* is only true if
reaching it is never abandoned.

An unreachable bus is reported once per sweep rather than once per event: a bus that is down is one
condition however many events are queued behind it, and rows come due at the backoff, so the notice
rate-limits itself to five-minutely as an outage lengthens.

**A body this process cannot build is `UNSERIALIZABLE`, and never "unreachable"** (qits-2055). The
publisher writes the PUT body before it makes the request; if that throws — measured: a native image
without reflection for `EventEnvelope` — nothing is sent, the publisher WARNs naming the event id,
its name and the exception, the outbox keeps the row `PENDING` with no refusal spent (so a fixed
deployment's sweep delivers it) and WARNs per attempt, and the sweeper reports it on its own line —
"could not be serialised here … not an outage" — rather than counting it as an outage. It used to
come out as unreachable: retried in silence at DEBUG and announced as qits-events being down while
it was up.

**`eventstream-publish` is the second `@Readiness` check this jar ships**, found the same way as
`eventstream-catchup`. DOWN means one of two things: its self-test failed (on its first call it
writes a probe event and envelope and reads a probe frame and page through the library's own
serialiser, and remembers the answer — a binary that cannot do this publishes nothing), or some
event's latest attempt in this process was unserializable. The data names the failure: `selfTest`
(`passed` or `failed: …`), `unserializable` (a count), `events` (`id (name): detail`) and `reason`.
UP once that event is attempted again with a body that builds; UP and `applies: no` with the module
dark. It is in memory, so a restart into a fixed binary comes up ready and the outbox row is what
still owes the event.

The known hole is named in `OutboxEvent`'s javadoc and deliberately left open: a crash between the
inline attempt failing and the row committing loses the event.

## Crossing the edge

Services reach qits-events through the public edge, and an edge rollover drops connections and
answers `503 Retry-After` for a second or two. All three channels ride it out, each in its own way:

| channel | what carries it through a switchover |
|---|---|
| publish, inline (`QitsEventBus` → `EventsPublisher.putInline`, `PUT`) | `RetryPolicy` cut to `qits.eventstream.publish-retry-budget` (5s), then the outbox |
| publish, from the outbox (`OutboxSweeper` → `EventsPublisher.put`) | `RetryPolicy`, full budget, then the next sweep |
| catch-up read (`EventsQuery`, `GET`) | qits-http-core's `RetryPolicy`, then the next sweep |
| the stream (`EventStreamSubscriber`, websocket) | its own unbounded redial, then the catch-up sweep |

**Both HTTP calls go through `QitsHttpClients.wrap`** (qits-1198), so they carry the platform's one
retry policy with nothing configured here (qits-428): a connection that failed before the request
was sent is retried for any method; a reset before the response, or a `502`/`503`/`504` carrying
`Retry-After`, is retried because both calls are idempotent — a `PUT` to a client-chosen id and a
`GET`. Pauses start at 250 ms and double, within 30 s from the first attempt — except the inline publish,
whose budget is cut to five seconds because it runs on the caller's thread and the outbox is right
behind it — and a call that needed
more than one attempt logs one WARN from `eu.wohlben.qits.http.RetryPolicy`. A request *timeout* is
not retried, nor is an unresolvable name, nor any other status. **The policy is not widened here**:
had either call been a `POST`, it would be resent only when the connection failed before sending,
and that is the policy's rule rather than this library's to relax. The budget is
`qits.http.retry.budget`, the consuming application's setting and not one of this jar's.

Every attempt — the first and each retry, inline or from the outbox — carries the same
`Authorization: Bearer` from the service's own `qits` client (above, "Who the calls say they are"),
which is what qits-events authorizes on; `X-Qits-Caller` beside it is attribution only, and no
user/roles pair travels. The token is read once per call, before the retry loop, so a switchover
costs no extra mint.

The retry sits *below* the five outcomes: an attempt whose retries ran out is classified exactly
as a single attempt would have been, so a switchover longer than the budget is still `UNREACHABLE`
and the outbox owns it forever, and a read that gave up is still `Unavailable` and leaves the
watermark where it was.

**The stream is not retried by the policy** — a websocket is not a request — and does not need to
be. The subscriber redials without bound and resubscribes on every open, so a cut costs a reconnect.
Frames broadcast while it was away are not replayed to typed and raw listeners (at-most-once, as
above); a durable listener gets them from the next catch-up sweep, which pages from its watermark,
and the claim makes a frame that arrives on both channels take effect once. `EdgeSwitchoverTest`
proves that end to end, and that an inline publish against an edge that stays down gives up within
its short budget and lands in the outbox, through a TCP proxy that resets every connection mid-stream, refuses new ones
for a while and then accepts again: every event after the watermark is handled exactly once, the
watermark does not move during the outage, and the typed listener misses only what was broadcast
while it was cut off.

**A call to a loopback target is never retried** (the policy's own rule: the process's own host does
not cross the edge), which is also what keeps this suite's closed-port cases at one refused connect.
The proxy cases opt back in with `RetryPolicy.standard().withLoopbackRetries()`.

## Pacting what this library sends for you

A call this library makes on a service's behalf — each durable listener's catch-up reads, and the
publish — is pacted by **that service**, as consumer, against the library version it pins
(qits-1163). The library pacts nothing itself; it ships the kit instead:

    <dependency>
        <groupId>eu.wohlben.qits</groupId>
        <artifactId>qits-eventstream-contracts</artifactId>
        <version><!-- the same version as qits-eventstream --></version>
        <scope>test</scope>
    </dependency>

pact-jvm, JUnit, Jandex and qits-events' golden masters arrive with it. One plain JUnit class in the
service (no `@QuarkusTest`):

```java
class EventstreamPactTest {
  static final EventstreamPact PACT = EventstreamPact.forConsumer("qits-ci-service")
      .listeners(new CiEventTriggerListener(), new ScmReleaseListener())  // every durable and raw listener
      .publishes(true)                                                    // it publishes through QitsEventBus
      .guard(Path.of("target/classes"));                                  // the default; one per module

  @TestFactory Stream<DynamicTest> rows() { return PACT.tests(); }

  @Test void theCommittedPactIsWhatTheRowsWrite() { PACT.compareOrWritePactFile(); }
}
```

The rows are selected by those inputs, never copied whole: `PUBLISH` (a new id delivered, a reused
id rejected) when the service publishes; per durable listener `CATCH_UP_INITIALIZE` (unless it
replays from the epoch) and `CATCH_UP_PAGE`. Raw and typed listeners add no row — the websocket has
no pact. Each row runs this library's real `EventsQuery` / `EventsPublisher` against a pact mock
server. The file is `pacts/<service>_qits-eventstream-javalib_qits-events-service.json` in the
service's repository root, compared byte for byte and rewritten with `-Dgolden.update=true` (or
`QITS_GOLDEN_UPDATE=true`). Every interaction carries `qits-call`, `qits-trigger` (app: the service)
and `qits-via` — this library's repository, artifact and the version on the service's classpath.
**A library bump does not fail the test**: the comparison masks `qits-via.version` on both sides,
and when that label is the only difference the committed file is rewritten in place, with one line
saying the via version was refreshed from X to Y. The rows always come from the pinned library on
every build; only the version label can lag until the next local run rewrites it. Any other
difference fails as before.

**The guard** fails the file test, naming the class, when the service's compiled classes hold a
durable or raw listener that was not passed, or a class using `QitsEventBus` while `publishes` is
false. Pass each module's `target/classes` that holds them to `guard(...)`.

## Building

    ./mvnw verify

**A clone of this repo alone builds and tests green** — no monorepo, no docker, no credentials, no
prior `mvn install` anywhere. That is the gate, and it is the reason this pom duplicates versions
instead of inheriting them. The suite starts its own stub qits-events on a Vert.x server and runs
the two stores on a **real postgres it spawns itself** — zonky's binaries, resolved as ordinary Maven
artifacts and started as a child process, never a container — so nothing is skipped for want of
infrastructure. Four modules: `qits-eventstream/` (the jar and its suite),
`qits-eventstream-deployment/` (the extension's build half: the publisher default, the reflection
registration and the renaming-event refusal, with a suite that augments throwaway applications),
`qits-eventstream-consumer-test/` (an unpublished stand-in consumer — the only place the build step
can be proved, since Quarkus never runs a module's OWN extension descriptor under its own
`@QuarkusTest`) and `qits-eventstream-contracts/` (the kit above, whose own suite runs every row of a
sample service against pact-jvm's mock server). Build the reactor, not a single module: the
extension plugin in `qits-eventstream/` validates against the deployment module.

`.sdkmanrc` names `25.0.2-graalce`. The jar compiles into a consumer's GraalVM native image, and
**the extension registers the reflection it needs** (qits-2055): `EventEnvelope`, `EventFrame`,
`EventPage`, `CanonicalJson$QitsEventMixin`, `EventSelection` with `Condition` and `Op`, and every
`QitsEvent` implementor in the application's Jandex index. A consumer still registers the
non-`QitsEvent` classes its raw or durable listeners bind with `CanonicalJson.payloadTo`, a payload's
own nested types, and events from a jar that ships no index — read AGENTS.md's section on it before
shipping a binary. A miss is no longer silent: the publish is `UNSERIALIZABLE` with a WARN, and
`eventstream-publish` goes DOWN.

**The build also refuses a `QitsEvent` that would rename itself on the wire.** A record component
`name` (or any declared `name()`) overrides `QitsEvent.name()`, so the event would be published
under that field's value instead of its class name — no listener would hear it — and the field
would vanish from the payload; a record component `signature` does the same. Augmentation fails
naming the class and the member. Rename the field; an explicit `signature()` method stays the
supported override.

## Working on it

`AGENTS.md` (symlinked as `CLAUDE.md`) is the rest: the rules that bite, each with the measurement
that bought it.
