package eu.wohlben.qits.eventstream.control;

import eu.wohlben.qits.eventstream.EventStreamBearer;
import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.websockets.next.BasicWebSocketConnector;
import io.quarkus.websockets.next.WebSocketClientConnection;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

/**
 * The listening half: one outbound websocket to qits-events' {@code /events/stream}, a subscribe
 * frame naming every signature some listener bean asked for — typed {@link
 * eu.wohlben.qits.eventstream.QitsEventListener}s and {@link
 * eu.wohlben.qits.eventstream.QitsRawEventListener}s alike, unioned by {@link
 * EventDispatcher#signatures()} and collapsed to {@code ["*"]} if any of them wants everything — and
 * every matching broadcast handed to {@link EventDispatcher}.
 *
 * <p><b>It dials out and never listens.</b> The address is derived from {@code qits.events.url} —
 * the same value the publisher's {@code PUT} uses, with {@code http}/{@code https} swapped for
 * {@code ws}/{@code wss} — because one service has one address and two config keys for it is two
 * things to get out of step. The path is the literal {@code /events/stream}, which carries its own
 * {@code /events} segment for the reason every {@code @WebSocket} path in this platform does: it
 * follows no {@code quarkus.rest.path}.
 *
 * <p><b>Reconnect is unbounded, unlike qits-ci-daemon's control socket</b>, and the inversion is
 * deliberate. That socket dials once because it exists for one step's worth of conversation and a
 * close is a terminal condition. This one is the process's ear on the platform for as long as the
 * process runs, so a close is qits-events restarting and the only correct answer is to come back.
 * The backoff is capped, and the subscribe frame is re-sent on every open — the server holds the
 * subscription set per connection, so a reconnect that did not resubscribe would be a socket that
 * is up and deaf.
 *
 * <p><b>A quiet stream is pinged, and a silent one is dropped (qits-1177).</b> The stream crosses a
 * swarm service VIP, and IPVS forgets a TCP flow that carries no bytes for fifteen minutes without
 * telling either end. On 2026-10-10 every subscriber on the estate went deaf that way after a
 * 24-minute lull: qits-events dropped the far end, this side kept a socket that looked open, no
 * close ever came, and nothing redialled. Durable listeners then lived on the catch-up sweep alone,
 * and an event the sweep cannot see — one stamped below the watermark — was lost. So every {@code
 * qits.eventstream.stream-ping-interval} the subscriber pings, which keeps the flow alive, and any
 * frame or pong counts as hearing from the far side. A stream that has said nothing for {@code
 * qits.eventstream.stream-silence-limit} is closed and redialled like any other drop.
 *
 * <p><b>The upgrade carries the service's own bearer and nothing else (qits-1328).</b> Each dial asks
 * {@link EventStreamBearer} for the {@code Authorization} value first — the cached token, so a
 * redial mints nothing — and with no token there is no dial: the attempt counts as a failed one and
 * the redial backoff takes over, exactly as for a refused connection. The subscriber never gives up
 * on a missing client, so the stream comes up by itself once the client is configured, and the
 * bearer says so at WARN at most once a minute rather than on every attempt. A bearer that was sent
 * and refused — the edge answering the upgrade {@code 401}/{@code 403} — is said at WARN the same
 * way, by {@link CredentialRefusal}, naming the client to fix (qits-1417).
 *
 * <p>Nothing is dialled when the module is disabled, and nothing is dialled when the union is empty
 * — an open stream nobody reads is a connection qits-events maintains for no one. Note what that
 * asks of a raw listener whose interest is dynamic: it must want <em>something</em> by the time the
 * application starts, and the answer to "I will not know until later" is {@code "*"} rather than an
 * empty set, because nothing re-dials on a listener changing its mind.
 */
@ApplicationScoped
public class EventStreamSubscriber {

  private static final Logger LOG = Logger.getLogger(EventStreamSubscriber.class);

  /** qits-events' stream endpoint. A literal, and the other half of a cross-repo contract. */
  static final String STREAM_PATH = "/events/stream";

  @Inject EventDispatcher dispatcher;

  @Inject Vertx vertx;

  @Inject EventStreamBearer bearer;

  @ConfigProperty(name = "qits.eventstream.enabled")
  boolean enabled;

  @ConfigProperty(name = "qits.events.url")
  String eventsUrl;

  @ConfigProperty(name = "qits.eventstream.redial-initial-backoff", defaultValue = "PT1S")
  Duration redialInitialBackoff;

  @ConfigProperty(name = "qits.eventstream.redial-max-backoff", defaultValue = "PT30S")
  Duration redialMaxBackoff;

  @ConfigProperty(name = "qits.eventstream.stream-ping-interval", defaultValue = "PT30S")
  Duration pingInterval;

  @ConfigProperty(name = "qits.eventstream.stream-silence-limit", defaultValue = "PT90S")
  Duration silenceLimit;

  private final AtomicInteger consecutiveFailures = new AtomicInteger();

  /** One redial timer at a time. A failed connect and a close can both ask; only the first arms it. */
  private final AtomicBoolean redialArmed = new AtomicBoolean();

  private volatile boolean running;

  /**
   * The open stream, or null. Only the close of THIS connection redials: a connection the silence
   * check already dropped closes later, and a redial for it would open a second stream.
   */
  private final AtomicReference<WebSocketClientConnection> connection = new AtomicReference<>();

  /** {@link System#nanoTime()} when the far side last sent anything: a frame, a pong, the open. */
  private final AtomicLong lastHeard = new AtomicLong();

  /**
   * The last frame's dispatch: the next frame's starts when it completes, whichever way. Guarded by
   * {@link #dispatchChainLock}, because a dropped stream and its replacement can sit on different
   * event loops.
   */
  private Future<Void> dispatchChain = Future.succeededFuture();

  private final Object dispatchChainLock = new Object();

  /** The ping timer, or -1 when none runs. */
  private volatile long pingTimer = -1;

  void onStart(@Observes StartupEvent ignored) {
    if (!enabled) {
      LOG.debug("eventstream disabled: not dialling the event stream");
      return;
    }
    if (dispatcher.signatures().isEmpty()) {
      LOG.debug("no listener wants a signature: not dialling the event stream");
      return;
    }
    start();
  }

  void onStop(@Observes ShutdownEvent ignored) {
    stop();
  }

  /** Begin dialling, and keep the stream up until {@link #stop()}. */
  public void start() {
    running = true;
    consecutiveFailures.set(0);
    if (pingTimer == -1) {
      pingTimer = vertx.setPeriodic(Math.max(1L, pingInterval.toMillis()), ignored -> keepAlive());
    }
    dial();
  }

  /** Stop dialling and drop the current stream. Idempotent. */
  public void stop() {
    running = false;
    long timer = pingTimer;
    pingTimer = -1;
    if (timer != -1) {
      vertx.cancelTimer(timer);
    }
    WebSocketClientConnection open = connection.getAndSet(null);
    if (open != null && open.isOpen()) {
      // Bounded, and shorter than a send would get: the peer this is being polite to is one we are
      // walking away from either way.
      try {
        open.close().await().atMost(CLOSE_TIMEOUT);
      } catch (RuntimeException e) {
        LOG.debugf("event stream close did not complete: %s", e.getMessage());
      }
    }
  }

  /** Whether the stream is up right now — the subscriber's own liveness, for tests and health. */
  public boolean connected() {
    WebSocketClientConnection open = connection.get();
    return open != null && open.isOpen();
  }

  private void dial() {
    if (!running) {
      return;
    }
    bearer
        .authorization()
        // A mint that never answers must not park the subscriber for good: it is a failed dial.
        .ifNoItem()
        .after(BEARER_TIMEOUT)
        .fail()
        .subscribe()
        .with(
            this::connect,
            failure -> {
              // Fail closed: nothing is dialled without a token. The bearer logs which client is
              // missing (throttled); here it is one more failed attempt for the backoff.
              LOG.debugf("event stream not dialled, no bearer: %s", failure.getMessage());
              redial();
            });
  }

  private void connect(String authorization) {
    if (!running) {
      return;
    }
    URI base = streamBaseUri();
    LOG.debugf("dialling the event stream at %s%s", base, STREAM_PATH);
    BasicWebSocketConnector.create()
        .baseUri(base)
        .path(STREAM_PATH)
        .addHeader("Authorization", authorization)
        // NON_BLOCKING, so every callback runs on the connection's event loop in arrival order —
        // which is the only place the stream's order still exists. BLOCKING handed each frame to
        // an UNORDERED executeBlocking, so frames ran concurrently and out of order (qits-2843).
        // A listener is still allowed to block: onTextMessage only queues, and the queue drains on
        // a worker thread, one frame at a time (enqueue).
        .executionModel(BasicWebSocketConnector.ExecutionModel.NON_BLOCKING)
        .onOpen(this::onOpen)
        .onTextMessage(
            (open, text) -> {
              heard();
              enqueue(text);
            })
        .onPong((open, data) -> heard())
        .onError((open, failure) -> LOG.debugf("event stream error: %s", failure.toString()))
        .onClose((closed, reason) -> onClose(closed, reason == null ? "" : reason.toString()))
        .connect()
        .subscribe()
        .with(
            opened -> {},
            failure -> {
              int status = CredentialRefusal.rejectedUpgradeStatus(failure);
              if (CredentialRefusal.isCredentialStatus(status)) {
                // Not a drop: the edge (or qits-events) said no to the bearer, and redialling with
                // the same one will be told the same thing. Said loudly, then redialled anyway, so
                // the stream comes up by itself once the client is fixed.
                CredentialRefusal.report("the event stream upgrade", base + STREAM_PATH, status);
              } else {
                LOG.debugf("event stream dial failed: %s", failure.toString());
              }
              redial();
            });
  }

  private void onOpen(WebSocketClientConnection opened) {
    heard();
    connection.set(opened);
    consecutiveFailures.set(0);
    // Off the event loop: the subscribe frame asks every raw and durable listener's signatures(),
    // which is application code and not promised to be non-blocking.
    vertx.executeBlocking(
        () -> {
          subscribe(opened);
          return null;
        },
        false);
  }

  /**
   * Queue one frame behind every frame that arrived before it, and dispatch it on a worker thread
   * once they are done (qits-2843). Called on the connection's event loop, so the call order IS the
   * stream order; the chain is what keeps it on the way to the listeners.
   *
   * <p><b>One frame at a time, in stream order, and that is a contract.</b> Each frame's dispatch is
   * a link in one future chain, and a link starts only once the one before it has completed, so two
   * frames are never dispatched at once and never overtake one another. The chain is the
   * subscriber's rather than the connection's, which is the same thing for every frame that can
   * still arrive: a dropped stream's late frames stay ahead of its replacement's.
   *
   * <p><b>A failure does not wedge it.</b> {@code transform} runs on failure as well as success, so
   * a dispatch that threw past {@link EventDispatcher#dispatch}'s own containment — it never should
   * — costs that frame alone. What does hold the chain is a listener that never returns: the trade
   * the README states, and why anything slow belongs on the listener's own executor.
   *
   * <p>Each frame is dispatched on the duplicated context the connector made for it, so a frame
   * keeps a context of its own exactly as it did when the connector ran it.
   */
  void enqueue(String text) {
    Context frameContext = vertx.getOrCreateContext();
    synchronized (dispatchChainLock) {
      dispatchChain =
          dispatchChain.transform(
              previous ->
                  frameContext.executeBlocking(
                      () -> {
                        dispatcher.dispatch(text);
                        return null;
                      },
                      false));
      dispatchChain.onFailure(
          failure -> LOG.errorf(failure, "event stream dispatch failed past its containment"));
    }
  }

  private void onClose(WebSocketClientConnection closed, String reason) {
    if (!connection.compareAndSet(closed, null)) {
      // Not the current stream: one the silence check already dropped and redialled for.
      return;
    }
    if (!running) {
      return;
    }
    LOG.debugf("event stream closed (%s); redialling", reason);
    redial();
  }

  private void heard() {
    lastHeard.set(System.nanoTime());
  }

  /**
   * The ping timer's tick, on the event loop, so nothing here may block. Pings an open stream that
   * has been heard from recently; drops and redials one that has not.
   */
  void keepAlive() {
    WebSocketClientConnection open = connection.get();
    if (!running || open == null) {
      return;
    }
    long silent = System.nanoTime() - lastHeard.get();
    if (silent < silenceLimit.toNanos()) {
      open.sendPing(Buffer.buffer())
          .subscribe()
          .with(sent -> {}, failure -> LOG.debugf("ping not sent: %s", failure.toString()));
      return;
    }
    if (!connection.compareAndSet(open, null)) {
      return;
    }
    LOG.warnf(
        "event stream silent for %s, past the %s limit; dropping it and redialling",
        Duration.ofNanos(silent),
        silenceLimit);
    open.close()
        .subscribe()
        .with(closed -> {}, failure -> LOG.debugf("silent stream close failed: %s", failure.toString()));
    redial();
  }

  /**
   * {@code {"subscribe":["A","B"]}} — replaces this connection's subscription set. Sent on every
   * open, including reconnects, because the set lives on the connection and dies with it.
   *
   * <p>Fired without waiting: this runs on the connector's callback and the answer to a send that
   * did not go out is the same close-and-redial as any other drop.
   */
  private void subscribe(WebSocketClientConnection open) {
    List<String> signatures = dispatcher.signatures();
    String frame = CanonicalJson.subscribeFrame(signatures);
    open.sendText(frame)
        .subscribe()
        .with(
            sent -> LOG.debugf("subscribed to %s", signatures),
            failure -> LOG.debugf("subscribe frame not sent: %s", failure.toString()));
  }

  private void redial() {
    if (!running) {
      return;
    }
    if (!redialArmed.compareAndSet(false, true)) {
      return;
    }
    Duration delay =
        RetrySchedule.redialBackoff(
            consecutiveFailures.getAndIncrement(), redialInitialBackoff, redialMaxBackoff);
    vertx.setTimer(
        Math.max(1L, delay.toMillis()),
        ignored -> {
          redialArmed.set(false);
          dial();
        });
  }

  /**
   * {@code qits.events.url} is scheme+host+port with no path — the platform shape — so the dial
   * address is that with the websocket scheme. Rebuilt rather than string-replaced so a malformed
   * value fails here, loudly, instead of producing an address that looks plausible.
   */
  URI streamBaseUri() {
    URI url = URI.create(eventsUrl.trim());
    String scheme = url.getScheme() == null ? "http" : url.getScheme().toLowerCase();
    String wsScheme = SCHEMES.getOrDefault(scheme, scheme);
    if (url.getHost() == null) {
      throw new IllegalStateException("qits.events.url has no host: '" + eventsUrl + "'");
    }
    // The port is always spelled out. Vert.x's websocket client does not derive it from the
    // scheme: a portless wss:// address is dialled on the client's default port, 80, with TLS —
    // which is exactly the shape of the public name, https://events.qits.<domain>.
    int port = url.getPort() != -1 ? url.getPort() : DEFAULT_PORTS.getOrDefault(wsScheme, -1);
    if (port == -1) {
      throw new IllegalStateException("qits.events.url has no usable scheme: '" + eventsUrl + "'");
    }
    return URI.create(wsScheme + "://" + url.getHost() + ":" + port);
  }

  private static final Map<String, Integer> DEFAULT_PORTS = Map.of("ws", 80, "wss", 443);

  private static final Map<String, String> SCHEMES = Map.of("http", "ws", "https", "wss");

  private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(2);

  /** How long a dial waits for its bearer before it counts as a failed attempt. */
  static final Duration BEARER_TIMEOUT = Duration.ofSeconds(10);
}
