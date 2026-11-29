package eu.wohlben.qits.eventstream.control;

import com.fasterxml.jackson.databind.JsonNode;
import eu.wohlben.qits.eventstream.CausationScope;
import eu.wohlben.qits.eventstream.QitsDurableEventListener;
import eu.wohlben.qits.eventstream.QitsEvent;
import eu.wohlben.qits.eventstream.QitsEventListener;
import eu.wohlben.qits.eventstream.QitsRawEventListener;
import eu.wohlben.qits.http.ChainContext;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.jboss.logging.Logger;

/**
 * The registry of listener beans — {@link QitsEventListener}, {@link QitsRawEventListener} and
 * {@link QitsDurableEventListener} — and the routing of one arriving frame to them.
 *
 * <p>Two jobs that are really one: the set of signatures to subscribe to and what dispatch will
 * route are the <em>same</em> derivation from the same beans, so a listener cannot be subscribed for
 * and then not delivered to, or vice versa. That symmetry is the reason this is not two classes, and
 * it survives the raw seam: {@link #signatures()} and {@link #dispatch} both read {@link
 * QitsRawEventListener#signatures()} live rather than caching an answer one of them could then
 * disagree with.
 *
 * <p><b>Not CDI events.</b> Delivery is a direct call on the listener bean. Routing remote arrivals
 * through {@code @Observes} would make them indistinguishable from locally fired events of the same
 * type at every observer site — the plan's {@code @FromEventBus} qualifier exists to fix that if
 * CDI delivery were ever wanted, and it is not needed while the interface is the contract.
 *
 * <p><b>The beans are resolved once, at first use; the raw listeners' signature sets are not.</b>
 * Which bean exists is a build-time fact. What a raw listener wants is deliberately a runtime one —
 * that is the seam's whole purpose — so it is asked per subscribe and per frame. The consequence
 * worth stating: a widened raw set takes effect for dispatch immediately and reaches the wire only
 * at the next reconnect, which is why {@link QitsRawEventListener}'s javadoc tells a consumer with a
 * growing interest to say {@code "*"} once and filter for itself.
 *
 * <h2>The subscription union, and what {@code "*"} does to it</h2>
 *
 * <p>The frame sent to qits-events is the union of every typed listener's signature and every raw
 * listener's set, sorted. {@link QitsRawEventListener#ALL} anywhere in that union <b>collapses it to
 * {@code ["*"]}</b>: once one consumer wants everything, narrowing the wire buys nothing, and the
 * extra frames are dropped here at no cost to anyone else.
 *
 * <h2>Dispatch order: typed, raw, durable</h2>
 *
 * <p>Stated because it is a contract rather than an accident. Typed dispatch is the path that
 * already existed and its consumers are the domain handlers for a specific event; the raw seam is
 * open-ended, cross-cutting and, in its motivating case, does real work per frame. Putting it second
 * is what makes "typed dispatch is unchanged" true in the only way that is observable from a typed
 * listener — when it is called relative to the frame's arrival. Both paths run for a frame both want,
 * each listener gets it once, and a throw anywhere in either is contained, so neither path can
 * shorten the other.
 *
 * <p><b>Live, that order is the order deliveries are queued in, not a call order (qits-2843).</b>
 * {@link #offer} gives every listener a lane of its own — one delivery at a time, in stream order —
 * and lanes run independently, so one slow listener holds back only itself. A typed listener's
 * delivery of a frame is queued before a raw one's, but it may run after it, while the typed lane is
 * still busy with an earlier frame. Only {@link #dispatch}, which runs every delivery in turn on the
 * calling thread, makes it a call order.
 *
 * <p><b>Durable listeners are last, and they are the only path that touches a database.</b> Their
 * arrival goes through {@link DurableFunnel} rather than straight to the bean — one transaction that
 * claims the event and calls the handler — so a live frame and a caught-up row are the same code
 * path and the effect is exactly-once per (listener, event). This class stays the only place that
 * knows which beans exist: {@link CatchupSweeper} reads the durable ones from here rather than
 * collecting its own, because two registries that disagree would mean a listener subscribed for live
 * and never caught up, or the reverse.
 */
@ApplicationScoped
public class EventDispatcher {

  private static final Logger LOG = Logger.getLogger(EventDispatcher.class);

  @Inject @Any Instance<QitsEventListener<?>> listenerBeans;

  @Inject @Any Instance<QitsRawEventListener> rawListenerBeans;

  @Inject @Any Instance<QitsDurableEventListener> durableListenerBeans;

  @Inject DurableFunnel funnel;

  @Inject Vertx vertx;

  /** Each listener's live lane, keyed by the bean instance and made on its first frame. */
  private final Map<Object, Lane> lanes = new ConcurrentHashMap<>();

  /** Signature → the listeners wanting it. Sorted, so the subscribe frame is stable across boots. */
  private final Map<String, List<QitsEventListener<?>>> bySignature = new TreeMap<>();

  /** Every raw listener bean. Which ones want a given frame is asked of them, per frame. */
  private final List<QitsRawEventListener> rawListeners = new ArrayList<>();

  /** Every durable listener bean. Asked per frame like the raw ones, and swept by {@link CatchupSweeper}. */
  private final List<QitsDurableEventListener> durableListeners = new ArrayList<>();

  @PostConstruct
  void index() {
    for (QitsEventListener<?> listener : listenerBeans) {
      // The signature is derived from the CLASS, since there is no instance to ask — which is the
      // constraint QitsEvent#signature()'s javadoc warns about from the other side.
      String signature = listener.eventType().getSimpleName();
      bySignature.computeIfAbsent(signature, ignored -> new ArrayList<>()).add(listener);
    }
    for (QitsRawEventListener raw : rawListenerBeans) {
      rawListeners.add(raw);
    }
    for (QitsDurableEventListener durable : durableListenerBeans) {
      durableListeners.add(durable);
    }
    if (!bySignature.isEmpty()) {
      LOG.debugf("event listeners registered for %s", bySignature.keySet());
    }
    if (!rawListeners.isEmpty()) {
      LOG.debugf("%d raw event listeners registered", rawListeners.size());
    }
    if (!durableListeners.isEmpty()) {
      LOG.debugf("%d durable event listeners registered", durableListeners.size());
    }
  }

  /**
   * Every durable listener bean, in bean order — the registry {@link CatchupSweeper} sweeps.
   *
   * <p>Here rather than in the sweeper so that the beans a frame is routed to and the beans that get
   * caught up are one list. Two derivations could disagree, and the way they would disagree is a
   * listener that receives live frames and is never caught up, which is the exact failure this whole
   * seam exists to remove.
   */
  public List<QitsDurableEventListener> durableListeners() {
    return List.copyOf(durableListeners);
  }

  /**
   * What to put in the subscribe frame, in a stable order: the union of the typed signatures and
   * whatever the raw and durable listeners currently want, collapsed to {@code ["*"]} if any of them
   * wants everything. Empty means there is no reason to open a stream at all.
   *
   * <p>A durable listener is in the union like any other. Catch-up is a floor under delivery, not a
   * replacement for it: a durable consumer that only swept would act up to a sweep interval late on
   * every event, and the point of the stream is that it usually does not have to.
   */
  public List<String> signatures() {
    List<Set<String>> dynamic = new ArrayList<>(rawWants());
    dynamic.addAll(durableWants());
    return union(bySignature.keySet(), dynamic);
  }

  /**
   * The union rule, in one place and testable without a container: sorted, de-duplicated, and
   * {@code ["*"]} the moment {@link QitsRawEventListener#ALL} appears anywhere in it. Null and blank
   * entries are dropped rather than propagated — a listener that names nothing wants nothing, and a
   * null on the wire would be a frame qits-events could not read.
   */
  static List<String> union(
      Collection<String> typed, Collection<? extends Collection<String>> raw) {
    Set<String> all = new TreeSet<>();
    add(all, typed);
    for (Collection<String> wanted : raw) {
      add(all, wanted);
    }
    return all.contains(QitsRawEventListener.ALL) ? List.of(QitsRawEventListener.ALL) : List.copyOf(all);
  }

  private static void add(Set<String> into, Collection<String> from) {
    if (from == null) {
      return;
    }
    for (String signature : from) {
      if (signature != null && !signature.isBlank()) {
        into.add(signature);
      }
    }
  }

  /**
   * Route one frame and deliver it to every wanting listener in turn, on the calling thread — the
   * synchronous twin of {@link #offer}, running the same routing and the same per-listener
   * deliveries without the lanes. Never throws: the caller is a socket callback, and neither an unparseable
   * frame, an unknown signature, a payload that will not deserialize nor a listener that threw may
   * take the connection down — losing one event is the designed failure here, losing the stream is
   * not.
   *
   * <p><b>An unreadable frame is a WARN, and it used to be a DEBUG.</b> The two failures are not
   * comparable: an unknown signature below is ordinary traffic, while a frame this module asked for
   * and then could not read is a defect in the frame format, in the far side, or — the case that
   * bought this line — in the native image's reflection metadata. At DEBUG a binary that could not
   * deserialize {@link EventFrame} at all said <em>nothing</em>, on every frame, for as long as it
   * ran. Dropping it stays right; being quiet about it did not.
   *
   * <p><b>Every delivery runs inside {@link CausationScope} of the arriving frame's id</b>, so an
   * event a listener publishes while consuming records this one as its parent with nobody passing an
   * argument. Every listener on a frame is running because of the same arrival, so they all see the
   * same cause — <b>across all three paths</b>, since a raw or durable listener consumes the same
   * arrival for the same reason. The scope is one per delivery, because on the live path each
   * listener's delivery runs on its own lane, and it is unwound when that delivery returns —
   * including when the listener throws, since {@code with} restores in a {@code finally} — which is
   * what keeps a stale parent off the next frame on a worker thread that is reused for the life of
   * the process.
   *
   * <p><b>And inside the frame's call chain</b> ({@link #chainOf}, qits-2694), with the same
   * per-delivery scope and the same unwinding: an event or a REST call a listener makes carries the origin trace
   * id and the on-behalf-of subject of the event it is handling.
   *
   * <p>Typed listeners are called before raw ones; see the class javadoc for why that is a decision
   * rather than an ordering that happened.
   */
  public void dispatch(String text) {
    route(text, (listener, delivery) -> delivery.run());
  }

  /**
   * The live path (qits-2843): route one frame now, in the order frames arrive, and queue each
   * wanting listener's delivery on <b>that listener's own lane</b>. A lane runs one delivery at a
   * time, in the order they were queued, so a listener sees its frames in stream order and never
   * two at once — while a different listener's lane runs beside it, so one slow listener holds back
   * nobody but itself.
   *
   * <p>The caller must call this in stream order and one frame at a time, which is what {@link
   * EventStreamSubscriber}'s routing chain does. Routing itself runs no listener body: it reads the
   * frame and asks raw and durable listeners for their {@code signatures()}, and nothing else.
   *
   * <p>What per-listener lanes give up is ordering <em>between</em> listeners: "typed, raw,
   * durable" is the order deliveries are queued in, and a call order only on {@link #dispatch}.
   * Two listeners on one frame no longer run one after the other, so neither may assume the other
   * has seen it.
   */
  public void offer(String text) {
    Context frameContext = vertx.getOrCreateContext();
    route(text, (listener, delivery) -> laneOf(listener).submit(frameContext, delivery));
  }

  /** How one listener's delivery of one frame is run: now, or on its lane. */
  @FunctionalInterface
  private interface Delivery {
    void to(Object listener, Runnable delivery);
  }

  /**
   * Route one frame and hand each listener's delivery to {@code delivery}, typed first, raw second,
   * durable last. Each delivery runs inside the frame's {@link CausationScope} and call chain of its
   * own, established when it runs and unwound after it — the same cause and chain for every listener
   * on the frame, and nothing left behind on a worker thread that is reused for the life of the
   * process.
   */
  private void route(String text, Delivery delivery) {
    EventFrame frame;
    try {
      frame = CanonicalJson.frame(text);
    } catch (RuntimeException e) {
      LOG.warnf("dropped an unreadable frame [%s]: %s", describe(text), e.getMessage());
      return;
    }
    List<QitsEventListener<?>> listeners = bySignature.get(frame.name());
    List<QitsRawEventListener> raw = rawListenersFor(frame.name());
    List<QitsDurableEventListener> durable = durableListenersFor(frame.name());
    if (listeners == null && raw.isEmpty() && durable.isEmpty()) {
      // Ordinary: the server may broadcast more than was asked for, and a subscription set is a
      // filter rather than a promise.
      LOG.debugf("no listener for signature %s", frame.name());
      return;
    }
    UUID cause = causeOf(frame);
    ChainContext chain = chainOf(frame);
    if (listeners != null) {
      for (QitsEventListener<?> listener : listeners) {
        delivery.to(listener, scoped(cause, chain, () -> deliverTyped(frame, listener)));
      }
    }
    for (QitsRawEventListener listener : raw) {
      delivery.to(listener, scoped(cause, chain, () -> deliverRaw(frame, listener)));
    }
    for (QitsDurableEventListener listener : durable) {
      // The funnel decides, not this loop, and it never throws: a listener's failure is reported
      // rather than raised, so the event stays owed for the catch-up sweep instead of taking the
      // lane or the other listeners down. A live frame is one of two ways an event can arrive.
      delivery.to(listener, scoped(cause, chain, () -> funnel.offer(listener, frame)));
    }
  }

  private static Runnable scoped(UUID cause, ChainContext chain, Runnable body) {
    return () -> CausationScope.with(cause, () -> ChainContext.with(chain, body));
  }

  @SuppressWarnings("unchecked")
  private static void deliverTyped(EventFrame frame, QitsEventListener<?> listener) {
    try {
      QitsEvent event = (QitsEvent) CanonicalJson.payloadTo(frame.payload(), listener.eventType());
      ((QitsEventListener<QitsEvent>) listener).onEvent(event);
    } catch (Exception e) {
      LOG.errorf(e, "listener %s failed on %s", listener.getClass().getName(), frame.name());
    }
  }

  /** Same containment as the typed path, and for the same reason: one listener's throw is its own. */
  private static void deliverRaw(EventFrame frame, QitsRawEventListener listener) {
    try {
      listener.onFrame(frame);
    } catch (Exception e) {
      LOG.errorf(e, "raw listener %s failed on %s", listener.getClass().getName(), frame.name());
    }
  }

  private Lane laneOf(Object listener) {
    return lanes.computeIfAbsent(listener, ignored -> new Lane(listener.getClass().getName()));
  }

  /**
   * One listener's live queue: each delivery is a link in a future chain and starts only once the
   * one before it has completed, so the listener's deliveries never overlap and never overtake one
   * another. {@code transform} runs on failure as well as success, so a delivery that threw past
   * its containment — it never should — costs that frame alone and does not wedge the lane. What
   * does hold a lane is a listener that never returns, and it holds that lane only.
   *
   * <p>Each delivery runs on a worker, on the duplicated context the connector made for its frame.
   */
  static final class Lane {

    private final String owner;

    private Future<Void> tail = Future.succeededFuture();

    Lane(String owner) {
      this.owner = owner;
    }

    synchronized void submit(Context frameContext, Runnable delivery) {
      tail =
          tail.transform(
              previous ->
                  frameContext.executeBlocking(
                      () -> {
                        delivery.run();
                        return null;
                      },
                      false));
      tail.onFailure(
          failure -> LOG.errorf(failure, "delivery to %s failed past its containment", owner));
    }
  }

  /** The raw listeners that want this signature right now — asked of each one, per frame. */
  private List<QitsRawEventListener> rawListenersFor(String name) {
    if (rawListeners.isEmpty()) {
      return List.of();
    }
    List<QitsRawEventListener> wanting = new ArrayList<>(rawListeners.size());
    for (QitsRawEventListener listener : rawListeners) {
      Set<String> wanted = wantedBy(listener::signatures, listener);
      if (wanted.contains(QitsRawEventListener.ALL) || wanted.contains(name)) {
        wanting.add(listener);
      }
    }
    return wanting;
  }

  /** The durable listeners that want this signature right now — asked of each one, per frame. */
  private List<QitsDurableEventListener> durableListenersFor(String name) {
    if (durableListeners.isEmpty()) {
      return List.of();
    }
    List<QitsDurableEventListener> wanting = new ArrayList<>(durableListeners.size());
    for (QitsDurableEventListener listener : durableListeners) {
      Set<String> wanted = wantedBy(listener::signatures, listener);
      if (wanted.contains(QitsRawEventListener.ALL) || wanted.contains(name)) {
        wanting.add(listener);
      }
    }
    return wanting;
  }

  /** Every raw listener's current set, in bean order. */
  private List<Set<String>> rawWants() {
    List<Set<String>> wants = new ArrayList<>(rawListeners.size());
    for (QitsRawEventListener listener : rawListeners) {
      wants.add(wantedBy(listener::signatures, listener));
    }
    return wants;
  }

  /** Every durable listener's current set, in bean order. */
  private List<Set<String>> durableWants() {
    List<Set<String>> wants = new ArrayList<>(durableListeners.size());
    for (QitsDurableEventListener listener : durableListeners) {
      wants.add(wantedBy(listener::signatures, listener));
    }
    return wants;
  }

  /**
   * What one listener wants, contained. A {@code signatures()} that throws or answers null costs
   * that listener the frame (or its place in the subscribe set) and costs nobody else anything — the
   * same trade the delivery loops make, one question earlier.
   *
   * <p>Shared by the raw and durable seams because it is the same question with the same containment
   * either side of it; the {@code owner} is carried only so the log names the bean that misbehaved.
   */
  private static Set<String> wantedBy(Supplier<Set<String>> signatures, Object owner) {
    try {
      Set<String> wanted = signatures.get();
      return wanted == null ? Set.of() : wanted;
    } catch (Exception e) {
      LOG.errorf(e, "listener %s could not name its signatures", owner.getClass().getName());
      return Set.of();
    }
  }

  /**
   * The call chain a listener of {@code frame} runs in (qits-2694): the frame's own {@code
   * originTraceId} and {@code onBehalfOf}, so a call or an event the listener makes inherits the
   * chain of the event that caused it. Null — no scope, so an outgoing call falls back to its span —
   * when the frame carries no well-formed origin: an event published outside any chain, by an older
   * library, or before qits-events stored the field. A malformed on-behalf-of is dropped, never
   * echoed onward, exactly as the inbound HTTP rule drops one.
   *
   * <p>The values are honoured as they arrive because only a service can have stated them: the bus
   * publish at qits-events is {@code qits:system} only, and its manual create takes neither field.
   */
  static ChainContext chainOf(EventFrame frame) {
    String origin = ChainContext.parseOrigin(frame.originTraceId());
    if (origin == null) {
      return null;
    }
    return new ChainContext(origin, ChainContext.parseOnBehalfOf(frame.onBehalfOf()));
  }

  /**
   * The arriving event's id as a {@link UUID}, or null if it is not one.
   *
   * <p>The frame's {@code id} is a {@link String} — qits-events' column is a {@code varchar(255)}
   * with no format promise attached — and this is the one place in the module that has to make a
   * UUID of it. <b>Unparseable means "no cause", not "drop the frame".</b> Dropping an event is a
   * designed failure here; refusing to dispatch over an id format is not, and a throw out of this
   * method would take out every listener on the frame for the sake of a field none of them read.
   */
  static UUID causeOf(EventFrame frame) {
    if (frame.id() == null) {
      return null;
    }
    try {
      return UUID.fromString(frame.id());
    } catch (IllegalArgumentException notAUuid) {
      LOG.debugf("frame id %s is not a uuid; dispatching %s with no cause", frame.id(), frame.name());
      return null;
    }
  }

  /**
   * Name the frame that could not be read, if anything about it can still be named.
   *
   * <p>Deliberately a <em>second, untyped</em> read rather than a substring of the text: a frame
   * that is well-formed JSON but will not bind to {@link EventFrame} — precisely what a missing
   * native-image registration looks like, since {@code readTree} needs no reflection while binding
   * to a record does — still yields its {@code name} and {@code id}. That is the whole difference
   * between "qits-events sent something this version does not understand" and "this build cannot
   * read its own contract", and it is knowable at the moment of the failure or not at all.
   *
   * <p>The frame's own text is never logged. It is another service's data of unbounded size, and
   * the two identifiers are what a person needs to go look the event up in the event log.
   */
  private static String describe(String text) {
    try {
      JsonNode node = CanonicalJson.parse(text);
      JsonNode name = node.get("name");
      JsonNode id = node.get("id");
      if (name != null || id != null) {
        return (name == null ? "?" : name.asText()) + " " + (id == null ? "?" : id.asText());
      }
    } catch (RuntimeException e) {
      // Not JSON at all. There is no identity to report, and the text is not ours to put in a log.
    }
    return "unidentifiable";
  }
}
