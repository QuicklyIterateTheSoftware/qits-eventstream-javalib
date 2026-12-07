package eu.wohlben.qits.eventstream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.util.TypeLiteral;
import java.lang.annotation.Annotation;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The publish observer seam (qits-3313) on a bus built by hand, with the module DARK — the posture
 * of every consumer's {@code %test} profile, and the reason observers are told before the enabled
 * check. No CDI here: with {@code enabled=false} the bus touches neither its publisher nor its
 * outbox, so a hand-built one is the whole arrangement. The delivered half — an enabled bus whose
 * observer throws still PUTs — is {@code control/PublishObserverDeliveryTest}.
 */
class PublishObserverTest {

  record Happened(UUID eventId, Instant occurredAt) implements QitsEvent {}

  static final UUID CAUSE = UUID.fromString("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  static final UUID EXPLICIT = UUID.fromString("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb");

  /** What one observer saw: the event and the parent the bus resolved. */
  record Seen(QitsEvent event, UUID parent) {}

  static QitsEventBus darkBus(PublishObserver... observers) {
    QitsEventBus bus = new QitsEventBus();
    bus.enabled = false;
    bus.observers = new FixedInstance<>(List.of(observers));
    return bus;
  }

  @Test
  void aDarkBusStillTellsItsObserverWithTheResolvedParent() {
    List<Seen> seen = new ArrayList<>();
    QitsEventBus bus = darkBus((event, parent) -> seen.add(new Seen(event, parent)));
    Happened root = new Happened(UUID.randomUUID(), Instant.EPOCH);
    Happened scoped = new Happened(UUID.randomUUID(), Instant.EPOCH);
    Happened explicit = new Happened(UUID.randomUUID(), Instant.EPOCH);

    bus.publish(root);
    CausationScope.with(CAUSE, () -> bus.publish(scoped));
    CausationScope.with(CAUSE, () -> bus.publish(explicit, EXPLICIT));

    assertEquals(
        List.of(new Seen(root, null), new Seen(scoped, CAUSE), new Seen(explicit, EXPLICIT)),
        seen,
        "outside a scope a root, inside one the scope, and an explicit argument wins");
  }

  @Test
  void aThrowingObserverCostsNothingToTheObserversAfterIt() {
    List<Seen> seen = new ArrayList<>();
    QitsEventBus bus =
        darkBus(
            (event, parent) -> {
              throw new IllegalStateException("observer bug");
            },
            (event, parent) -> seen.add(new Seen(event, parent)));
    Happened event = new Happened(UUID.randomUUID(), Instant.EPOCH);

    bus.publish(event);

    assertEquals(List.of(new Seen(event, null)), seen);
  }

  /**
   * A bus a consumer built without CDI — an anonymous subclass in a unit test — has no {@code
   * Instance} at all. That reads as "no observers", never as a NullPointerException out of a method
   * that promises not to throw.
   */
  @Test
  void aBusBuiltWithoutCdiHasNoObserversAndDoesNotThrow() {
    QitsEventBus bus = new QitsEventBus() {};
    bus.enabled = false;

    bus.publish(new Happened(UUID.randomUUID(), Instant.EPOCH));

    assertNull(bus.observers);
  }

  /** The smallest {@link Instance}: a fixed list, iterated. Nothing else is asked of it. */
  record FixedInstance<T>(List<T> beans) implements Instance<T> {

    @Override
    public Iterator<T> iterator() {
      return beans.iterator();
    }

    @Override
    public T get() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Instance<T> select(Annotation... qualifiers) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <U extends T> Instance<U> select(Class<U> subtype, Annotation... qualifiers) {
      throw new UnsupportedOperationException();
    }

    @Override
    public <U extends T> Instance<U> select(TypeLiteral<U> subtype, Annotation... qualifiers) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isUnsatisfied() {
      return beans.isEmpty();
    }

    @Override
    public boolean isAmbiguous() {
      return beans.size() > 1;
    }

    @Override
    public void destroy(T instance) {}

    @Override
    public Handle<T> getHandle() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Iterable<? extends Handle<T>> handles() {
      throw new UnsupportedOperationException();
    }
  }
}
