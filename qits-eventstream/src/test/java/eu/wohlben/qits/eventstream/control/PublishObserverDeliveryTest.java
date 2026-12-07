package eu.wohlben.qits.eventstream.control;

import static org.junit.jupiter.api.Assertions.assertEquals;

import eu.wohlben.qits.eventstream.PublishObserver;
import eu.wohlben.qits.eventstream.QitsEvent;
import eu.wohlben.qits.eventstream.QitsEventBus;
import eu.wohlben.qits.eventstream.control.TestEvents.ThingHappened;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

/**
 * The publish observer seam (qits-3313) on an ENABLED bus, through CDI: observer beans are found by
 * the bus's {@code Instance<PublishObserver>}, and one that throws costs neither the other observer
 * nor the delivery — the PUT still reaches qits-events. The dark half is {@code
 * PublishObserverTest}.
 *
 * <p>The observers are alternatives selected by this profile only, so every other class of the
 * suite still runs the production shape: no observer bean at all.
 */
@QuarkusTest
@TestProfile(PublishObserverDeliveryTest.Observed.class)
@WithTestResource(StubEventsServer.class)
class PublishObserverDeliveryTest extends EventstreamTestSupport {

  public static class Observed implements QuarkusTestProfile {
    @Override
    public Set<Class<?>> getEnabledAlternatives() {
      return Set.of(Throwing.class, Recording.class);
    }
  }

  @Alternative
  @ApplicationScoped
  public static class Throwing implements PublishObserver {
    @Override
    public void published(QitsEvent event, UUID parentEventId) {
      throw new IllegalStateException("an observer with a bug");
    }
  }

  @Alternative
  @ApplicationScoped
  public static class Recording implements PublishObserver {
    private final List<String> ids = new CopyOnWriteArrayList<>();

    /** Through a method, never the field: the injected reference is a client proxy. */
    public List<String> ids() {
      return ids;
    }

    @Override
    public void published(QitsEvent event, UUID parentEventId) {
      ids.add(event.eventId().toString());
    }
  }

  @Inject QitsEventBus bus;
  @Inject Recording recording;

  @Test
  void aThrowingObserverStopsNeitherTheOtherObserverNorTheDelivery() {
    StubEventsServer.answerWith(201);
    recording.ids().clear();
    ThingHappened event = new ThingHappened("shipped", 1, T0);

    bus.publish(event);

    String id = event.eventId().toString();
    assertEquals(List.of(id), recording.ids(), "the other observer was told");
    assertEquals(1, StubEventsServer.puts().size(), "and the event was delivered");
    assertEquals(id, StubEventsServer.puts().get(0).id());
    assertEquals(0, outboxCount(), "inline, so nothing was queued");
  }
}
