package eu.wohlben.qits.eventstream.consumertest;

import static org.junit.jupiter.api.Assertions.assertEquals;

import eu.wohlben.qits.eventstream.QitsEvent;
import eu.wohlben.qits.eventstream.QitsEventBus;
import eu.wohlben.qits.eventstream.contracts.PublishedEvents;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The kit's {@link PublishedEvents} seen the way a consuming service sees it (qits-3313): the
 * contracts kit is a test-scope dependency of this application, its bean is discovered from the
 * kit's own Jandex index, and the bus tells it about every publish. Same test resources as {@link
 * PublisherDefaultTest}, so both run in one application.
 */
@QuarkusTest
@WithTestResource(EmbeddedStore.class)
@WithTestResource(RecordingEventsServer.class)
class PublishedEventsTest {

  static final Instant AT = Instant.parse("2026-12-07T12:00:00Z");

  record Zebra(UUID eventId, Instant occurredAt) implements QitsEvent {}

  record Aardvark(UUID eventId, Instant occurredAt) implements QitsEvent {}

  @Inject QitsEventBus bus;

  @Inject PublishedEvents published;

  @Test
  void oneWindowAnswersTheDistinctNamesSortedIncludingAnotherThreads() throws Exception {
    published.start();
    bus.publish(new Zebra(UUID.randomUUID(), AT));
    bus.publish(new Aardvark(UUID.randomUUID(), AT));
    bus.publish(new Zebra(UUID.randomUUID(), AT));
    Thread other = Thread.ofPlatform().start(() -> bus.publish(new Aardvark(UUID.randomUUID(), AT)));
    other.join();

    assertEquals(List.of("Aardvark", "Zebra"), published.stop());
  }

  @Test
  void outsideAWindowNothingIsKept() {
    published.stop();
    bus.publish(new Zebra(UUID.randomUUID(), AT));
    assertEquals(List.of(), published.stop(), "no window was open");

    published.start();
    assertEquals(List.of(), published.stop(), "an event before start does not count");
  }
}
