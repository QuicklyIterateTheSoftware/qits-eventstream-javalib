package eu.wohlben.qits.eventstream.control;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import eu.wohlben.qits.eventstream.control.TestEvents.OtherThingListener;
import eu.wohlben.qits.eventstream.control.TestEvents.SerialProbeListener;
import eu.wohlben.qits.eventstream.control.TestEvents.ThingHappened;
import eu.wohlben.qits.eventstream.control.TestEvents.ThingListener;
import io.quarkus.test.common.WithTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The listening half, against a real socket: the frame that goes out at connect, the routing of
 * what comes back, and what happens when the far side goes away.
 *
 * <p>The subscriber dials on {@code StartupEvent}, so by the time a test runs the connection is
 * already up and the subscribe frame already sent — which is the honest arrangement, because "does
 * it subscribe when the application starts" is the question, not "does it subscribe when a test
 * calls a method". The stub's ephemeral port reaches the application through {@link
 * StubEventsServer}'s config override for exactly that reason: it has to be config before Quarkus
 * boots, not a parameter afterwards.
 */
@QuarkusTest
@WithTestResource(StubEventsServer.class)
class EventStreamSubscriberTest {

  private static final Duration PATIENCE = Duration.ofSeconds(10);

  /**
   * The union every listener bean in this suite adds up to, with the recording raw listeners
   * disarmed (their default, and re-asserted by their own suite's teardown). Shared by the two cases
   * below so that adding a listener is one edit rather than two.
   */
  static final List<String> SUBSCRIPTION =
      List.of("OtherThingHappened", "QuietlyHappened", TestEvents.RAW_ONLY_SIGNATURE, "ThingHappened");

  static final String SUBSCRIBE_FRAME =
      "{\"subscribe\":[\"OtherThingHappened\",\"QuietlyHappened\",\"RawOnlyHappened\",\"ThingHappened\"]}";

  @Inject EventStreamSubscriber subscriber;
  @Inject EventDispatcher dispatcher;
  @Inject ThingListener things;
  @Inject OtherThingListener otherThings;
  @Inject SerialProbeListener serial;

  @BeforeEach
  void resetListeners() {
    things.reset();
    otherThings.reset();
    serial.reset();
    await(subscriber::connected, "the stream to be up");
  }

  @Test
  void theSubscriptionSetIsEveryRegisteredListenersSignature() {
    // Derived from the beans, sorted, and identical to what dispatch will actually route — one
    // derivation, so a listener cannot be subscribed for and then not delivered to. What goes on
    // the wire is asserted where it goes on the wire, in the reconnect case below.
    //
    // Two entries are load-bearing, one per seam. QuietlyHappened's typed listener and
    // RawOnlyHappened's raw one are both injected nowhere, which is what a real consumer's listener
    // looks like, so this line is also the assertion that ArC's unused-bean removal leaves a bean
    // reached only through Instance<QitsEventListener<?>> — or Instance<QitsRawEventListener> —
    // alone. And RawOnlyHappened is a name no eventType() produces, so its presence is what makes
    // this a union rather than the typed set with a longer comment.
    assertEquals(SUBSCRIPTION, dispatcher.signatures());
    assertEquals(SUBSCRIBE_FRAME, CanonicalJson.subscribeFrame(dispatcher.signatures()));
  }

  @Test
  void aBroadcastReachesTheListenerForItsSignatureWithADeserializedPayload() {
    Instant when = Instant.parse("2026-07-31T12:46:03Z");
    StubEventsServer.broadcast(
        frame("ThingHappened", when, CanonicalJson.payload(new ThingHappened("shipped", 7, when))));

    await(() -> !things.received().isEmpty(), "the listener to be called");
    ThingHappened received = things.received().get(0);
    assertEquals("shipped", received.what());
    assertEquals(Integer.valueOf(7), received.count());
    assertEquals(when, received.at());
    assertEquals(List.of(), otherThings.received(), "the other listener must not see it");
  }

  @Test
  void aSignatureNobodyListensForIsDroppedRatherThanFatal() {
    StubEventsServer.broadcast(frame("SomethingElseEntirely", Instant.now(), "{}"));
    // …and the stream is still usable afterwards, which is the actual claim.
    Instant when = Instant.parse("2026-07-31T12:46:03Z");
    StubEventsServer.broadcast(
        frame("ThingHappened", when, CanonicalJson.payload(new ThingHappened("still here", 1, when))));

    await(() -> !things.received().isEmpty(), "the stream to survive an unknown signature");
    assertEquals("still here", things.received().get(0).what());
  }

  /**
   * qits-2843: each listener sees a connection's frames one at a time and in stream order, on a lane
   * of its own. The probe is held inside the first frame, which is what gave the connector's old
   * unordered hand-off room to run the rest beside it and ahead of it; the third throws, which must
   * cost that frame and not the lane behind it. Meanwhile the recorder, a second listener on the
   * same frames, must get every one of them — a held listener holds back only itself.
   */
  @Test
  void eachListenerHandlesFramesInStreamOrderNeverAtOnceAndUnheldByAnother() {
    List<String> sent = List.of("f0", "f1", "f2", "f3", "f4", "f5", "f6", "f7");
    serial.arm("f0", "f2");
    try {
      Instant when = Instant.parse("2026-11-29T21:00:00Z");
      for (String what : sent) {
        StubEventsServer.broadcast(
            frame("ThingHappened", when, CanonicalJson.payload(new ThingHappened(what, 1, when))));
      }

      // The probe is still inside f0, and the recorder is not waiting for it.
      await(() -> things.received().size() == sent.size(), "the recorder to see every frame");
      assertEquals(sent, things.received().stream().map(ThingHappened::what).toList());
      assertEquals(List.of(), serial.order(), "the held listener must still be inside f0");
      assertEquals(1, serial.insideNow(), "only f0 may be inside the held listener");
    } finally {
      serial.release();
    }

    await(() -> serial.order().size() == sent.size(), "every frame to reach the probe");
    assertEquals(sent, serial.order(), "frames must be handled in the order they were sent");
    assertEquals(1, serial.mostAtOnce(), "two frames must never be inside onEvent at once");
  }

  /**
   * Dropped, and <b>loud about it</b>. The level is the assertion: this was a DEBUG, and a native
   * image that could not bind {@link EventFrame} at all therefore consumed every frame in silence
   * for as long as it ran. A frame the subscriber asked for and cannot read is a defect signal —
   * unlike an unknown signature above, which is ordinary traffic — so it has to arrive at a level
   * that is on by default. Capturing through JUL is what makes "on by default" the thing under test:
   * the handler sees what the logger's own level lets through, so a return to DEBUG fails here.
   */
  @Test
  void anUnreadableFrameIsDroppedWithAWarningThatNamesIt() {
    List<LogRecord> captured = new CopyOnWriteArrayList<>();
    Handler capture =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            captured.add(record);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    java.util.logging.Logger dispatcherLog =
        java.util.logging.Logger.getLogger(EventDispatcher.class.getName());
    dispatcherLog.addHandler(capture);
    try {
      // Well-formed JSON that will not bind: the frame still has an identity, and reporting it is
      // the difference between "the far side sent something odd" and "this build cannot read its
      // own contract".
      String id = UUID.randomUUID().toString();
      StubEventsServer.broadcast(
          "{\"id\":\"" + id + "\",\"name\":\"ThingHappened\",\"occurredAt\":\"not a timestamp\"}");
      StubEventsServer.broadcast("not json at all");

      Instant when = Instant.parse("2026-07-31T12:46:03Z");
      StubEventsServer.broadcast(
          frame(
              "ThingHappened", when, CanonicalJson.payload(new ThingHappened("still here", 1, when))));
      await(() -> !things.received().isEmpty(), "the stream to survive a garbage frame");

      // Waited for, not read once the good frame lands. Frames are dispatched in stream order now
      // (qits-2843), so the WARNs do precede the good frame; the wait stays because it asserts the
      // effect itself rather than leaning on that order (qits-2842 — under the old concurrent
      // dispatch, CI read the WARNs and found neither yet).
      await(() -> warnings(captured).size() >= 2, "both unreadable frames to be reported");
      List<String> warnings = warnings(captured);
      // Set-wise, not by index: the order is the ordering test's property, not this one's.
      assertEquals(2, warnings.size(), "both unreadable frames must be reported: " + warnings);
      assertTrue(
          warnings.stream().anyMatch(w -> w.contains("ThingHappened " + id)),
          "a frame that is JSON must be named: " + warnings);
      assertTrue(
          warnings.stream().anyMatch(w -> w.contains("unidentifiable")),
          "a frame that is not JSON has no identity to report: " + warnings);
    } finally {
      dispatcherLog.removeHandler(capture);
    }
  }

  /**
   * qits-events restarting, from this side: the socket closes and the subscriber has to come back
   * <b>and resubscribe</b> — the subscription set lives on the connection, so a reconnect that only
   * reconnected would be a stream that is up and deaf.
   */
  @Test
  void aDroppedStreamIsRedialledAndResubscribed() throws Exception {
    StubEventsServer.reset();
    StubEventsServer.dropStreams();

    String frame = StubEventsServer.awaitSubscribeFrame(PATIENCE);
    assertNotNull(frame, "expected a subscribe frame after the reconnect");
    assertEquals(SUBSCRIBE_FRAME, frame);
    await(subscriber::connected, "the stream to be back up");

    // And it is a working stream, not merely an open socket.
    Instant when = Instant.parse("2026-07-31T12:46:03Z");
    StubEventsServer.broadcast(
        frame("ThingHappened", when, CanonicalJson.payload(new ThingHappened("after", 1, when))));
    await(() -> !things.received().isEmpty(), "the reconnected stream to deliver");
    assertEquals("after", things.received().get(0).what());
  }

  /**
   * qits-1177: a stream that goes silent without closing — what a swarm VIP leaves behind when it
   * forgets an idle flow — is dropped and redialled, and the late close of the dropped one does not
   * open a second stream.
   */
  /**
   * qits-1328: the upgrade carries the service's own bearer from the real default bearer, and no
   * forwarded user/roles pair. Asked of a redial, because the first dial happened at startup — before
   * any test could clear the stub's record — and because the redial is the one that must reuse the
   * cached token rather than mint again.
   */
  @Test
  void theUpgradeCarriesTheServicesOwnBearerAndNoForwardedPair() {
    StubEventsServer.reset();
    int mintsBefore = StubEventsServer.tokenRequests();
    StubEventsServer.dropStreams();
    await(() -> !streamCallers().isEmpty() && subscriber.connected(), "the stream to be redialled");

    StubEventsServer.Caller upgrade = streamCallers().get(0);
    assertEquals("Bearer " + StubEventsServer.TOKEN, upgrade.authorization());
    assertNull(upgrade.user(), "no forwarded user beside the bearer");
    assertNull(upgrade.roles(), "no forwarded roles beside the bearer");
    assertEquals(mintsBefore, StubEventsServer.tokenRequests(), "a redial mints nothing");
  }

  /**
   * qits-1417: the edge refusing the upgrade's bearer is not a dropped stream. It is said at WARN,
   * naming the client to fix, and the subscriber keeps redialling, so the stream comes back by itself
   * once the credential is accepted again.
   */
  @Test
  void aRefusedUpgradeIsLoudAndTheStreamComesBackOnceAccepted() throws Exception {
    StubEventsServer.reset();
    CredentialRefusal.resetForTest();
    int before = CredentialRefusal.WARNINGS.get();
    List<LogRecord> captured = new CopyOnWriteArrayList<>();
    Handler capture =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            captured.add(record);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    java.util.logging.Logger refusalLog =
        java.util.logging.Logger.getLogger(CredentialRefusal.class.getName());
    refusalLog.addHandler(capture);
    try {
      StubEventsServer.rejectStreamsWith(401);
      StubEventsServer.dropStreams();
      await(() -> streamCallers().size() >= 3, "the refused upgrade to be redialled");
      assertTrue(!subscriber.connected(), "a refused upgrade is not a stream");
      assertEquals(before + 1, CredentialRefusal.WARNINGS.get(), "said once, not once per redial");
      List<String> warnings =
          captured.stream()
              .filter(r -> r.getLevel().intValue() >= Level.WARNING.intValue())
              .map(EventStreamSubscriberTest::rendered)
              .toList();
      assertEquals(1, warnings.size(), "one WARN for the refusal: " + warnings);
      assertTrue(warnings.get(0).contains("quarkus.oidc-client.qits"), warnings.get(0));
      assertTrue(warnings.get(0).contains("401"), warnings.get(0));
      assertTrue(warnings.get(0).contains(EventStreamSubscriber.STREAM_PATH), warnings.get(0));

      StubEventsServer.acceptStreams();
      String frame = StubEventsServer.awaitSubscribeFrame(PATIENCE);
      assertEquals(SUBSCRIBE_FRAME, frame, "the stream resubscribes once the bearer is accepted");
      await(subscriber::connected, "the stream to be back up");
    } finally {
      refusalLog.removeHandler(capture);
      StubEventsServer.acceptStreams();
      CredentialRefusal.resetForTest();
    }
  }

  private static List<StubEventsServer.Caller> streamCallers() {
    return StubEventsServer.callers().stream()
        .filter(caller -> caller.kind().equals("stream"))
        .toList();
  }

  @Test
  void aSilentStreamIsDroppedAndRedialled() throws Exception {
    StubEventsServer.reset();
    StubEventsServer.silenceStreams();

    String frame = StubEventsServer.awaitSubscribeFrame(PATIENCE);
    assertNotNull(frame, "expected a subscribe frame on a new stream after the silence");
    assertEquals(SUBSCRIBE_FRAME, frame);
    await(subscriber::connected, "the stream to be back up");

    Instant when = Instant.parse("2026-10-11T05:41:58Z");
    StubEventsServer.broadcast(
        frame("ThingHappened", when, CanonicalJson.payload(new ThingHappened("heard", 1, when))));
    await(() -> !things.received().isEmpty(), "the new stream to deliver");
    assertEquals("heard", things.received().get(0).what());

    // Pings keep the new stream alive past the limit, and the late close of the dropped one opens
    // no second stream: either would send another subscribe frame.
    assertNull(
        StubEventsServer.awaitSubscribeFrame(Duration.ofSeconds(4)), "no further redial expected");
    assertTrue(subscriber.connected());
  }

  private static List<String> warnings(List<LogRecord> captured) {
    return captured.stream()
        .filter(r -> r.getLevel().intValue() >= Level.WARNING.intValue())
        .map(EventStreamSubscriberTest::rendered)
        .toList();
  }

  /**
   * A handler sees the record before anything formats it — jboss-logging's {@code warnf} carries the
   * format string and its arguments separately — so the test has to do what a console handler would.
   */
  private static String rendered(LogRecord record) {
    Object[] params = record.getParameters();
    if (params == null || params.length == 0) {
      return String.valueOf(record.getMessage());
    }
    try {
      return String.format(record.getMessage(), params);
    } catch (RuntimeException notPrintf) {
      return record.getMessage() + " " + Arrays.toString(params);
    }
  }

  /** The shape qits-events pushes: the envelope plus the row's id. */
  private static String frame(String name, Instant occurredAt, String payload) {
    return CanonicalJson.canonicalize(
        new EventFrame(UUID.randomUUID().toString(), name, occurredAt, payload, null, null, null));
  }

  private static void await(BooleanSupplier condition, String what) {
    long deadline = System.nanoTime() + PATIENCE.toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      try {
        Thread.sleep(20);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    assertTrue(condition.getAsBoolean(), "timed out waiting for " + what);
  }
}
