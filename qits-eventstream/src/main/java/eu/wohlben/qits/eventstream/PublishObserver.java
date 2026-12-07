package eu.wohlben.qits.eventstream;

import java.util.UUID;

/**
 * Told about every {@link QitsEventBus#publish} call, before anything else happens to the event. A
 * TEST seam (qits-3313): it lets a consumer's suite ask "which events did this action publish?"
 * without a stub qits-events, and it works with the module dark ({@code
 * qits.eventstream.enabled=false}), which is the posture every consumer's {@code %test} profile
 * takes — so the observer is called <em>before</em> the enabled check, not after a delivery.
 *
 * <p>The ready-made implementation is {@code PublishedEvents} in the {@code
 * qits-eventstream-contracts} kit, which consumers add at test scope. <b>No bean of this type
 * exists in production</b>, and the bus does nothing extra when none does: with no observer bean
 * the lookup is an unsatisfied {@code Instance} and the loop runs zero times.
 *
 * <p>An observer runs on the publishing thread, inside the caller's transaction and scopes, so it
 * must be quick and must not publish. A throw is logged at WARN by the bus and costs nothing else:
 * the remaining observers are still called and the event is still published.
 */
public interface PublishObserver {

  /**
   * One event handed to {@link QitsEventBus#publish(QitsEvent, UUID)}.
   *
   * @param event the event, exactly as published
   * @param parentEventId the cause the bus resolved — the explicit argument when there was one,
   *     else {@link CausationScope#current()}; null for a chain root
   */
  void published(QitsEvent event, UUID parentEventId);
}
