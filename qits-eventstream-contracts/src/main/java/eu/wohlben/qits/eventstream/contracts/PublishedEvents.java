package eu.wohlben.qits.eventstream.contracts;

import eu.wohlben.qits.eventstream.PublishObserver;
import eu.wohlben.qits.eventstream.QitsEvent;
import jakarta.enterprise.context.ApplicationScoped;
import java.util.List;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Which events a piece of a consumer's test published, by name (qits-3313). The kit's {@link
 * PublishObserver}: a bean of this jar, so a {@code @QuarkusTest} that has the kit on its test
 * classpath simply injects it.
 *
 * <pre>{@code
 * @Inject PublishedEvents published;
 *
 * published.start();
 * service.release(request);
 * assertEquals(List.of("ReleaseApproved", "ReleaseStarted"), published.stop());
 * }</pre>
 *
 * <p>It answers from {@link QitsEvent#name()} — the wire name, the one a listener subscribes to —
 * as a sorted list of the distinct names published between {@link #start()} and {@link #stop()}.
 * The bus calls it before its enabled check, so it works in a {@code %test} profile that keeps the
 * module dark. Events published on another thread inside the window count: every method holds the
 * same monitor. Outside a window it keeps nothing, so an application-scoped instance cannot leak
 * one test's events into the next.
 *
 * <p>Test scope only, by construction: the kit is a {@code <scope>test</scope>} dependency, which is
 * why this class lives here and not in {@code qits-eventstream} — a production process has no
 * observer bean at all.
 */
@ApplicationScoped
public class PublishedEvents implements PublishObserver {

  private final TreeSet<String> names = new TreeSet<>();
  private boolean open;

  /** Opens a window, forgetting whatever an earlier one recorded. */
  public synchronized void start() {
    names.clear();
    open = true;
  }

  /**
   * Closes the window.
   *
   * @return the distinct names published inside it, sorted; empty if none were, or if no window
   *     was open
   */
  public synchronized List<String> stop() {
    List<String> seen = open ? List.copyOf(names) : List.of();
    open = false;
    names.clear();
    return seen;
  }

  @Override
  public synchronized void published(QitsEvent event, UUID parentEventId) {
    if (open) {
      names.add(event.name());
    }
  }
}
