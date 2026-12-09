package eu.wohlben.qits.eventstream.control;

import eu.wohlben.qits.eventstream.EventStreamBearer;
import eu.wohlben.qits.eventstream.QitsRawEventListener;
import eu.wohlben.qits.http.QitsHttpClients;
import io.opentelemetry.api.OpenTelemetry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.StringJoiner;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;

/**
 * Reading the log back — the other half of {@link EventsPublisher}, and the machinery behind
 * catch-up.
 *
 * <p>Two questions, both answered by {@code GET {qits.events.url}/events/api/events}:
 *
 * <ul>
 *   <li>{@link #after} — the next page of events <b>strictly after</b> a cursor, in the order the
 *       log <b>stored</b> them ({@code order=stored}). This is what a watermark is paged forward
 *       with. It was {@code order=asc}, by the publisher's {@code occurredAt}, until qits-3633: a
 *       publisher's outbox stores a retried row with its original instant minutes after rows that
 *       happened later, so an {@code occurredAt} watermark had already read past it and the row was
 *       never offered — four verdicts on 2026-12-09. Storage order is the order rows become
 *       readable in, so nothing can land behind a watermark on it.
 *   <li>{@link #newest} — the single newest matching event, which is where a consumer that has never
 *       run starts. Descending with {@code limit=1}, the reading the route has always answered.
 * </ul>
 *
 * <p>The cursor is the <b>id of the last row handled</b>: the log resolves where that row was stored
 * and resumes after it, so the watermark needs nothing but the id it already keeps (an existing
 * watermark carries on without a migration). The log also holds back rows stored in its last few
 * seconds, so an insert that commits late cannot be paged past either.
 *
 * <p><b>A failure is {@link Unavailable} and never an empty page.</b> The distinction is
 * load-bearing: an empty page means the consumer has reached the head of the log and its watermark
 * may advance, while an unreachable log means nothing at all was learned and the watermark must stay
 * where it is. Returning an empty list for both would let one outage settle every event that
 * occurred during it.
 *
 * <p>The client is pinned to HTTP/1.1 and is an instance field for the two reasons {@link
 * EventsPublisher} spells out — a body-carrying {@code h2c} upgrade delivers twice, and a static
 * {@code HttpClient} is built into a native image's heap.
 */
@ApplicationScoped
public class EventsQuery {

  private static final Logger LOG = Logger.getLogger(EventsQuery.class);

  /** The list route under {@code qits.events.url}, which is a bare scheme+host+port. */
  static final String EVENTS_PATH = "/events/api/events";

  /**
   * The read deadline. A constant rather than a config key, like the connect timeout beside it:
   * nothing waits on this call — it runs on the scheduler's thread — so the only thing the number
   * has to do is stop a hung read from holding the next tick out, and no environment has a reason to
   * want a different one.
   */
  private static final Duration READ_TIMEOUT = Duration.ofSeconds(10);

  /** The log could not be read this time. Not an answer about events, an answer about the network. */
  public static class Unavailable extends RuntimeException {
    Unavailable(String message) {
      super(message);
    }

    Unavailable(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /**
   * Wrapped through {@link QitsHttpClients} (qits-1198): a read from qits-events is a
   * service-to-service call like any other, so it opens a CLIENT span and carries {@code
   * X-Qits-Caller} beside the bearer. The caller header is diagnostic only; the bearer — the
   * service's own, from {@link EventStreamBearer} (qits-1328) — is what qits-events authorizes on.
   * With no bearer the read is not made and is {@link Unavailable}, which leaves the watermark where
   * it is: nothing was learned about the log.
   *
   * <p>The wrapper also applies qits-http-core's switchover retry (qits-428), with nothing configured
   * here: this call is a GET, idempotent, so a connection that failed before sending, a reset before
   * the response, and a {@code 502}/{@code 503}/{@code 504} carrying {@code Retry-After} are all
   * sent again within the policy's budget. A request timeout is not. The outcome below is classified
   * from the last attempt, exactly as from a single one; README, "Crossing the edge".
   */
  private final HttpClient client;

  /** Who the read says it is. Package-private and settable for the hand-built path, see below. */
  EventStreamBearer bearer;

  /**
   * For a consumer that builds this class by hand instead of letting CDI inject it, as several
   * consumer-pact probes across the estate do — {@code new EventsQuery()}, then a package-private
   * field set directly. Kept public and working rather than broken by this change: equivalent to
   * {@code EventsQuery(QitsHttpClients.of(OpenTelemetry.noop(), null))}, no span, no caller
   * header, and the standard retry policy (which never retries a loopback target).
   *
   * <p>A hand-built query has <b>no bearer</b> and so reads nothing until {@link #bearer} is set (as
   * the contracts kit's {@code ContractProbe} does): failing closed is the only default there is.
   */
  public EventsQuery() {
    this(QitsHttpClients.of(OpenTelemetry.noop(), null), Unbuilt.BEARER);
  }

  @Inject
  EventsQuery(QitsHttpClients clients, EventStreamBearer bearer) {
    this.bearer = bearer;
    this.client =
        clients.wrap(
            HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .build());
  }

  @ConfigProperty(name = "qits.events.url")
  String eventsUrl;

  /** The log's storage order — see the class comment for why a watermark must not use {@code asc}. */
  static final String STORED = "stored";

  /**
   * The next page of events after {@code cursor}, in the order the log stored them.
   *
   * @param names the event names to filter by; {@code "*"} anywhere in it means no filter at all
   * @param cursor the id of the last row handled, to resume after, or null to start at the first
   *     row the log stored
   */
  EventPage after(Collection<String> names, String cursor, int limit) {
    StringBuilder query = new StringBuilder("?order=" + STORED + "&limit=").append(limit);
    appendNames(query, names);
    if (cursor != null && !cursor.isBlank()) {
      query.append("&cursor=").append(encode(cursor));
    }
    return CanonicalJson.page(get(query.toString()));
  }

  /**
   * The newest event matching {@code names}, or null when the log holds none.
   *
   * <p>Where a consumer that has never run begins: at the head, not at the epoch. Null is the empty
   * log, and the two are the same place — a consumer with nothing behind it has nothing to skip.
   */
  EventFrame newest(Collection<String> names) {
    StringBuilder query = new StringBuilder("?limit=1");
    appendNames(query, names);
    List<EventFrame> events = CanonicalJson.page(get(query.toString())).events();
    return events == null || events.isEmpty() ? null : events.get(0);
  }

  /**
   * The {@code ?name=A,B} filter, which is one comma-separated parameter rather than a repeated one
   * — the log's own spelling. {@code "*"} is not a name the log knows; it means "no filter", so the
   * parameter is left off entirely.
   */
  private static void appendNames(StringBuilder query, Collection<String> names) {
    if (names == null || names.isEmpty() || names.contains(QitsRawEventListener.ALL)) {
      return;
    }
    StringJoiner joined = new StringJoiner(",");
    for (String name : names) {
      if (name != null && !name.isBlank()) {
        joined.add(name.trim());
      }
    }
    if (joined.length() > 0) {
      query.append("&name=").append(encode(joined.toString()));
    }
  }

  private String get(String query) {
    URI target = URI.create(base() + EVENTS_PATH + query);
    String authorization;
    try {
      authorization = bearer.authorization().await().atMost(READ_TIMEOUT);
    } catch (RuntimeException e) {
      // Fail closed: no token, no request. The bearer has already logged which client is missing.
      throw new Unavailable("did not read " + target + ": " + e.getMessage(), e);
    }
    HttpResponse<String> response;
    try {
      HttpRequest request =
          HttpRequest.newBuilder(target)
              .timeout(READ_TIMEOUT)
              .header("Accept", "application/json")
              .header("Authorization", authorization)
              .GET()
              .build();
      response = client.send(request, HttpResponse.BodyHandlers.ofString());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new Unavailable("interrupted reading " + target);
    } catch (Exception e) {
      throw new Unavailable("could not read " + target + ": " + e, e);
    }
    if (CredentialRefusal.isCredentialStatus(response.statusCode())) {
      CredentialRefusal.report("a read of the event log", target, response.statusCode());
    }
    if (response.statusCode() != 200) {
      // A 400 here is this client's bug — a malformed cursor, an order the log does not know — and
      // a 5xx is the log's. Neither is an answer about events, so both leave the watermark alone.
      throw new Unavailable(target + " answered " + response.statusCode());
    }
    LOG.debugf("read %s", target);
    return response.body();
  }

  /** As in {@link EventsPublisher}: the configured url is a bare origin, and a trailing slash is tolerated. */
  private String base() {
    String url = eventsUrl.trim();
    return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
  }

  private static String encode(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }
}
