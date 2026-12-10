# Wikimedia EventStreams: recentchange stream

- URLs:
  - https://stream.wikimedia.org/?doc (Swagger UI; OpenAPI JSON at https://stream.wikimedia.org/?spec, spec version 0.24.0)
  - https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service (fetched as raw wikitext; the User-Agent quote below is the rendered text of the translate-markup source)
  - https://www.mediawiki.org/wiki/API:Etiquette (User-Agent guidance, raw wikitext)
- Retrieved: 2026-12-09
- Note: wikitech and mediawiki.org are Wikimedia-owned but not on the official-docs-only allowlist; add a row there ("Wikimedia | stream.wikimedia.org spec, wikitech.wikimedia.org, mediawiki.org") before relying on these cards.

## Quotes
Spec, `since` parameter:
> "If given, this timestamp will be used as the historical starting position in each the requested streams."

Spec, interplay with resume:
> "This parameter is ignored if `Last-Event-ID` is set with offsets (or timestamps) for individual topic partition assignments, e.g. when resuming after a disconnect."

Wikitech, connection limit:
> "WMF's HTTP connection termination layer enforces a connection timeout of 15 minutes."

Wikitech, resume:
> "A good SSE / EventSource client should be able to automatically reconnect and begin consuming at the right location using the {{Mono|Last-Event-ID}} header."

mediawiki.org Etiquette, User-Agent policy:
> "API requests to Wikimedia wikis must include a meaningful User-Agent header."

## Findings
- URL: `https://stream.wikimedia.org/v2/stream/recentchange` (alias of `mediawiki.recentchange`). Observed live on 2026-12-09 (HTTP GET with a custom User-Agent): response starts with `:ok`, then frames of `event: message`, `id: [...]`, `data: {...}` (one JSON event per `data:` line).
- SSE `id` is a JSON array of Kafka topic, partition and offset-or-timestamp. Wikitech: ids always use timestamps in the multi-DC setup (less precise than offsets). **Measured 2026-12-10 (M5 design review, `docs/evidence/m5/review-probes/`), correcting "may re-deliver":** the id's timestamp is the delivering event's Kafka timestamp + 1 ms and a resume starts at the first event with a timestamp >= it, so a resume *skips* a same-millisecond sibling or a late event after the cut and re-delivers nothing before it. A client must subtract a lookback from each `timestamp` entry and dedupe on `meta.id` (the field is documented as "Unique ID of this event"; exactly-once is not stated).
- `since`: integer UTC ms epoch or anything `Date.parse()` accepts, ignored if no matching offsets exist; history is about 7 to 31 days ("likely"), not indefinite. Measured 2026-12-10: about 9 days; a `Last-Event-ID` older than that resumes silently at the oldest retained event (HTTP 200, no error).
- `Last-Event-ID` request header takes the array of `{topic, partition, offset|timestamp}`.
- User-Agent: format `clientname/version (contact information e.g. username, email) framework/version`; do not copy a browser UA. The EventStreams wikitech page just points to Etiquette for the header.
- Event fields (from the spec; `$schema`, `meta` required, additionalProperties true): `meta.id`, `meta.dt` (UTC ISO-8601), `meta.domain`, `meta.stream`, `meta.uri`, `meta.request_id`; top level `id` (rcid, integer or null), `type` (edit, new, log, categorize, external), `title`, `namespace`, `user`, `bot` (boolean), `minor`, `comment`, `parsedcomment`, `timestamp` (unix seconds), `wiki`, `server_name`, `server_url`, `length`, `revision` (old/new), `log_type`, `log_action`, `log_id`, `log_params`, `patrolled`.

## What lakelog does with this
Bronze ingest connects with a descriptive User-Agent (project name, version, contact), persists the last SSE `id` string as the resume offset and sends it, rewound by a lookback of seconds, as `Last-Event-ID` on reconnect (expect a disconnect at least every 15 minutes); stops if the first event jumps past the history. Dedupe on `meta.id` because ids are timestamp-based. Event time is `meta.dt` (not `timestamp`, which is seconds). Schema tolerates extra fields.
