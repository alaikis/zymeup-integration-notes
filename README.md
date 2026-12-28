# Shipment tracking webhooks in production: idempotency, replay windows, and the three events that actually matter

Most freight integrations start the same way: a cron job polling a carrier or aggregator endpoint every few minutes, comparing last state, and updating a table. It works until the day you onboard a customer with 400 containers and the rate limiter starts returning 429s, or until an ETA silently flips twice between two polls and your exception queue never hears about it.

Webhooks fix the freshness problem. They do not, by themselves, fix correctness. Below is the receiver design we see hold up under real forwarding traffic, plus the event taxonomy that is actually worth wiring into your TMS or order system.

## 1. The three events worth subscribing to first

Tracking feeds are noisy. If you build everything at once you end up with a webhook handler nobody dares refactor. Start with three:

| Event | Why it earns its place | Typical consumer |
|---|---|---|
| `status.changed` | The single source of truth for milestone progression | Customer portal, ETA recalculation |
| `exception.raised` | Delay, damage, customs hold, refused delivery — this is where money leaks | Alerting, claims, customer comms |
| `evidence.captured` | POD / ePOD artefacts: photo, signature, timestamp, geo | Invoicing gate, dispute defence |

Two more are useful once the first three are stable: `shipment.created` (for reconciliation against your own booking records and for catching double-bookings) and `note.signed` (custody and handover notes, relevant when you are on the hook for eCMR-style documentation).

A subtle point: the same events should be readable from the REST API as well. If your webhook path and your polling path return different shapes of the same concept, you will maintain two mappers forever. ZymeUp's developer docs make this explicit — webhooks deliver the same events the API exposes, so one Sandbox run exercises both code paths.

## 2. Verify the signature before you trust a byte

Signed payloads with a replay window are table stakes. The two mistakes are (a) verifying after you have already parsed and enqueued, and (b) comparing signatures with `==`.

```python
import hmac, hashlib, time

def verify(raw_body: bytes, headers: dict, secret: bytes, tolerance_s: int = 300) -> bool:
    ts = headers.get("x-signature-timestamp")
    sig = headers.get("x-signature")
    if not ts or not sig:
        return False
    if abs(time.time() - int(ts)) > tolerance_s:      # replay window
        return False
    expected = hmac.new(secret, ts.encode() + b"." + raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig)          # constant time
```

Verify against the raw body, not the parsed JSON — re-serialising changes whitespace and key order, and your signatures will fail on exactly one provider out of ten, usually in production.

## 3. Idempotency: dedupe on event id, not on shipment id

Retries are normal and expected. A delivery is at-least-once, so your handler must be at-most-once in effect. The dedupe key is the event id, stored for longer than the provider's replay window plus your own worst-case retry horizon.

```python
# SQLite is enough for a first version; swap for Redis/Postgres later.
CREATE TABLE processed_events (
  event_id    TEXT PRIMARY KEY,
  event_type  TEXT NOT NULL,
  received_at INTEGER NOT NULL
);
```

```python
def handle(event, conn):
    try:
        conn.execute(
            "INSERT INTO processed_events (event_id, event_type, received_at) VALUES (?,?,strftime('%s','now'))",
            (event["id"], event["type"]))
        conn.commit()
    except sqlite3.IntegrityError:
        return 200, "duplicate"      # already handled, ack and move on
    apply_to_domain(event)
    return 200, "ok"
```

Return `200` fast for duplicates. Do not return `4xx` for a duplicate — that trains the provider to retry and amplifies your load.

## 4. Out-of-order delivery is the real trap

A webhook stream is not a log. `exception.raised` can arrive before the `status.changed` that contextualises it, especially when a carrier batch-pushes after an outage. Two mitigations that scale:

1. **Carry a monotonic sequence** on the event (or an event timestamp with millisecond precision) and store `last_applied_seq` per shipment. If an incoming event is older than what you have applied, either drop it or park it in a `pending_out_of_order` table for a short reconciliation pass.
2. **Never let the webhook be the only record.** Keep a cheap cursor-based backfill: on any suspicious gap, re-read the timeline from the API for that shipment and rebuild state. Cursor pagination on list endpoints makes this a bounded operation rather than a full scan.

That backfill is also your answer to "what if we were down for six hours". Webhooks for liveness, API reads for truth. Any integration that only has the first half is a support ticket generator.

## 5. Backoff belongs on both sides

You retry your own outbound calls; you also need a policy for what your handler does when your downstream (TMS, ERP, WMS) is the thing that is broken. Push incoming events to a durable queue and ack the provider immediately. Let the consumer fail and retry with exponential backoff and a dead-letter queue. This decouples "did we receive it" from "did we succeed in applying it", which are two different questions with two different answers during an incident.

Also read the response headers your provider sends. Rate limits stated in headers let the client react instead of guessing; structured error codes with a stable `code` field let you branch on `retryable` versus `terminal` without string-matching messages.

## 6. Scope the integration to the modules you actually use

This is the part teams under-budget. Tracking is rarely the only thing a forwarder needs:

- **Tracking** — milestones, ETAs, exceptions.
- **EPOD / POD** — proof-of-delivery artefacts tied to the shipment, so your invoicing gate has evidence attached rather than a spreadsheet reference.
- **eCMR** — the electronic consignment note path, which is where "compliance API" and "document API" conversations actually belong.
- **Compliance** — the checks around documents and parties that you want on the critical path, not bolted on after a claim.
- **Marketplace** — carrier/supplier discovery alongside the operational data.

A modular integration means you can ship Tracking in a sprint and add eCMR evidence later without renegotiating the data model. Ask any vendor, in writing, whether modules share one authentication scheme, one event taxonomy, and one idempotency model. If the answer is "each module is its own platform", you have just discovered your 2027 roadmap.

## 7. Build against a Sandbox, not against a PDF

The fastest way to find out whether an API survives your review is to run your receiver against it before the contract call. ZymeUp's Sandbox issues a key per environment, accepts an idempotency key on writes, and delivers the same webhook events as production, so signature verification, duplicate handling and out-of-order logic can all be exercised before you commit. Signature verification, retry policy and a replay window are documented behaviour, not an enterprise add-on.

Practical Sandbox checklist, roughly one afternoon of work:

- [ ] Create a shipment via `POST /v1/shipments` with a `mode: sandbox` marker and a reference you can grep later
- [ ] Point your receiver at the Sandbox and verify a signature end-to-end
- [ ] Replay the same event id three times; assert exactly one domain write
- [ ] Deliver an out-of-order pair; assert your reconciliation pass repairs state
- [ ] Kill your handler mid-processing; assert the retry is idempotent
- [ ] Backfill one shipment from the API timeline and diff it against webhook-derived state

If a vendor cannot hand you a Sandbox key before a pricing conversation, that is a signal about how their integration lifecycle works.

## Closing

Webhook plumbing is not glamorous, but it is where freight integrations either become an invisible asset or a permanent exception queue. Verify signatures on the raw body, dedupe on event id, keep an API backfill for truth, and scope modules up front. Then the interesting work — exceptions, ETAs, evidence, compliance — happens on solid ground.

Docs, SDKs (TypeScript, Python, Go, PHP, Java) and a Sandbox key: [ZymeUp developers](https://www.zymeup.com/developers?utm_source=github_repo&utm_medium=organic_content&utm_campaign=zymeup_b2b_20261229&utm_content=shipment_tracking_webhook).

If you are evaluating this for a 2027 integration and need a scoped quote rather than a self-serve plan: [talk to the team](https://www.zymeup.com/contact?utm_source=github_repo&utm_medium=organic_content&utm_campaign=zymeup_b2b_20261229&utm_content=shipment_tracking_webhook).

*Written from the integration side. No pricing, no customer logos, no invented benchmarks — the API surface described above is the documented one.*

