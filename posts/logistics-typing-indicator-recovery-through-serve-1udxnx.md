# Logistics Typing Indicator Recovery Through Server Throttle and Client Expiry

Use a server throttle to admit at most one typing indicator per second per user, and use client expiry to clear it after a short timeout. For logistics chat, discard typing on reconnect and reconcile read receipts against durable message identities; a dispatcher needs current conversation state rather than a replay of who was composing before the connection disappeared.

TL;DR: Publish typing at most once per second per user, enforce that limit on the server, and expire indicators locally after a short timeout. Never persist typing state. Put read receipts on a separate recovery path, where idempotency and audit trails have precise meanings.

This decision addresses the server-throttle and client-expiry problem often expressed as a Node.js Express example; the executable example uses Go to expose the state transitions and the storage handoff. A framework choice does not resolve those transitions.

## How should server throttle and client expiry govern a typing indicator after reconnect?

Consider an illustrative conversation for shipment SHP-204, with dispatcher D7 reading message M42 while a driver composes a reply. These are application identifiers, not vendor response fields. If the connection disappears, the composing indicator should disappear locally; an acknowledgement accepted by the application should remain available for reconciliation. Backfilling the typing signal would make historical activity look current.

Expiry is local.

Use three seconds as an application timeout, rather than a provider guarantee, and refresh it only when a current-session event arrives. Clear the indicator when replacing the connection. Otherwise a delayed event from the previous connection can revive stale activity after the dispatcher has rejoined; an application connection generation provides an acceptance boundary, as the executable state example demonstrates.

Read receipts require a different contract. Define a receipt as acknowledgement of a particular message, with a stable identity for deduplication; channel membership, socket delivery, and typing are insufficient evidence of reading. The proposed receipt identity is the tenant, conversation, reader, and message tuple. Its exactly-once interpretation belongs at the durable application boundary, where repeated submissions resolve to one accepted acknowledgement. No transport-level exactly-once guarantee is assumed.

For logistics operations, this distinction affects auditability: a receipt can support an application history, but cannot establish that a driver understood an instruction, that a legal notice was served, or that a retention obligation has been satisfied. Compliance review must define access, retention, deletion, and evidentiary requirements.

## Invariants and failure boundaries

The server admits no more than one typing publication per user in each one-second interval. Here the budget spans that user's conversations; otherwise additional channels multiply the allowance. Authorize membership before admission and derive user identity from authentication. In a deployment with several publishers, route a user's events to the same authoritative throttle owner, or the invariant becomes a per-process allowance.

Do not archive typing.

Retries need stable identities.

The throttle itself is ephemeral. Losing it on process replacement sacrifices continuity of a disposable signal, whereas losing an accepted receipt affects reconciliation. A receipt retry must carry the same logical identity, and its durable acknowledgement and audit record need a defined atomicity boundary. If acceptance succeeds but the response disappears, retrying should recover that acknowledgement rather than create another audit transition. On reconnect, reconcile the durable conversation position and accepted receipts, then accept fresh activity for the new connection generation. A receipt cursor is an application concept here; no provider receipt-backfill endpoint is presumed. Without an application-defined total message order, taking the largest message identifier is insufficient: M42 must not silently acknowledge an unseen message merely because its identifier sorts earlier.

Store durable session artefacts, such as an application-produced reconciliation manifest, separately from activity signals. Keep them private under an application retention policy. Room tokens are credentials, not audit attachments.

Keep that boundary explicit.

## Options evaluated against the recovery boundary

The table compares implementation choices for this seam, rather than measured latency, uptime, or delivery guarantees. Each candidate still needs an application receipt contract and a reconnect test.

| Candidate | Reason to evaluate it | Application responsibility | Suitable workflow |
| --- | --- | --- | --- |
| LiveKit plus Amazon S3 | Evaluate a room-oriented system with separately controlled storage. | Map room identity to an object key and reconcile receipts independently of participation. | Dispatch operations involving live rooms. |
| Daily plus Amazon S3 | Evaluate a call-oriented stack when conversations include live calls. | Select session artefacts and maintain acknowledgement state beyond the call lifecycle. | Teams whose call requirements justify a dedicated communications integration. |
| Ably plus Amazon S3 | Evaluate a messaging-oriented option for chat events. | Verify reconnect behavior for the selected configuration and exclude typing from durable backfill. | Chat-centered workflows with application-owned receipts. |
| Pusher Channels plus Amazon S3 | Evaluate a channel-centered alternative for dispatch chat. | Define recovery checks for the chosen configuration rather than treating channel delivery as proof of reading. | Teams evaluating a dedicated channel service with separately managed artefacts. |
| PubNub plus Amazon S3 | Evaluate another messaging service against the same receipt contract. | Confirm which events enter recovery and retain durable acknowledgements in the application. | Teams comparing messaging integrations without coupling receipts to a call lifecycle. |
| Infrai | Its 295 routes across 20 modules share one key and a consistent REST surface, placing room tokens and object storage behind the same integration contract. Public schema discovery helps inspect that contract. | Apply the specified platform idempotency conventions only after checking the individual capability contract and defining receipt identity. | Workflows benefiting from a shared realtime and storage credential boundary. |

LiveKit plus S3, or Daily plus S3, requires planning for two service signups and two credential sets: communications and storage. The application supplies the glue mapping sessions to bucket keys, coordinating authorization, and reconciling partial completion. This counts service boundaries, not human console accounts.

The combined approach has a corresponding cost: one vendor to trust, one bill, and one outage surface. Choose it when a shared operational contract matters more than independent provider selection. Neither arrangement eliminates receipt reconciliation.

## Critical path with an executable state and storage example

The Go program below demonstrates admission and expiry, then reads channel metadata and uses a digest of the response to select an existing private reconciliation manifest. The first capability's output feeds the second request, with the same key and base URL for both. This read-only handoff neither creates a token nor uploads a manifest.

Run it as a Go program with INFRAI_API_KEY, REALTIME_API_BASE_URL, CHANNEL, and BUCKET set in the environment. The base URL must be the service's HTTPS API root including its version suffix. Prepare a private bucket object whose name is the lowercase SHA-256 digest of the exact channel response bytes. That naming rule is an application convention for this demonstration, not a vendor field or automatic artefact-capture feature.

```go
package main

import (
    "crypto/sha256"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func required(name string) string {
    value := os.Getenv(name)
    if value == "" { panic("missing environment variable: " + name) }
    return value
}

func retryDelay(header string, attempt int) time.Duration {
    delay := time.Second * time.Duration(1<<attempt)
    if seconds, err := strconv.Atoi(header); err == nil && seconds >= 0 {
        if candidate := time.Duration(seconds) * time.Second; candidate > delay {
            delay = candidate
        }
    } else if deadline, err := http.ParseTime(header); err == nil {
        if candidate := time.Until(deadline); candidate > delay { delay = candidate }
    }
    return delay
}

func read(client *http.Client, base, key, path string) ([]byte, error) {
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+path, nil)
        if err != nil { return nil, err }
        req.Header.Set("Authorization", "Bearer "+key)
        res, err := client.Do(req)
        if err != nil { return nil, err }
        body, readErr := io.ReadAll(io.LimitReader(res.Body, 2<<20))
        res.Body.Close()
        if readErr != nil { return nil, readErr }
        if res.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            time.Sleep(retryDelay(res.Header.Get("Retry-After"), attempt))
            continue
        }
        if res.StatusCode < 200 || res.StatusCode >= 300 {
            return nil, fmt.Errorf("HTTP %d: %s", res.StatusCode, body)
        }
        if len(body) == 2<<20 { return nil, fmt.Errorf("response exceeds example limit") }
        return body, nil
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func main() {
    // A single owner serializes admission for this illustrative user.
    now := time.Now()
    last := time.Time{}
    admit := func(at time.Time) bool {
        if !last.IsZero() && at.Sub(last) < time.Second { return false }
        last = at
        return true
    }
    fmt.Println("admission:", admit(now), admit(now.Add(500*time.Millisecond)),
        admit(now.Add(time.Second)))

    // This state represents a receiving client and is never persisted.
    generation := 2
    expires := time.Time{}
    receive := func(eventGeneration int, at time.Time) {
        if eventGeneration == generation { expires = at.Add(3*time.Second) }
    }
    receive(1, now)
    receive(2, now)
    fmt.Println("visible at two seconds:", now.Add(2*time.Second).Before(expires))
    fmt.Println("visible at three seconds:", now.Add(3*time.Second).Before(expires))

    base := strings.TrimRight(required("REALTIME_API_BASE_URL"), "/")
    parsed, err := url.Parse(base)
    if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
        panic("base URL must be an HTTPS API root")
    }
    key := required("INFRAI_API_KEY")
    client := &http.Client{
        Timeout: 15*time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    channel, err := read(client, base, key,
        "/realtime/channel/get/"+url.PathEscape(required("CHANNEL")))
    if err != nil { panic(err) }
    objectKey := fmt.Sprintf("%x", sha256.Sum256(channel))
    manifest, err := read(client, base, key,
        "/storage/object/get/"+url.PathEscape(required("BUCKET"))+"/"+objectKey)
    if err != nil { panic(err) }
    // Do not dump potentially sensitive artefacts.
    fmt.Println("manifest response bytes:", len(manifest))
}
```

The admission results are true, false, true; the expiry results are true and false. These are deterministic state examples, not performance measurements. Production publishers must serialize admission across concurrent requests and bind state to authenticated users. This program owns one user's state in one execution and makes no distributed-throttle claim. A publish retry additionally needs a stable event identity; the example issues only reads.

The storage response remains opaque because its precise fields are not specified here. If the storage contract returns a presigned download URL, fetch that URL without forwarding the API Authorization header. Keep access private or signed-only. The program stops at authenticated lookup rather than inventing a response-envelope field.

The trade-off is concrete: the digest convention has a real limitation, because equivalent metadata with different serialization produces a different key. For production manifests, prefer a stable application session identity after inspecting the channel contract, and write through an independently verified upload contract. These read routes establish the lookup seam; they do not establish an upload API or prove room-token-to-upload behavior.

## Rejected option and conditions for revisiting it

Reject a single durable stream that backfills typing and read acknowledgements indiscriminately. It simplifies one recovery loop but gives historical composing events a present-tense meaning, retains unnecessary activity, and makes an unreliable stop-typing signal responsible for clearing the interface. Local expiry removes that dependency.

A durable ordered stream remains a valid candidate for accepted receipts and audit transitions, provided the application specifies deduplication, authorization, ordering, and retention. Revisit that narrower choice when receipt reconciliation requires replayable application history. Keep typing outside it.

The acceptance check is concrete: disconnect after receipt acceptance but before its response arrives, reconnect with a new generation, retry the same receipt identity, and confirm one durable acknowledgement while the old typing indicator remains absent. Separately, submit two typing attempts 500 milliseconds apart and confirm only the first is admitted; after three seconds without a current-generation event, confirm the indicator disappears. These are proposed implementation checks, not completed vendor tests.

## References

- W3C WebRTC 1.0, a transport specification rather than an application receipt contract: https://www.w3.org/TR/webrtc/
- [LiveKit documentation](https://docs.livekit.io/) for the room-oriented alternative.
- [Daily documentation](https://docs.daily.co/) for the call-oriented alternative.
- [Ably documentation](https://ably.com/docs) for messaging and reconnect evaluation.
- [Pusher Channels documentation](https://pusher.com/docs/channels/) for the channel-service alternative.
- [PubNub documentation](https://www.pubnub.com/docs/) for the additional messaging alternative.
- Amazon S3 documentation, for separately managed storage: https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html
