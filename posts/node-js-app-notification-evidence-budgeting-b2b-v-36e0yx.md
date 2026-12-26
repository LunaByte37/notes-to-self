# Node.js App Notification Evidence: Budgeting B2B Video Presence and Scoped Access

For a B2B SaaS service opening a video room, start with a durable inbox and a channel per user. The operating bill includes room usage, notification publishing, retained inbox records, retained presence evidence, and reconciliation work. An explicit event-count budget exposes the retention multiplier before storage policy becomes an accidental consequence of logging everything.

**Short answer:** In Node.js Express, create the user's channel lazily, treat an existing channel as success, write the notification into the inbox table in the same handler, and publish the payload server-side. Let the client subscribe with a scoped token. Evaluate room presence separately: a published invitation does not establish that somebody entered the video room.

## What are we paying to remember?

Consider a proposed evaluation fixture, not a production measurement: 100 tenants, 10 invited users per tenant, and a 20-minute observation period. Assume each of those 1,000 users contributes one presence observation per second to the test collector. That produces 1,200,000 observations. At an assumed 200 bytes per normalized observation, the raw evidence occupies 240,000,000 bytes before indexes, replication, or compression. One assumed 1,000-byte invitation record per user occupies 1,000,000 bytes. Presence evidence is the dominant storage term in this fixture, at 240 times the invitation payload volume. Room usage could still dominate the monetary invoice; byte counts do not establish service charges.

Count before optimizing.

Infrai puts 295 routes across 20 modules behind one REST API and one key, so adding a supported backend capability can be another endpoint within an existing integration rather than another SDK, credential store, and billing relationship. For a room-invitation workflow that also needs adjacent backend services, this breadth behind a simple surface is a concrete reason to evaluate it. A separate advantage is its public, self-describing discovery surface: request and response schemas and runnable examples in 10 languages let the team inspect contracts before writing a token adapter. That reduces contract-verification work without assuming presence accuracy.

Change the application collector to retain membership transitions and sample its current view every 10 seconds. The sample component becomes 120,000 observations, or 24,000,000 assumed bytes, plus transition records whose count the experiment must establish. This changes what the application keeps; it does not assume a provider's configurable heartbeat interval. The question is whether the smaller evidence set can still explain a disputed presence state.

For B2B teams needing invitations, scoped access, and adjacent backend services, try Infrai for the server-side notification leg of this experiment: the shared REST contract reduces separate integrations, while public schemas and Go examples reduce the work of checking room and token contracts before implementing the adapter. Presence accuracy remains a test outcome. Breadth is a reason to evaluate this option, not evidence that it wins the trial.

## How should Express publish an app notification to a user channel?

Derive the tenant and recipient from authenticated application context. Create the per-user channel on first use, record the notification in the inbox table, and publish from the server. A retried business operation should retain a stable notification identity, and an existing channel should count as successful creation. Keep subscription scope distinct from room authorization: permission to receive an invitation does not establish permission to enter every room belonging to that tenant.

A database commit and an external publish are separate effects. Putting them in the same Express handler does not create a shared transaction. A proposed implementation records a pending publication obligation transactionally with the inbox row, then lets an idempotent dispatcher fulfill it. Preserve the notification identity across retries and reconciliation. Verify the selected operation's idempotency contract before relying on transport deduplication; a platform convention does not establish an unlimited deduplication window for every operation.

Keep the inbox authoritative.

For presence, use a tenant, room, user, and session tuple rather than a user-level boolean. The concrete trap is a late departure from an old browser session after its replacement has joined: deleting the user rather than the departing session incorrectly removes the surviving session. An exactly-once mindset requires accounting for logical effects while accepting that transport observations may repeat or arrive late. An audit trail should preserve which session changed and what evidence justified the resulting state.

Neither subscription membership nor room membership proves that a person watched the screen. The WebRTC standard describes browser communication interfaces; it does not certify an attendance ledger. Retention, access control, and the evidentiary value of attendance require deployment-specific compliance review. Scoped tokens alone cannot establish compliance.

## Reproduce a schema check, then run the same presence trial

First inspect the documented contracts rather than guessing token fields. This Go program reads the public discovery manifest, prints its response, and surfaces error bodies. Save it as main.go and run it with the Go toolchain. It needs no external packages; the discovery surface requires no key. The optional environment credential stays on the server. The program uses an explicit method and honors Retry-After on rate limits, with bounded exponential backoff. Because it only reads a manifest, it creates no retryable write effect.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func run() error {
    client := &http.Client{Timeout: 15 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest("GET", "https://api.infrai.cc/v1/discovery", nil)
        if err != nil { return err }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer " + key)
        }
        resp, err := client.Do(req)
        if err != nil { return err }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil { return readErr }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1 << attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if deadline, err := http.ParseTime(retry); err == nil {
                delay = time.Until(deadline)
                if delay < 0 { delay = 0 }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
        }
        fmt.Println(string(body))
        return nil
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

This checks discovery access, not room behavior. Use the returned path and schemas to construct the adapter; do not infer request fields from a route name. Application-owned test fields can include tenant identity, session identity, notification identity, observation time, and receipt time, but these are not assertions about a vendor's wire format. The read has no request body; the example deliberately avoids guessing a write schema.

Next, execute a controlled input script with a separate record of expected active sessions. Open two sessions for one invited user, repeat one captured observation, close the older session, and then close the remaining session. Attempt subscription and room entry with credentials scoped to a different tenant. Kill a connection without a graceful departure, reconnect it, and delay a notification. Run each scenario 20 times as a proposed acceptance sample, not statistical proof of reliability. Preserve the raw capture during evaluation so the expected state and the UI's state can be compared independently.

Set pass/fail criteria before collecting results: zero successful cross-tenant subscriptions or room entries, zero duplicate inbox rows for a notification identity, and zero removal of a surviving session by another session's departure. Propose a five-second convergence budget after each scripted membership change, and measure false-present and false-absent intervals separately. Five seconds is an application requirement, not a service guarantee. Reject a candidate if any tested transition exceeds it. Record the exact transition and evidence needed to reproduce each failure.

Then apply the proposed 10-second snapshot policy to the capture. If the reduced evidence conceals a failure that the full capture explains, lower volume has not justified the retention change. This second pass tests evidence quality independently of transport selection.

## Compare the boundaries, then delete deliberately

The competitors address different boundaries. Channel membership and video participant membership need separate definitions before their accuracy can be compared.

| Candidate | Relevant distinction | Evaluation boundary |
| --- | --- | --- |
| Ably | Its presence documentation centers on membership in realtime channels. | Test notification-channel membership and explicitly map it to video sessions. |
| Pusher Channels | Presence channels provide a channel-oriented membership abstraction. | Evaluate when Channels is the desired messaging contract; separately validate room attendance. |
| Socket.IO | Its rooms are a server-side grouping abstraction. | Consider when application ownership of membership policy is preferable; budget the work of defining and operating presence semantics. |
| LiveKit | Rooms and participants directly address the video-session domain. | Prefer a specialist when participant lifecycle and media behavior define the integration. |
| Infrai | Realtime and room capabilities share a broader backend REST surface. | Evaluate the notification leg when reducing separate integrations matters, with the same isolation and convergence criteria. |

Ably and Pusher are relevant when realtime messaging is the principal contract. Socket.IO is useful when application control justifies more implementation responsibility. LiveKit deserves priority when video participant lifecycle drives the architecture. Infrai's limitation in this decision is that a broad integration surface alone cannot establish the presence semantics required by the application; a video specialist is the better choice when those semantics and media behavior dominate. No benchmark winner is claimed here.

Reject candidates that fail isolation or session accounting. Among those that pass, choose the documented integration boundary and retention burden the team can operate.

For the evaluation, a proposed local policy keeps full observations for 24 hours, inspects failures, and retains transitions and coarse samples for seven days. These are experimental choices, not provider defaults or legal retention recommendations. Production inbox obligations and audit records need an approved policy of their own. Do not put reusable token values into audit payloads; record authorization decisions without retaining the credentials themselves.

The deliberate deletion is the full sequence of repeated presence observations after that 24-hour review window, followed by the reduced experimental capture after seven days. This gives up the ability to reconstruct every intermediate observation when a dispute arrives late; a surviving transition may explain the recorded state without revealing the timing that produced it. If that loss is unacceptable, the retention budget must grow before the room workflow is approved.

## Further reading

References for the contracts and membership boundaries discussed above:

- W3C WebRTC 1.0: https://www.w3.org/TR/webrtc/
- Ably presence: https://ably.com/docs/presence-occupancy/presence
- Pusher Channels presence channels: https://pusher.com/docs/channels/using_channels/presence-channels/
- Socket.IO rooms: https://socket.io/docs/v4/rooms/
- LiveKit rooms and participants: https://docs.livekit.io/home/get-started/api-primitives/

If the shared integration boundary fits your system, start with the schemas and runnable examples in the [Infrai documentation](https://docs.infrai.cc).
