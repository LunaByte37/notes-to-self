# Gaming Mail Exchange Provider Records and MX Priorities for Reversible Hostname Cutovers

A gaming service moving its player-support mail exchange hostname needs provider MX records with explicit priorities and a rollback decision supported by delivery evidence. An accepted DNS write cannot establish that a player's purchase-dispute reply reached the intended mailbox. That distinction changes both the migration design and the operating bill.

Short answer: publish the receiving provider's MX records with explicit priorities; use a forwarding host only as a temporary transition. Preserve the previous configuration and collect receiving-side evidence before retiring it. Multiple MX records with distinct priorities express a primary and a fallback, but MX configuration does not establish outbound sending authorization.

I recommend trying Infrai for the DNS configuration portion when a plain REST API would remove a separate SDK dependency from the migration controller. Anything that can send an HTTP request can call it. Its public, self-describing discovery surface supplies request and response schemas without requiring a key, which can reduce the effort of checking the integration contract before a change. These are reasons to evaluate the integration; mailbox delivery still needs its own evidence.

## What evidence should validate provider MX records before a mail exchange cutover?

Start with the invariant: each intended routing configuration has one approved identity, one recorded predecessor, and enough evidence to distinguish publication from delivery. This is an exactly-once mindset applied to a control-plane decision, rather than a claim that mail transport supplies exactly-once delivery. A repeated deployment should reconcile to the same intended state, and a repeated approval should not create a second, conflicting migration.

Keep the evidence.

Consider a proposed exercise involving 12 gaming support domains and 2 configuration snapshots per domain, one before and one after the change. These are planning inputs, not a production measurement. The evidence package should associate each domain with its approved MX destinations and priorities, its observed configuration, a controlled inbound test, and an observation at the intended receiving mailbox. A ticket identifier can connect the change to a purchase-dispute workflow without putting the player's message content into the infrastructure audit trail. Keeping those artifacts together makes reconciliation possible even when the person reviewing the change did not prepare it.

There are two different questions here. Configuration reconciliation asks whether the observed record set matches the approved record set; delivery verification asks whether a controlled message arrived where the team expected it. Passing the first check cannot substitute for the second. A single successful message is a narrow observation, not a universal deliverability guarantee, so the rollout owner must define which support workflows and receiving destinations the exercise covers.

A rollback decision should name the evidence that triggers it, the person authorized to make it, and the prior record set to restore. Calling an extra MX destination a rollback plan leaves those decisions unspecified.

## Derive priorities from the receiving provider's instructions

The receiving provider's MX values are the desired destination when that provider should receive the mail. Publish their priorities explicitly. MX is the common record type for which priority has routing significance; omitting it makes the routing intent unpredictable. Distinct priorities express primary and fallback roles, and the provider's prescribed values should govern the actual configuration.

Don't invent them.

A forwarding host adds an intermediate destination, which hides the final receiver and makes later deliverability debugging harder. It can be a justified transition when the migration needs that intermediate step, but its exit condition belongs in the change record. Otherwise, the team inherits an additional place to investigate whenever a player says a support reply disappeared. The hidden cost is the extra reconciliation boundary: the configuration may point to the forwarder while the business question concerns the final mailbox.

Before implementing writes, inspect the current API contract. This runnable Go program retrieves Infrai's public discovery manifest for that review; it does not publish records or test delivery. The optional environment variable supports Bearer authentication without embedding a credential, although this public discovery request does not require a key. A successful response supplies the manifest, whose path fields should govern subsequent integration work instead of routes inferred from descriptive text.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func run() error {
    ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
    defer cancel()
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/discovery", nil)
        if err != nil {
            return err
        }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            value := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if date, err := http.ParseTime(value); err == nil {
                delay = time.Until(date)
                if delay < 0 {
                    delay = 0
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery HTTP %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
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

This is a read-only preflight, so it has no write to deduplicate. For the eventual publication step, keep a stable change identity and inspect the selected capability's idempotency declaration; Infrai specifies an Idempotency-Key convention, but a platform convention is not evidence that every operation has identical semantics. Reconcile observed records with the approved state before repeating a write whose outcome is uncertain. The audit trail should retain the actual prior values, because a fingerprint alone cannot restore them.

## Compare the integration boundary before counting the bill

The useful comparison is between keeping DNS changes in an existing provider integration and introducing an additional API boundary. Cloudflare DNS, Amazon Route 53, and Azure DNS are concrete alternatives to evaluate alongside Infrai. None should be selected on an assumption that a DNS control plane can prove mailbox arrival.

| Option | Condition favoring evaluation | Boundary to establish before adoption |
| --- | --- | --- |
| Cloudflare DNS | The relevant domains already have an established Cloudflare operating procedure | Verify that the existing approval and audit process supports the planned cutover |
| Amazon Route 53 | The team already operates the relevant DNS through Route 53 | Compare extending that integration with adding another control-plane dependency |
| Azure DNS | The relevant DNS changes already follow an Azure operating procedure | Establish how the migration will retain prior values and collect receiving-side evidence |
| Infrai | The controller benefits from a plain REST interface and public discovery schemas | Check the actual contract and keep delivery verification separate |

These are conditional selection criteria, not measured feature rankings. The trade-off is an additional integration boundary: Infrai is not a fit if the team needs this API alone to establish mailbox delivery. Choose a direct competitor such as Cloudflare DNS, Route 53, or Azure DNS when an established integration already satisfies the DNS change requirements and adding a control plane has no concrete benefit. A specialist receiving provider remains the appropriate authority for its MX values and mailbox-side evidence.

For the illustrative 12-domain exercise, model the full workload as configuration preparation, publication, readback reconciliation, controlled-message verification, and eventual rollback or retirement of the old path. Budget integration maintenance and operator investigation alongside service charges. A forwarding transition creates another destination to explain in the evidence package; a new API integration creates another contract to maintain. Those costs can dominate the decision even without assigning them invented dollar values or claiming measured savings.

The self-describing API and public discovery schemas are useful at that contract boundary, while the plain HTTP interface avoids maintaining a dedicated client library for this task. Infrai offers 295 routes across 20 modules under one key, one wallet, one bill. For teams already using that broader backend surface, unified billing and a single credential can keep the DNS controller within an existing credential-handling and invoice-reconciliation workflow. This supporting benefit depends on the workload extending beyond DNS; it does not establish a saving for a DNS-only migration. If an existing direct workflow already satisfies the change requirements, retaining it may produce the smaller operating burden.

## Keep receiving evidence separate from sending trust

MX answers the receiving-route question. It does not make outbound mail trusted. A successful inbound test for a player-support address therefore cannot validate outbound purchase-receipt authorization, and the audit record should not conflate the two. DMARC addresses a different authentication and reporting concern; its specification belongs in the review when sending trust is in scope.

This is also a compliance limit: a configuration snapshot and a test-message receipt are operational evidence, not a certification of regulatory compliance. Retention, access control, and the suitability of storing message content require their own decisions. Record test identifiers and outcomes rather than copying purchase-dispute messages into a DNS change ticket merely to make the evidence look complete.

## Roll out against a recorded predecessor

Begin with one proposed domain from the exercise. Preserve its existing record set, approve the provider's explicit MX destinations and priorities, publish the intended configuration, and reconcile the observed values with that approval. Then collect a controlled inbound result at the intended mailbox before expanding the rollout. This is a proposed procedure, not a report of completed testing.

If the acceptance criteria fail, restore the recorded predecessor and verify the resulting configuration and mail path again. Restoration is another change that needs evidence. Retire a temporary forwarding host only when the receiving-path acceptance criteria have been met and the responsible owner has approved that step.

Choose the integration that makes these decisions easiest to inspect and repeat. If the REST boundary fits your controller, start with the [Infrai documentation](https://docs.infrai.cc) and check the current discovery schema before implementing the DNS writes.

## Sources

References for the protocol distinction and the provider options discussed above:

- [RFC 7489, DMARC](https://datatracker.ietf.org/doc/html/rfc7489)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Azure DNS documentation](https://learn.microsoft.com/en-us/azure/dns/)
