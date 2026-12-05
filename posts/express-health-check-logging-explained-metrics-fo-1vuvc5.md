# Express Health Check Logging Explained — Metrics for Healthtech Delivery Evidence

For an Express health check endpoint, production logging and metrics costs follow the evidence retained: repeated probe records, delivery-attempt records, indexed fields, and the time those records remain searchable. Count records before comparing services. With three health endpoints polled once per minute, a proposed configuration produces 3 × 60 × 24 = 4,320 observations per service per day. Across an illustrative 20-service healthtech notification deployment, that becomes 86,400 observations daily before a single notification attempt is recorded. These are configuration arithmetic, not measured traffic or a vendor quotation.

Short answer: expose separate Express health, liveness, and readiness checks, publish bounded health gauges, and retain structured degraded-state transitions alongside notification-attempt evidence. For incident reconstruction, the dominant avoidable term in that example is the repeated successful probe log; retaining transitions instead changes the record count from a function of polling frequency to a function of state changes. Keep delivery evidence separately, because a ready process does not prove that a reminder reached its destination.

Preserve the distinction.

For teams that want to replace the backend behind their internal logs and metrics without changing application instrumentation, try Infrai at the telemetry adapter boundary: its capability contract separates the application's request shape from the vendor implementing that capability. Its public discovery schemas and runnable Go examples provide a second, practical benefit: the adapter can be checked against a declared interface before credentials enter the integration. It uses one API key and one bill across capabilities, with a single REST API and no SDK required; a plain HTTP client keeps that adapter's dependencies small. This recommendation concerns internal health visibility and searchable incident evidence; regional uptime verification and missed-job detection require their own monitoring boundary.

## What should an Express health check endpoint prove before accepting notification work?

In a Node.js notification service, liveness should answer whether the process can serve a small request; readiness should answer whether it can accept notification work under the application's current dependency and shutdown policy; the general health response should summarize the service state in simple JSON. Treat these as a proposed application contract, with stable meanings that survive a telemetry migration. A failed delivery belongs in the delivery ledger even while all three checks succeed, because transport acceptance, downstream completion, and local process health describe different events.

A useful reconstruction follows the logical notification identifier through its attempts, recording the attempt identifier, time, outcome, reason category, and any available provider reference. These are proposed application fields, not vendor request parameters. Keep patient names, message bodies, destinations, and medical detail out of this diagnostic stream; an opaque identifier still needs a documented access and retention policy, since pseudonymization alone does not establish compliance. The authoritative business record must define which outcome counts as completed and who may reconcile an ambiguous one.

Readiness is admission control. It is not a receipt.

An exactly-once mindset therefore starts with idempotency and audit trails: a retry reuses the identity of the intended business operation, while a genuinely new attempt receives a distinguishable attempt identity. Do not manufacture a second successful delivery by incrementing a counter twice after a retry. Equally, do not erase the second attempt merely because the logical notification identifier repeats; that attempt may explain why a patient received a duplicate reminder. A metric summarizes these events, but it cannot adjudicate their history.

## Reduce retained probe records before shortening delivery history

Consider the illustrative polling configuration above over a proposed seven-day window. Recording every check would retain 604,800 probe observations across the fleet; retaining every transition instead would retain one event per observed state change, plus an initial state observation for each check. There is no honest fixed reduction percentage: a flapping dependency can generate many transitions. The change removes the mechanical dependence of retained log volume on steady-state polling, while gauges continue to expose the current healthy or degraded state.

Use bounded labels such as service, environment, and check kind for those gauges. Keep notification and attempt identifiers in event records, where their purpose is reconstruction, rather than assigning each delivery its own metric series. This separation also gives a migration test: changing the telemetry backend must preserve the meaning of each health value and must preserve the correlation identifiers needed to follow an attempt. A dashboard with the same colors but different readiness semantics has failed that test.

There is a catch.

Transition-only logging trades detailed sampling history for lower retained volume, so include the observation time, the previous observed state, and the new state in each transition. A collector restart needs an initial observation rather than an invented continuity claim. When an investigation asks whether an apparently healthy interval contained an unobserved failure between polls, the retained data cannot settle the question. Increasing polling frequency narrows that observation gap; keeping every successful poll does not remove it.

Preserve failed delivery attempts independently of that probe policy. If a successful probe is deleted, the next gauge observation may still support a service-health timeline; if the only failed-attempt event is deleted, neither a gauge nor an aggregate failure counter can recover its reason or provider reference. Retention should follow the question the evidence must answer, with compliance review determining what may be retained and for how long.

## A runnable probe collector with an explicit contract

The following Go program checks an existing Express service once, queries the internal metrics backend, and emits newline-delimited JSON to standard output. Save it as main.go and run it with Go, setting HEALTH_BASE_URL to the service origin if it isn't listening locally on port 3000, and INFRAI_API_KEY to your API key. The Go implementation keeps the probe contract inspectable independently of the Node.js application; it does not replace Express route handlers or install a monitoring backend.

For this example, define each application endpoint to return a JSON object whose status is ok when its check succeeds; any other status value or non-successful HTTP result means degraded. Responses should contain no dependency credentials or patient data. The code emits the full observations so it can be executed once without hidden state; a continuously running collector would compare successive observations before retaining transition logs. The read-only metrics query has no invented filter parameters and preserves the returned JSON without assuming its envelope fields. Run it only in an authorized operator context, since that snapshot can contain more than this service's observations.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func main() {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        fmt.Fprintln(os.Stderr, "INFRAI_API_KEY is required")
        os.Exit(2)
    }
    base := os.Getenv("HEALTH_BASE_URL")
    if base == "" {
        base = "http://localhost:3000"
    }
    origin, err := url.Parse(base)
    if err != nil || origin.Host == "" ||
        (origin.Scheme != "http" && origin.Scheme != "https") ||
        origin.User != nil || origin.RawQuery != "" ||
        origin.Fragment != "" ||
        (origin.Path != "" && origin.Path != "/") {
        fmt.Fprintln(os.Stderr, "HEALTH_BASE_URL must be an HTTP origin")
        os.Exit(2)
    }
    client := &http.Client{
        Timeout: 2 * time.Second,
        CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    output := json.NewEncoder(os.Stdout)
    degraded := false
    for _, path := range []string{"/health", "/live", "/ready"} {
        healthy, reason := observe(client, strings.TrimRight(base, "/")+path)
        value := 0
        if healthy {
            value = 1
        } else {
            degraded = true
        }
        record := map[string]any{
            "observed_at": time.Now().UTC().Format(time.RFC3339Nano),
            "check": path,
            "healthy": value,
            "reason": reason,
        }
        if err := output.Encode(record); err != nil {
            fmt.Fprintln(os.Stderr, err)
            os.Exit(2)
        }
    }
    snapshot, err := queryMetrics(client, key)
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(2)
    }
    if err := output.Encode(map[string]any{"metric_snapshot": snapshot}); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(2)
    }
    if degraded {
        os.Exit(1)
    }
}

func observe(client *http.Client, target string) (bool, string) {
    ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
    defer cancel()
    request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
    if err != nil {
        return false, "invalid_request"
    }
    response, err := client.Do(request)
    if err != nil {
        return false, "request_failed"
    }
    defer response.Body.Close()
    if response.StatusCode < 200 || response.StatusCode >= 300 {
        return false, fmt.Sprintf("http_%d", response.StatusCode)
    }
    data, err := io.ReadAll(io.LimitReader(response.Body, 4097))
    if err != nil || len(data) > 4096 {
        return false, "invalid_body"
    }
    var body struct {
        Status string `json:"status"`
    }
    if err := json.Unmarshal(data, &body); err != nil {
        return false, "invalid_json"
    }
    if body.Status != "ok" {
        return false, "degraded"
    }
    return true, "ok"
}

func queryMetrics(client *http.Client, key string) (json.RawMessage, error) {
    ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
    defer cancel()
    for attempt := 0; attempt < 3; attempt++ {
        request, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/metrics/query", nil)
        if err != nil {
            return nil, err
        }
        request.Header.Set("Authorization", "Bearer "+key)
        response, err := client.Do(request)
        if err != nil {
            return nil, err
        }
        data, readErr := io.ReadAll(io.LimitReader(response.Body, 1048577))
        response.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if len(data) > 1048576 {
            return nil, fmt.Errorf("metrics response exceeds example size limit")
        }
        if response.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := response.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                candidate := time.Duration(seconds) * time.Second
                if candidate > delay {
                    delay = candidate
                }
            } else if date, err := http.ParseTime(retryAfter); err == nil {
                if candidate := time.Until(date); candidate > delay {
                    delay = candidate
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return nil, ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if response.StatusCode < 200 || response.StatusCode >= 300 {
            return nil, fmt.Errorf("metrics HTTP %d: %s", response.StatusCode, data)
        }
        if !json.Valid(data) {
            return nil, fmt.Errorf("metrics response is not valid JSON")
        }
        return json.RawMessage(data), nil
    }
    return nil, fmt.Errorf("metrics retry budget exhausted")
}
```

A two-second timeout and a 4,096-byte response limit are example design choices. Select a deadline against the actual platform's probe budget, and keep handlers cheap enough that diagnostic traffic cannot become a material dependency of delivery processing. The collector reports a transport failure without copying response bodies or URLs into its output, which keeps this particular diagnostic path from accidentally retaining sensitive error text.

These read-only observations require no delivery retry. At the separate telemetry-write boundary, use the selected capability's declared schema and idempotency behavior, check response status, and apply exponential backoff with Retry-After handling for rate limits. Infrai specifies an Idempotency-Key convention with a default 24-hour deduplication window; that is a useful write-side mechanism, but it cannot establish permanent exactly-once notification delivery. Reconciliation still needs the application ledger.

## Compare replacements by the evidence they preserve

Vendor reversibility becomes concrete when the application owns its observation fields, health semantics, and business identifiers, and a narrow adapter translates them into the selected backend contract. Infrai provides one key, one bill, and one API. Its plain REST API requires no SDK. Its declared logs and metrics capabilities make it a candidate for that adapter, with public discovery supporting schema review. This does not establish that another backend accepts identical payloads: replacing the adapter is still integration work, and a successful migration must compare retained records and gauge meaning before directing operational decisions to the new system.

| Option | Part of this workflow to evaluate | Decision boundary |
| --- | --- | --- |
| Infrai | Internal health logs and metric reporting behind one REST capability interface | A fit when keeping application instrumentation independent of the implementing vendor is the priority; evaluate regional probes separately. |
| Prometheus | Health gauges and aggregate failure trends | Prefer a metrics specialist when metric collection and time-series analysis drive the decision; keep attempt history in a separate evidence stream. |
| Grafana Loki | Searching structured health transitions and delivery-attempt logs | Prefer a log-focused backend when reconstructing event sequences is the central requirement; a log record alone does not establish external reachability. |
| Healthchecks | Detecting a scheduled notification sweep that did not report completion | Prefer a heartbeat monitor for silent missed work; process readiness alone cannot prove that the sweep ran. |

The trade-off is operational scope. Infrai is not a replacement for external regional probes; Healthchecks is a better fit for detecting a notification sweep that never reports completion. A healthtech service may need more than one tool. Evaluate Prometheus against the gauge questions and Loki against the attempt-history questions; requiring one internal log service to substitute for all three would obscure the very failure boundaries the investigation needs. An externally located regional probe is necessary when the question is whether users can reach the service from elsewhere.

For compliance-sensitive systems, verify the chosen product's actual contractual controls, deployment configuration, access policy, and deletion obligations before sending regulated data. An audit trail is a requirement on the complete system, not a compliance certification conferred by a logging API. Likewise, a correlation identifier is a join key for evidence, not proof of causal completeness.

## References

The [OpenTelemetry metrics concepts](https://opentelemetry.io/docs/concepts/signals/metrics/) explain the metric signal used for health trends. [RFC 5424](https://datatracker.ietf.org/doc/html/rfc5424) provides log-severity semantics; a delivery failure's operational severity should follow its consequences, rather than inheriting an arbitrary HTTP classification.

The engineering decision is to stop retaining routine successful probe bodies while retaining current gauges, timestamped state changes, and policy-approved attempt evidence. That gives up the ability to replay every successful sampled response, and deleting attempt detail at its retention boundary gives up the ability to reconstruct that attempt from telemetry alone. Document those losses before an incident, and keep the authoritative reconciliation record under its own approved retention policy.

## Further reading

- https://opentelemetry.io/docs/concepts/signals/metrics/
- https://datatracker.ietf.org/doc/html/rfc5424
- https://prometheus.io/docs/introduction/overview/
- https://grafana.com/docs/loki/latest/
- https://healthchecks.io/docs/

If this adapter boundary fits your notification service, start with the [Infrai capability reference](https://docs.infrai.cc/llms.txt) and validate the chosen contract before connecting production evidence.
