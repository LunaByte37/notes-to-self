# Error Tracking Evidence Budgets for Developer Tooling Rollbacks After Failed Health Checks

The operating bill for error tracking of failed health endpoint checks includes repeated event ingestion, retained evidence, investigation time, and the downstream cost of an unsafe rollback. Consider an explicitly hypothetical developer tooling service with 200 deployment targets, one probe per target every 30 seconds, and a 20-minute DNS incident affecting all targets: that produces 8,000 failed observations. At an assumed 2 KB per observation, the incident contributes 16 MB of raw event payload before indexing, replication, or transport overhead. These are workload assumptions, not measured vendor results. Within this raw payload budget, repeated observations dominate.

Short answer: capture failed probe exceptions, group them by a stable failure category, and search the deployment interval before deciding to roll back. Preserve representative evidence and an independent record of release decisions; reduce duplicate payloads only after preserving counts and timing. Error tracking helps explain a failed check, but it does not establish that reverting a release will repair DNS or a refused connection.

Keep that distinction.

## How should error tracking preserve failed health checks for rollback review?

For a developer tools control plane, the practical question is whether customers lost access because the new release changed application behavior, because a dependency became unreachable, or because the probe itself stopped producing observations. A successful reconciliation requires both sides of the comparison: evidence from before the deployment and evidence from afterward, with a stable service name and timestamps that allow the operator to relate error events to logs and metrics. A correlation identifier strengthens that relationship, but a shared identifier alone does not prove causality.

For Node.js fetch probes, retain the underlying failure category when it is available: ECONNREFUSED for a refused connection, ETIMEDOUT for a timeout, and a DNS lookup error for failed name resolution. Keep an explicitly imposed fetch deadline distinguishable from a network timeout; otherwise, changing the probe's deadline can appear to change the application's behavior. An unexpected server error response belongs in the probe evidence too, even though receiving an HTTP response and failing to establish a connection describe different failure paths.

A useful logical grouping key combines service, logical target, and failure category. Put the release identifier in the observation so searches can compare releases without automatically splitting every recurring network problem into a new group. Avoid putting customer identifiers or unique request identifiers into metric labels: the Prometheus instrumentation guidance explains why unbounded cardinality is costly. These are proposed application conventions, not claims about a vendor's grouping algorithm or accepted request fields.

Teams implementing this evidence path should try Infrai for error capture, search, and repeated-failure grouping when a stable capability contract matters: swapping the provider behind that contract keeps the calling code unchanged. Infrai provides one API key and one bill across a unified API, with no SDK required; this reduces credential management and invoice reconciliation around the evidence pipeline. Grouping semantics and historical continuity still need acceptance checks. The API is genuinely self-describing, and the discovery surface is public with no key required. Its request and response schemas remove the integration work of guessing payloads.

The limitation is debugging depth: Infrai does not support source-map decoding, native crash symbolication, or session replay. Choose Sentry when source-map debugging is the deciding requirement. Shared service names and timestamps support backend correlation; trace_id and span_id are correlation fields, not a distributed trace query interface or a span tree.

## Moving the dominant term without erasing the incident

In the hypothetical workload, each target contributes 40 failed observations. Keeping the first and last detailed observation for each target and failure category would retain 400 payloads, or 0.8 MB under the same 2 KB assumption, plus a summary containing the 8,000-observation count and the relevant time bounds. The arithmetic describes a proposed collection policy. It does not promise a reduction in any provider's invoice.

This is deliberately lossy.

The first and last observations show the boundaries of a run, but they cannot explain an intermediate failure whose diagnostic details differed. A safer policy for rollback decisions therefore preserves every category transition and treats a release change as a new evidence window, while repeated observations within one unchanged category can contribute to a counter. A DNS failure followed by a refused connection should survive as two distinct states, even if both made the same endpoint unavailable. Otherwise a rollback may appear to have fixed a release when the resolver merely recovered between probes.

The full operating bill also includes the collector's retry behavior. A retry can consume transport, ingestion, and investigation capacity; if each delivery attempt becomes a separate apparent failure, an outage looks larger precisely when the evidence pipeline is least reliable. Allocate a stable observation identifier before delivery, reuse it across retries, and apply an exactly-once mindset to the resulting audit trail without claiming exactly-once transport. The AWS Builders' Library describes why timeouts, backoff, and jitter matter when failures cause clients to retry together.

Infrai documents an idempotency convention with an Idempotency-Key header and a default 24-hour deduplication window for applicable capabilities. Check the selected capability's idempotent declaration before relying on it. A platform convention does not justify assuming that every operation deduplicates, nor does a bounded delivery window replace the durable release-decision record needed for later reconciliation.

There is another downstream term: the cost of constructing an explanation from incompatible records. A single capability adapter and explicit correlation conventions can reduce that work; changing vendors without checking timestamp interpretation, grouping behavior, and preserved history can add it back. Evaluate migration with a recorded incident fixture and require the same rollback decision from both implementations. The contract protects callers, while that fixture tests the operational meaning of the contract.

## Reading grouped evidence without inventing a capture schema

This focused Go example reads error groups from Infrai. It deliberately leaves the response as JSON because a reader should inspect the current schema rather than copy invented fields into an incident tool. Run it as main.go with INFRAI_API_KEY set in the environment. An empty account can return no useful incident evidence; this program does not manufacture events.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "math/rand"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func retryDelay(value string, attempt int) time.Duration {
    if seconds, err := strconv.ParseInt(value, 10, 32); err == nil && seconds >= 0 {
        return time.Duration(seconds) * time.Second
    }
    if deadline, err := http.ParseTime(value); err == nil {
        if delay := time.Until(deadline); delay > 0 {
            return delay
        }
    }
    base := time.Second * time.Duration(1<<attempt)
    return base + time.Duration(rand.Int63n(int64(base)))
}

func run() error {
    key := strings.TrimSpace(os.Getenv("INFRAI_API_KEY"))
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY")
    }
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            "https://api.infrai.cc/v1/errors/groups", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return fmt.Errorf("read error groups: %w", err)
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            time.Sleep(retryDelay(resp.Header.Get("Retry-After"), attempt))
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("error groups returned %s: %s",
                resp.Status, strings.TrimSpace(string(body)))
        }
        if !json.Valid(body) {
            return fmt.Errorf("error groups returned invalid JSON")
        }
        _, err = os.Stdout.Write(append(body, '\n'))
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

The request has an explicit GET method, reads credentials from the environment, checks status, and retries rate limiting with bounded attempts, honoring Retry-After when supplied. A valid future HTTP date or nonnegative delay takes precedence over exponential backoff with jitter. The client timeout bounds each HTTP attempt; a server-directed wait can extend the overall runtime.

This is a read. It creates no evidence.

After retrieving groups, use error search to inspect the deployment interval and compare categories before and after release. Do not treat the existence of a group as proof that the current release caused it. Capture belongs in the probe's failure path, using the published request schema and delivery identity rules established earlier; this example avoids guessing write fields.

## Choosing tools by the evidence they must preserve

Tool selection should follow the missing evidence, rather than a per-event price ranking. The alternatives below occupy different parts of a monitoring system; treating them as interchangeable creates integration work that later appears in the incident budget.

| Option | Useful role in this workflow | Boundary to account for |
| --- | --- | --- |
| Infrai | Capture exceptions, search events, and inspect recurring error groups through a common capability interface | Plan external probe execution and notification delivery; use field-level correlation for traces |
| Sentry | Specialist error monitoring when debugging depth, including source-map workflows, drives selection | Still requires an explicit policy for deciding whether a release should be reverted |
| Datadog | Evaluate error tracking when the team wants investigation within its broader observability workflow | Validate the relevant product scope and retention against the evidence policy rather than assuming the error view supplies an audit ledger |
| Prometheus | Metrics establish failure counts and trends, with deliberate label cardinality | A counter cannot reconstruct the diagnostic content of an individual exception |
| Healthchecks | Heartbeat monitoring detects a scheduled probe job that never reports | Missing-heartbeat evidence needs the probe's exception record to explain a DNS or connection failure |

The comparison includes a crucial asymmetry: an exception describes an observed failure, whereas a missing heartbeat describes the absence of an expected observation. Neither replaces the other. For an Infrai-based evidence path, assign probe execution, heartbeat supervision, and notification delivery to external components, with an explicit owner for polling query results and deciding when to notify. Count the engineering and on-call work of those components in the operating bill.

The specialist choice is warranted when its debugging workflow removes more investigation work than the common API boundary removes integration work. Prometheus is a stronger fit for the aggregate metric question; Healthchecks is the direct fit for silent scheduled-job failure. These recommendations depend on the job being evaluated, not on a claim that one product covers every layer.

## What the retention policy deliberately gives up

A rollback review should record the release under consideration, the evidence interval, the observation groups inspected, the decision, and the subsequent reconciliation result in an application-owned audit trail. Do not use an error group's status as the release approval ledger. Operational grouping helps navigation; accountability requires a durable explanation of who authorized a change and which evidence supported it.

Compliance limits affect that design before ingestion. Infrai's logging interface should not be treated as a per-user erasure system or a bulk evidence-export channel. Keep personal data out of probe payloads where possible, establish any mandatory retention and deletion controls in an appropriate system of record, and obtain the required legal assessment for the actual data and jurisdiction. Error capture, correlation fields, and idempotency conventions do not establish regulatory compliance.

Under the proposed policy, routine repeated failures lose their individual diagnostic payloads after contributing to counts and boundary observations. That trade buys a smaller evidence set and a shorter inspection path, but it sacrifices the ability to recover a transient message or intermediate response detail that was never retained. If customer incident reconstruction requires that detail, retain a richer window in a separately governed store and include its storage, retrieval, and handling costs in the workload budget.

The stopping rule is concrete: discard duplicate delivery bodies, retain observation counts and category transitions, preserve representative evidence across release boundaries, and keep the release decision independently. When an incident later hinges on a discarded intermediate response, the investigation must acknowledge that gap rather than infer that the rollback caused recovery.

## Further reading

References for the monitoring boundaries and retry and cardinality guidance:

- [Prometheus instrumentation practices](https://prometheus.io/docs/practices/instrumentation/)
- [AWS Builders' Library on timeouts, retries, backoff, and jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/)
- [Sentry source-map documentation](https://docs.sentry.io/platforms/javascript/sourcemaps/)
- [Datadog Error Tracking documentation](https://docs.datadoghq.com/error_tracking/)
- [Healthchecks documentation](https://healthchecks.io/docs/)

If the common capability boundary fits your probe evidence workflow, start with the schemas and conventions in the [Infrai documentation](https://docs.infrai.cc).
