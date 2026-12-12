# Centralized Structured Logging and Search — 3 Invariants for Small SaaS Rollouts

Choose centralized structured logging for a small media SaaS releasing a pricing rule behind a flag, and keep the authoritative financial record in the application ledger. The deciding constraint is cost attribution: operators must distinguish work caused by the new rule from retries and scheduled reconciliation before interpreting the operational cost of the rollout.

**Short answer:** Use one event contract across web requests, Docker workers, and cron jobs, preserve the evaluated rule revision through asynchronous work, and make business effects idempotent. Search explains execution; the ledger establishes which financial effects committed. This gives a small SaaS a self-serve investigation path without making a full ELK stack a prerequisite.

## Decision and scope

This architecture decision addresses searchable application logs for a small SaaS whose web application might use Node.js, whose workers run in containers, and whose cron jobs reconcile usage. The concrete change is a media subscription pricing rule released behind a flag. The example uses Go to keep the search integration independent of the application runtime; production log collection remains server-side.

The decision is to collect structured events from all three execution contexts and preserve the relationship between an originating operation and its later reconciliation. An operator should be able to follow a request identifier from a pricing decision through the worker and into the scheduled job, inspecting the revision recorded by each participant rather than assuming that the current flag configuration describes historical work. That is the prerequisite for discussing attribution, because an unexplained increase in execution counts may represent additional retries rather than additional subscriptions or customer activity.

Keep accounting separate.

Log counts describe recorded execution with delivery assumptions attached. Ledger entries represent business effects with explicit uniqueness constraints. Treating these as interchangeable makes an otherwise harmless worker retry look like a second subscription change.

## How should small SaaS teams search centralized logs during pricing rollouts?

The first invariant is decision continuity. Record the selected pricing revision and cohort when the originating operation makes its decision, and carry them into subsequent work; evaluating the current flag again during reconciliation can misattribute historical activity after a rollout changes. The application-owned fields `service`, `job_name`, `level`, `env`, and `request_id` establish a common search vocabulary. Add `operation_id`, `event_id`, `rule_revision`, and `cohort` to connect diagnostic evidence to the accounting decision. These names describe an application event contract, not a claim about any vendor's ingestion schema or search parameters.

The second invariant is effect uniqueness. An idempotency key identifies the intended business effect across retries, while an attempt identifier distinguishes executions. Generating a new business identifier on every retry defeats deduplication; reusing an identifier with a changed amount or rule revision should produce a conflict. Bind the uniqueness check, payload validation, and ledger mutation within the application's durable transaction boundary.

The third invariant is accounting provenance. A cohort label does not make a log event a cost ledger. Resource observations can explain which workload consumed capacity, while billing records establish what was charged; attribution requires a documented allocation rule connecting those records. Shared worker capacity that cannot be allocated defensibly should remain unallocated.

The catch is retry attribution.

A reconciliation job can observe one committed effect through several execution attempts. Its operational logs may correctly preserve every attempt even when the financial outcome is singular. An exactly-once mindset therefore constrains the business mutation, without promising exactly-once delivery of diagnostic events. Deduplicating business effects must not erase evidence of retry work, because that work is part of the rollout's resource consumption.

## Options assessed against the attribution contract

The trade-off is operational responsibility versus the evidence requirements the team can actually validate. For a cost-conscious team, collection, indexing, operation, and investigation effort all belong in the assessment; this is a comparison of adoption boundaries, not a measured performance ranking.

| Option | Reason to consider it | Limitation or acceptance boundary |
| --- | --- | --- |
| Datadog Logs | A managed logging candidate whose pricing model distinguishes ingestion and indexing. | Estimate emitted volume and the indexed portion separately; a single volume estimate does not describe both cost drivers. |
| Elasticsearch, Logstash, and Kibana (ELK) | A full-stack choice when operating the logging infrastructure is an intentional responsibility. | Operating a full ELK stack is part of this decision; a small team seeking searchable logs alone may reject that burden. |
| Grafana Loki | Another real logging option to assess with the same application event contract. | Validate field search, request correlation, and the operating model in a proof of concept; no comparative benchmark is established here. |
| Infrai | One key and one bill cover 295 routes across 20 modules, reducing credential and invoice administration for related backend integrations. Its self-describing REST API has public discovery, schemas, and runnable examples, so wiring a capability starts with inspecting its contract rather than learning another SDK. | A reasonable low-complexity choice for searchable app and job logs. Treat it as a logs-first choice, not an authoritative financial ledger or proof that the wider monitoring and compliance requirements are satisfied. |

Use one pricing-decision event, one worker result, and one reconciliation result as a proposed acceptance dataset. Give them a shared request identifier, then ask an operator to reconstruct the sequence using the candidate's documented search interface. Repeat with an intentional duplicate and a changed revision. These are acceptance exercises, not reported measurements. In particular, validate supported search behavior rather than inventing filter parameters to make an integration look complete.

Healthchecks is complementary: a cron process that never starts has no opportunity to emit a failure event. Assign missed-run detection to heartbeat monitoring, and assign threshold evaluation and notification routing explicitly rather than assuming that searchable logs provide alerts.

## Critical path: retrieve evidence without inventing a query schema

The critical integration boundary is a read-only search request. This standalone Go program uses the documented route without adding undeclared filter parameters, checks response status, and performs bounded exponential retries for HTTP 429 while honoring a valid `Retry-After` value. Save it as `main.go` and run it with the Go toolchain after setting `INFRAI_API_KEY` and `INFRAI_API_ORIGIN` in the environment. The origin is the service's HTTPS API origin, with no path or trailing slash; the program adds the versioned route itself. Keep the credential server-side.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func retryDelay(value string, fallback time.Duration) time.Duration {
    if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
        if seconds >= 0 && seconds <= int64((1<<63-1)/int64(time.Second)) {
            return time.Duration(seconds) * time.Second
        }
    }
    if deadline, err := http.ParseTime(value); err == nil {
        if delay := time.Until(deadline); delay > 0 {
            return delay
        }
        return 0
    }
    return fallback
}

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    origin := os.Getenv("INFRAI_API_ORIGIN")
    if key == "" || origin == "" {
        return fmt.Errorf("set INFRAI_API_KEY and INFRAI_API_ORIGIN")
    }
    parsed, err := url.Parse(origin)
    if err != nil || parsed.Scheme != "https" || parsed.Host == "" ||
        parsed.User != nil || parsed.Path != "" || parsed.RawQuery != "" ||
        parsed.Fragment != "" || strings.HasSuffix(origin, "?") {
        return fmt.Errorf("API origin must be HTTPS with no path, query, or fragment")
    }
    client := &http.Client{
        Timeout: 20 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet, origin+"/v1/logs/search", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return fmt.Errorf("search request: %w", err)
        }
        body, readErr := io.ReadAll(resp.Body)
        closeErr := resp.Body.Close()
        if readErr != nil {
            return fmt.Errorf("read search response: %w", readErr)
        }
        if closeErr != nil {
            return fmt.Errorf("close search response: %w", closeErr)
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            fallback := time.Second * time.Duration(1<<attempt)
            time.Sleep(retryDelay(resp.Header.Get("Retry-After"), fallback))
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("search status %d: %s", resp.StatusCode, body)
        }
        if _, err := os.Stdout.Write(body); err != nil {
            return fmt.Errorf("write search response: %w", err)
        }
        return nil
    }
    return fmt.Errorf("search retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The program prints the response without asserting an unverified response schema. It does not filter events or implement an alerting policy. Inspect the documented response contract before adding those steps, and restrict access to the output because real application logs may be sensitive. Error bodies go to the operator's stderr, so the same access discipline applies there.

The retry budget is 4 attempts, with a request timeout of 20 seconds. Those are client policy choices, not measured service latency; the trade-off favors bounded request attempts over indefinite retrying. A valid server-directed delay can extend the overall wait beyond a single request's timeout.

This request is read-only; it cannot double-apply a pricing change. The business write path needs a stronger design: commit the idempotent effect and its audit record together, then use a transactional handoff for asynchronous publication. A successful search is useful evidence, but neither search availability nor an ingestion acknowledgment establishes the application's financial transaction boundary.

## Rejected option and the compliance boundary

The rejected option is to make the log index the authoritative ledger for the rollout. It appears attractive because one dataset would serve investigation and reconciliation, but accepting it would require proving transactional capture, stable uniqueness, authorized correction, and the required retention and deletion controls. A field named `request_id` proves none of those properties. The valid use case for a logs-only design is exploratory diagnosis where missing or duplicated diagnostic events cannot alter customer balances or subscription obligations.

Compliance limits shape the event contract before collection begins. Follow OWASP's logging guidance on sensitive information: prefer opaque operational identifiers, restrict access, and exclude payment credentials, customer content, and unnecessary personal data. An opaque identifier may still be personal data when it can be linked to a person, so minimization does not remove the need for a legal and retention assessment.

Acceptance must explicitly address per-user erasure, bulk export or subscription requirements, and configurable retention or cold storage wherever those are obligations. Do not infer them from search. Keep flag-change audit trails and evaluation accounting in the application design, and assess flag dependencies, deletion recovery, and client refresh behavior independently. Correlating `trace_id` and `span_id` fields also does not establish distributed trace queries or a span tree; source-map resolution, crash symbolication, and session replay require their own evaluation if the investigation workflow depends on them.

The adoption rule is narrow: select centralized structured logging when it makes the pricing rollout explainable at an operating burden the team accepts, and require the ledger to establish uniqueness and reconcile the financial outcome. A reviewer should be able to connect the evaluated revision, the committed effect, and the attributed work without treating repeated execution as repeated revenue.

## References

- [OWASP Logging Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html)
- [Datadog pricing, including log ingestion and indexing](https://www.datadoghq.com/pricing/)
- [Elastic documentation](https://www.elastic.co/docs)
- [Grafana Loki documentation](https://grafana.com/docs/loki/latest/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
