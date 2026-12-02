# API Feature Flag Guard: Request Evidence for Bounded Incident Reconstruction

For a B2B SaaS API, retain one compact feature flag decision per request, tied to the customer's operation, before allowing a guarded handler to proceed. The retention bill has several terms: evidence written, evidence retained, indexes maintained, and evidence retrieved during an investigation. Start with retained bytes. In an illustrative storage budget, replacing a 2,048-byte request snapshot with a 256-byte decision record reduces that term eightfold at the same request count and retention duration; these are design assumptions, not measured record sizes or a provider's prices.

Short answer: place the feature flag check at the request boundary, persist its decision and configuration revision, and pass the same decision into the handler. Keep business idempotency separate from request correlation. Retain the evidence needed to explain why a customer operation was admitted or denied; give bulky request diagnostics a shorter, explicitly bounded lifetime.

The familiar Express middleware question—how to check a feature flag on every Node.js API request—therefore has a second requirement for incident reconstruction: the check must leave evidence that survives a flag change. The focused Go example below expresses that middleware contract without depending on a particular flag service. Its subject is a customer's guarded ledger export, where explaining a refusal can matter as much as explaining a completed export.

## What actually dominates the retention budget?

Model retained evidence as request count multiplied by average persisted bytes per decision and the number of days retained. That is a storage-volume model, not a complete invoice: replication, compression, indexes, write operations, and retrieval must be accounted for separately using the deployment's actual configuration. The useful first question is whether payload copies dominate the persisted record. If they do, reducing their lifetime or excluding them changes the dominant term without sacrificing the decision itself.

Consider an explicitly hypothetical workload of 1,000,000 guarded requests per day with a 30-day evidence window. At 2,048 bytes per request, the uncompressed records occupy 61.44 GB in decimal units. At 256 bytes, they occupy 7.68 GB. Both calculations exclude all storage overhead. Neither number establishes that a particular schema fits its budget; serialized identifiers and indexing choices need measurement before deployment.

Measure the bytes.

For the ledger export, a proposed durable record contains an opaque tenant reference, an attempt identifier, a business operation reference, the guarded capability, the decision, a reason code, the configuration revision used, and an evaluation timestamp. A deployment identifier is useful when investigating differences between running revisions. Full request bodies and duplicated customer profiles should have to justify their place in that record, because every retained copy extends both the storage footprint and the scope of sensitive material available to an investigator.

This schema deliberately preserves an explanation of admission. It does not promise to reproduce the complete request. If exact reevaluation is required, retain a suitably protected snapshot of the relevant evaluation inputs and the corresponding rule revision; a revision string alone cannot supply deleted configuration or missing context. That stronger requirement changes the budget and the privacy review.

## What should a feature flag check retain per request?

The evidentiary question is precise: for tenant `tenant_demo`, operation `export_demo`, and attempt `attempt_demo`, which policy revision admitted the export, and what happened after admission? Those are illustrative identifiers. Keeping the request attempt distinct from the business operation prevents an investigation from collapsing several retries into one apparent request, while keeping a common operation reference lets reconciliation find those retries again.

A second evaluation inside the handler would create an avoidable ambiguity if configuration changed between checks. Evaluate once for this boundary and carry the result forward. If the workflow includes another independently guarded action, record it as a separate decision with its own boundary name; do not silently overwrite the admission decision.

The audit trail and the business result answer different questions.

An allowed flag decision means the handler may run. It is not proof that an export completed, that a ledger entry committed, or that an authorization check succeeded. Require authentication, tenant validation, and authorization before this gate, then associate the eventual business outcome with the same operation reference.

Feature availability should not become a substitute for access control.

An exactly-once mindset demands explicit uniqueness boundaries. Deduplicate repeated delivery of the same audit event using its attempt identifier and boundary, but preserve distinct request attempts. Separately enforce business idempotency for the export operation in the component responsible for that operation. A middleware flag check cannot supply that guarantee.

## A request guard that records evidence before execution

For an Express route guard, specify this ordering in the middleware contract: obtain trusted request context, evaluate the flag, record the outcome, and either stop or continue. The Go implementation makes the ordering concrete. It is a complete package-level example of the guard; adapters for identity, evaluation, and durable storage belong to the application.

```go
package guard

import (
	"context"
	"net/http"
	"time"
)

type Identity struct {
	TenantID    string
	AttemptID   string
	OperationID string
}

type Decision struct {
	Allowed  bool
	Revision string
	Reason   string
}

type Evidence struct {
	Identity
	Boundary  string
	Decision  Decision
	Evaluated time.Time
}

type Evaluator interface {
	Evaluate(context.Context, string, string) (Decision, error)
}

type Audit interface {
	// Record returns nil only after durable acceptance.
	// Repeating an attempt and boundary must preserve the first event.
	Record(context.Context, Evidence) error
}

type evidenceKey struct{}

func FromContext(ctx context.Context) (Evidence, bool) {
	e, ok := ctx.Value(evidenceKey{}).(Evidence)
	return e, ok
}

func Guard(
	evaluator Evaluator,
	audit Audit,
	identity func(*http.Request) (Identity, bool),
	next http.Handler,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, ok := identity(r)
		if !ok || id.TenantID == "" || id.AttemptID == "" || id.OperationID == "" {
			http.Error(w, "invalid request context", http.StatusBadRequest)
			return
		}

		const boundary = "ledger_export"
		d, err := evaluator.Evaluate(r.Context(), boundary, id.TenantID)
		if err != nil {
			d = Decision{Allowed: false, Reason: "evaluation_unavailable"}
		}
		e := Evidence{
			Identity: id, Boundary: boundary, Decision: d,
			Evaluated: time.Now().UTC(),
		}
		if err := audit.Record(r.Context(), e); err != nil {
			http.Error(w, "request not admitted", http.StatusServiceUnavailable)
			return
		}
		if !d.Allowed {
			http.Error(w, "capability unavailable", http.StatusForbidden)
			return
		}

		ctx := context.WithValue(r.Context(), evidenceKey{}, e)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
```

The identity adapter must derive tenant membership from authenticated context and supply an attempt identifier whose uniqueness the service controls. An untrusted caller should not be able to reuse another tenant's event key.

The operation reference may come from a validated business idempotency key, but validation and tenant scoping remain application responsibilities.

Here, an evaluation error becomes a recorded denial with an explicit reason, while failure to obtain durable audit acceptance prevents handler execution. That is a proposed policy for an evidence-sensitive boundary, with an availability cost: an unavailable evidence sink can stop otherwise eligible work. A less restrictive boundary could adopt a different policy, but its incident report would need to acknowledge missing evidence. Neither choice should be hidden inside a default flag value.

Durable acceptance also needs a precise implementation contract.

The main trade-off is availability: this synchronous guard is not suitable for a boundary that must continue processing when its audit sink is unavailable. Its limitation is deliberate; an alternative requires a durable local acceptance mechanism and an explicit policy for what happens when that mechanism reaches capacity.

A successful log call is insufficient evidence of persistence unless the adapter provides that guarantee. If acceptance is ambiguous after a timeout, preserve the same event identity when retrying the write; the storage adapter must detect conflicting content rather than silently replacing the original decision. This example does not implement that adapter or the export's idempotency mechanism.

## Test the evidence boundary through deployment and reconciliation

Use behavior tests to establish three boundaries:

- A denied request never reaches the handler.
- An allowed request reaches it once per invocation.
- An audit write failure prevents admission.

Then test the ambiguity that usually matters more than the happy path: the store accepts an event but the caller loses its acknowledgment. A retry must leave a coherent audit trail, while a new HTTP attempt remains distinguishable from the original. These tests validate the storage contract; mocking a successful `Record` call alone cannot establish durability.

Configuration changes need a separate test.

Change the available revision after evaluation and verify that the handler receives the captured decision. During deployment, keep the evidence schema readable across the revisions that may run concurrently, and include the deployed revision in the persisted envelope when reconstruction requires distinguishing their behavior. Reconciliation should join admission records to operation outcomes and explicitly expose admitted attempts with no known terminal outcome, rather than interpreting their absence as success.

Metrics have a narrower job. Use bounded dimensions such as boundary and decision reason to monitor admission behavior; keep tenant references, request identifiers, and operation keys in the evidence store. The metric naming guidance in reference [1] warns that each label combination creates another time series and advises against high-cardinality labels. Turning every audit identifier into a metric label moves the retention problem into a different subsystem.

Severity is another separate dimension. RFC 5424 defines syslog severity values [2]; it does not establish that every feature denial is an error. Choose severity according to the operational condition, while retaining the decision reason as structured evidence. An expected denial and an evaluator failure should remain distinguishable even if both stop the request.

## Retention boundaries define what an investigation can establish

Choose the evidence window from the customer incident response requirement and the applicable data obligations, then verify that rule revisions remain available for the same window where reconstruction depends on them. Neither a 30-day example nor an audit-shaped schema establishes compliance. Access restrictions, deletion obligations, retention holds, and the admissibility of particular evidence require review against the organization's actual contractual and legal requirements; these two technical references do not settle those questions.

Compact decision records reduce the amount investigators must search and the volume the team must manage, but require disciplined schema ownership and correlation with business outcomes. Detailed diagnostics help explain unexpected evaluator behavior, yet carrying them through the entire evidence window expands the data that must be secured, searched, and eventually deleted.

Measure both serialized size and investigation usefulness before fixing the retention policy.

Deliberately stop keeping full request payloads and verbose evaluation diagnostics after their shorter diagnostic window, while preserving the bounded decision record for the agreed evidence window. When a customer reports an incident later, that choice can establish which recorded revision admitted an attempt and whether a correlated outcome exists. It may no longer establish every input that produced the decision. That is the reconstruction capability being surrendered, and the retention policy should say so before an incident makes the distinction urgent.

## References

[1] Metric naming and label guidance supports the distinction between bounded operational metrics and per-request evidence. [2] Syslog severity definitions support the separation of operational severity from a business admission decision. The storage calculations above are illustrative arithmetic; the guard and retention policy are proposed engineering designs.

## Further reading

- [1] https://prometheus.io/docs/practices/naming/
- [2] https://datatracker.ietf.org/doc/html/rfc5424
