# Hosted Application Logging Evidence for SaaS API Workers (Gaming Cron Jobs)

Retaining every diagnostic message gives a gaming support team more material to search, but it also makes the evidence of a disputed wallet credit harder to distinguish from repeated attempts. Resolve that trade-off by retaining the business outcome and its causal identifiers deliberately, while treating verbose diagnostics as a separately controlled stream. TL;DR: choose hosted application logging by testing whether a search can reconstruct one wallet operation across an API, a worker, and a scheduled reconciliation job; require explicit delivery, retention, and European location boundaries before comparing costs.

This note uses a proposed gaming SaaS workflow: an API accepts a wallet credit request, a worker applies the operation, and a cron job reconciles recorded outcomes. The application context includes Node.js and Postgres; the small Go example below specifies the evidence contract independently of either runtime. All identifiers, amounts, and test cases are illustrative design inputs, not observations from a production incident.

## How should hosted application logging connect SaaS API workers and cron jobs?

A customer reports that a reward never appeared. Searching for the customer's identifier may find a successful request, several worker messages, and a reconciliation warning, yet still leave the decisive question unanswered: did those messages describe one business operation retried several times, or several distinct operations? The evidence contract should make that distinction possible without requiring the support engineer to infer identity from timestamps or message wording.

Count operations first.

For this design, assign a stable operation identifier to the requested credit, an attempt identifier to each execution, and an event identifier to each distinct evidence record. Keep their meanings separate. Reusing an operation identifier across retries is intentional; reusing an attempt identifier for unrelated executions would destroy the distinction that the investigation needs. A trace identifier can connect diagnostics, but the business operation identifier should remain available to the reconciliation job even when it runs outside the original request.

The proposed search result should let an investigator read the requested amount, the authorized transition, and the recorded outcome against the same operation. For example, use operation `reward-017`, attempt `worker-02`, and an integer amount of `250` reward units, with the unit named explicitly. These values define a test fixture. They establish no currency conversion, actual player balance, or performance claim.

An exactly-once mindset means counting committed business effects, not counting success messages. Specify idempotency at the transaction boundary and keep the authoritative outcome with the business record; use searchable logs to explain how that outcome was reached. A collector acknowledging receipt should never be interpreted as proof that a wallet credit committed. Conversely, an absent search result should not authorize a second credit.

That distinction is the central correctness constraint. It also gives noise a concrete definition: a message is less useful when it cannot clarify identity, ordering, outcome, or the reason an outcome remains unknown.

## Derive the searchable contract from the business transition

Start with an explicit event schema rather than a list of messages that happens to be easy to emit. In this proposal, each outcome event carries the operation, attempt, event identifier, producer, schema version, and an outcome vocabulary agreed with the wallet service. The authoritative transaction reference is added only after the application has established it; do not label an operation committed merely because execution started.

The following Go helper constructs a proposed committed-outcome event. It neither commits a wallet transaction nor implements idempotency. Its precondition is that the caller has already established the committed business outcome and can supply its reference. Validation prevents incomplete identifiers from producing an apparently complete record, while the encoding error remains visible to the caller.

```go
package evidence

import (
    "encoding/json"
    "errors"
)

type CommittedOutcome struct {
    SchemaVersion int    `json:"schema_version"`
    EventID       string `json:"event_id"`
    OperationID   string `json:"operation_id"`
    AttemptID     string `json:"attempt_id"`
    Producer      string `json:"producer"`
    TransactionID string `json:"transaction_id"`
    Outcome       string `json:"outcome"`
    RewardUnits   int64  `json:"reward_units"`
}

func EncodeCommittedOutcome(
    eventID, operationID, attemptID, transactionID string,
    rewardUnits int64,
) ([]byte, error) {
    if eventID == "" || operationID == "" ||
        attemptID == "" || transactionID == "" {
        return nil, errors.New("committed outcome requires causal identifiers")
    }
    return json.Marshal(CommittedOutcome{
        SchemaVersion: 1,
        EventID: eventID,
        OperationID: operationID,
        AttemptID: attemptID,
        Producer: "wallet-worker",
        TransactionID: transactionID,
        Outcome: "committed",
        RewardUnits: rewardUnits,
    })
}
```

Keep event identity stable when resending the same encoded event. Give a genuinely new observation a new event identifier. Otherwise, an investigator cannot distinguish transport duplication from an additional observation, and a search interface that displays two copies may appear to show two credits.

The difficult boundary is between the business commit and publication of its evidence. For incidents that require an audit trail, consider persisting a pending evidence record alongside the business transition, then publishing it through a separate delivery process. Evaluate that design against the actual transaction model before adopting it. Merely calling a logging function after a commit leaves a gap to test: the process might stop before publication.

Keep the evidence small enough to inspect. This proposed schema deliberately excludes authentication credentials, payment instrument details, and free-form player chat. Data minimization is a design objective here; it does not establish compliance with any legal or contractual obligation. The relevant owners still need to define permitted fields, access, deletion, retention, and the evidence required for a dispute.

## Preserve useful distinctions without indexing every dimension

Prometheus instrumentation guidance gives a useful boundary between two observability tasks. It warns about the cardinality consequences of labels and advises against using labels for unbounded sets of values, including user identifiers. Operation identifiers belong in the proposed searchable evidence records; they should not become a metric label for every wallet operation. Use aggregate metrics to notice a change and a targeted evidence search to investigate its cause.

This is a selection policy.

For the proposed workflow, retain committed outcomes and explicit reconciliation findings under the incident-evidence policy, while controlling routine execution diagnostics separately. An unsuccessful attempt can still be useful evidence, particularly when it explains why the operation remains unresolved, but repeated progress messages should not crowd out the one record that establishes the business result. Define that policy by event purpose rather than severity alone: an ordinary successful transition may be precisely what a disputed-credit investigation needs.

Delivery behavior belongs in this decision. The Logback appender documentation describes asynchronous logging behavior, including queue and discarding controls; it is evidence that queue policy deserves explicit inspection, not a claim about the implementation of a Node.js application. For any candidate pipeline, ask what happens when the queue fills, when shutdown begins, and when the receiver is unavailable. Record whether producers wait, records are discarded, or delivery is retried. Do not infer those answers from an asynchronous API name.

For a European deployment, require documented answers about the location of ingestion, stored records, indexes, backups, and administrative access. Treat an available region as one part of that review. An incident logging design cannot certify residency or compliance from a region label, and the appropriate boundary depends on the application's contractual and regulatory obligations.

## Compare collection policies against the same dispute

Only after establishing the evidence contract does a hosted logging comparison become useful. Run the same proposed wallet dispute through each candidate and compare the recovered explanation. No particular product is required for this exercise.

| Proposed policy | Information it preserves | Boundary to test |
| --- | --- | --- |
| Retain all routine diagnostics | Detailed execution context | Whether repeated messages obscure the operation and exceed the intended retention budget |
| Retain only warnings and errors | Reported exceptional conditions | Whether a successful credit disappears from the investigation |
| Retain selected business evidence plus controlled diagnostics | Business identity and outcome with optional execution detail | Whether event selection misses an unresolved transition or reconciliation finding |

The third policy is the starting hypothesis for this gaming workflow because the investigation asks what happened to a specific credit. It still has to earn acceptance. Selection introduces schema ownership and review work, and a mistaken selection rule can remove the only useful observation just as effectively as an undersized delivery queue.

Make the exercise discriminating: submit one credit, repeat the request with the same idempotency identity, replay delivery of one outcome event, and delay one worker attempt until after a reconciliation run. These are proposed test cases. Acceptance means that an investigator can distinguish the business operation, its attempts, the duplicate evidence delivery, and the later reconciliation observation without claiming a second committed credit from message count alone.

Then test absence.

Interrupt the path between business commit and evidence publication, restore delivery, and verify the recovery behavior promised by the design. If a committed operation remains unsearchable, the result should be an explicit evidence gap to investigate through the authoritative record; it should never silently become a conclusion that the operation failed.

Commercial evaluation follows that exercise. Compare the chargeable dimensions actually documented for each candidate, including ingestion, indexing, retention, and retrieval where applicable. A small invoice would not compensate for a search result that cannot settle the dispute, while retaining unnecessary diagnostic volume can make the selected policy harder to sustain. No universal price threshold follows from this design.

## Roll out one evidence contract at a time

Begin with the wallet credit workflow and schema version `1`. Have the API, worker, and scheduled reconciliation owners agree on identifier semantics, then run the dispute fixtures through a staging pipeline and record the expected searches alongside the schema. Include field minimization and access review before copying real player data into the destination.

Ship a limited production rollout only after the delivery interruption and duplicate-operation cases have defined outcomes. Track unexplained evidence gaps and review a sample of reconstructed operations against authoritative transaction records. If the contract changes, preserve the meaning of existing records and document how investigators should interpret each version.

The decision rule is compact: retain enough evidence to explain one customer's wallet operation, prove that repeated execution does not imply repeated business effect, and make uncertainty visible. Expand coverage when those properties survive the complete API, worker, and cron path.

## Sources

References:

- Prometheus instrumentation best practices: label cardinality and instrumentation guidance. https://prometheus.io/docs/practices/instrumentation/
- Logback manual, Appenders: asynchronous delivery, queue behavior, and appender configuration boundaries. https://logback.qos.ch/manual/appenders.html
