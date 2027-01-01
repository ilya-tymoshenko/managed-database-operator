# ManagedDatabase decisions

## a. What if the create response is lost?

Before sending a POST, the controller installs a finalizer and writes
`Creating` using the object's `resourceVersion`. Only the writer that wins
that update can send the request. A dial failure or this provider's
pre-processing 503 permits another attempt. After a 201, only saving the ID
is retried.

A 500, lost connection after sending, or restart with `Creating` and no ID
leaves the resource in `CreateUnknown`. Replaying the POST could create a
second database. A crash before sending can therefore leave no database,
and a crash after sending can leave one we cannot find. Both cases require
provider assistance. The guarantee depends on retaining the resource's
status and on the provider's 503 contract.

## b. What would help most?

Accept the Kubernetes UID as an idempotency key. Store the key and result
atomically with creation, return the original ID on replay, and reject
conflicting payloads for the same key. Names can be reused after deletion.
I'd bring the provider team a lost-response reproduction and the cost of
manual recovery. An optional header lets existing clients keep working.

## c. How long should deletion wait?

Keep the finalizer until DELETE returns 204 or 404. Retry failures every
five seconds. A timeout alone cannot prove cleanup. If creation was
ambiguous, block deletion until an operator verifies the outcome. A visible
stuck resource is preferable to a forgotten database that may hold data.

## d. What if the spec changes?

Keep the original database and endpoint. Report its actual state and show
both requested and actual settings in `status.message`. Reverting the edit
clears the warning. Replacement would destroy data.

## e. What did I leave out?

The controller runs locally against one provider. I left out deployment
manifests, admission webhooks and metrics. My first follow-up would be
automatic recovery using provider idempotency, tested by killing the
controller between the external write and the status update.
