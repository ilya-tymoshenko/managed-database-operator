# ManagedDatabase decisions

## a. What if the create response is lost?

The controller installs a finalizer and writes `Creating` before POST.
Only the writer that wins the Kubernetes `resourceVersion` check can send
the request. A dial failure or this provider's pre-processing 503 permits
a retry after recording `Pending`.

After a 201, the controller logs the ID and writes it to status. If the
write fails, it keeps the result in memory. The work queue retries with
backoff while the same resource UID exists. The 10-second timeout applies
to one write. A restart loses any unsaved result.

A lost response, a 500 or an interrupted `Creating` with no known ID
leads to `CreateUnknown`. Blocking another POST prevents duplicates
but can leave a database that needs manual recovery.

## b. Which provider change would help?

Accept the resource UID as an optional idempotency key. Store the key
and result atomically with creation, return the original ID on replay and
reject conflicting payloads. Names can be reused. I'd show the team a
lost-response reproduction and estimate support time saved. At the demo
rate, about 15 of every 100 successful creates need manual investigation.
Existing clients could adopt the header incrementally.

## c. How long should deletion wait?

Keep the finalizer while cleanup is uncertain. Before DELETE, verify
`<name>-<uid>` to distinguish resources that share a name. The provider
still accepts duplicate full names. Retry transient failures every five
seconds. A 204 or confirmed absence of a known ID completes cleanup.
A missing or mismatched recovery ID blocks deletion. Waiting keeps
potentially orphaned data visible for investigation.

## d. What if the spec changes?

Keep the database and endpoint. Replacement would destroy data.
`kubectl get` shows observed settings. Wide output adds the requested
values. The mismatch warning survives failed refreshes and clears when
the spec matches again.

## e. What did I leave out?

This local controller assumes one provider. I omitted deployment
manifests, webhooks and metrics. I'd implement provider idempotency next
and test recovery by killing the process between creation and saving the ID.
