# ManagedDatabase decisions

## a. What if the create response is lost?

The controller installs a finalizer and writes `Creating` before POST.
Only the writer that wins the Kubernetes `resourceVersion` check can send
the request. A dial failure or this provider's pre-processing 503 permits
a retry after recording `Pending`.

After a 201, the controller logs the ID and retries saving it for up to
10 seconds. A longer outage can leave the ID only in logs. A 500, a lost
response or a later reconcile with `Creating` and no ID leads to
`CreateUnknown`. A crash before POST can leave no database. A crash after
POST can leave an unreachable one. Blocking here prevents a duplicate
as long as the status survives and the provider honors its 503 contract.

## b. Which provider change would help?

Accept the resource UID as an optional idempotency key. Store the key
and result atomically with creation, return the original ID on replay and
reject conflicting payloads. Names can be reused. I'd show the team a
lost-response reproduction and estimate support time saved. At the demo
rate, about 15 of every 100 successful creates need manual investigation.
Existing clients could adopt the header incrementally.

## c. How long should deletion wait?

Keep the finalizer while cleanup is uncertain. Check the name before
DELETE and retry transient failures every five seconds. A 204 or confirmed
absence of a known ID completes cleanup. An unverified recovery ID that
is missing or names another database blocks deletion. Waiting keeps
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
