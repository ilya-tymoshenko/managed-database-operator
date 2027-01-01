# ManagedDatabase decisions

## a. What if the create response is lost?

The controller installs a finalizer and writes `Creating`. Only the writer
that wins the `resourceVersion` check may POST. A lost response, HTTP 500 or
a restart in `Creating` without an ID leads to `CreateUnknown`. Blocking a
second POST prevents duplicates but can require manual recovery.

After a dial failure or HTTP 503, the controller records `Pending` before
retrying POST. This provider returns 503 only before processing a request.
A proxy returning 503 after creation could trigger a duplicate. Retry the
`Pending` write only on a conflict or dial failure. A lost acknowledgement
could mean `Pending` already enabled another POST.

After a 201, the controller logs the ID and retries saving it with backoff
for the same UID. Each write gets 10 seconds. A restart loses the in-memory
copy.

## b. Which provider change would help?

Accept the resource UID as an optional idempotency key. Store the key and
result atomically with creation, return the original ID on replay and reject
conflicting payloads. I'd demonstrate a lost response and estimate support
time saved. At the demo rate, about 15 in 100 successful creates need manual
investigation. Existing clients could adopt the header incrementally.

## c. How long should deletion wait?

Wait indefinitely so potentially orphaned databases remain visible.
Verify `<name>-<uid>` before DELETE. The provider still allows duplicate
names. A 204 or a JSON 404 with `no such database` for a known ID confirms
cleanup. Retry routing errors and transient failures every five seconds.
A missing or mismatched recovery ID blocks deletion.

## d. What if the spec changes?

Keep the database and endpoint. Replacement would destroy data.
`kubectl get` shows observed settings. Wide output adds the requested
values. The mismatch warning survives failed refreshes and clears when
the spec matches again.

## e. What did I leave out?

This local controller assumes one provider. I omitted deployment
manifests, webhooks and metrics. I'd implement provider idempotency next
and test recovery by killing the process between creation and saving the ID.
