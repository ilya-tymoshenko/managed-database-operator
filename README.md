# Take-home: ManagedDatabase operator

We would much rather see 200 lines you can defend than 2000 you cannot.

The Go controller watches `ManagedDatabase` resources in all namespaces of
the current cluster. It records each creation attempt in Kubernetes before
calling the provider, then follows the database by ID. The provider name
includes the resource UID, so two resources called `orders` in different
namespaces or created at different times have distinct external names.
A finalizer keeps the resource visible until cleanup is confirmed.

[Run locally](#run-locally) · [Recover a blocked request](#recover-a-blocked-request) · [Design decisions](DECISIONS.md) · [Assignment](#what-you-are-building)

## Run locally

Use Go 1.26+, Docker, kind and kubectl. From the repository root, run
`make up` once. Skip it if the services are running, since it replaces
the in-memory provider. Check that the current context is `kind-take-home`.

Run one controller instance per cluster. It watches all namespaces and
does not use leader election.

```sh
make check
kubectl apply -f config/crd.yaml
kubectl wait --for=condition=Established crd/manageddatabases.demo.example.com
go run .
```

In another terminal, apply the [orders example](#what-you-are-building).
The CRD limits `spec.engine` to 1–64 characters because the controller
also copies the engine name into `status`.

```sh
kubectl get manageddatabase -o wide -w   # Ctrl+C stops the watch
kubectl describe manageddatabase orders
kubectl delete manageddatabase orders --wait=false
go test ./...
```

Keep the controller running through deletion. `ENGINE` and `SIZE` show the
last confirmed values. Wide output adds the endpoint and requested values.
Check `status.message` for unsupported changes or stale observations.

The default provider is `http://localhost:8080`. For another address, run
`go run . -api http://127.0.0.1:8081`. Supply an HTTP or HTTPS URL with a
host and optional port. The controller adds `/databases` itself and rejects
paths, credentials, queries and fragments before connecting to Kubernetes.
Keep the same provider across restarts. URL validation cannot identify
a different provider running at a valid address.

If `status.message` reports an unexpected HTTP 404, check the address and
routing. During deletion the controller keeps the finalizer and retries
until the provider confirms deletion or reports that the known ID is missing.

## Recover a blocked request

If Kubernetes goes down after creation, keep the controller running.
It holds the returned ID in memory and retries the status write. After a
provider 503, it can also recover a `Pending` write if the connection to
Kubernetes failed before sending it. Restarting loses unsaved results.

If `CreateUnknown` persists, stop all controller instances. Compare the
expected external name below with the controller logs and provider records.
In this demo a human can also use [diagnostics](provisioner/README.md#diagnostics).

```sh
kubectl get manageddatabase orders -o jsonpath='{.metadata.name}{"-"}{.metadata.uid}{"\n"}'
```

The provider allows duplicate names, even with a UID suffix. Verify the ID
before proceeding. The controller blocks names without the expected UID,
including older databases named simply `orders`. If in doubt, keep the
resource blocked and contact the provider. Choose only the confirmed case.

**The provider confirms the ID.** Replace the placeholder with that ID.
On restart the controller checks the full external name before using the database.
A pending deletion will delete it.

```sh
kubectl patch manageddatabase orders --subresource=status --type=json -p='[
  {"op":"test","path":"/status/state","value":"CreateUnknown"},
  {"op":"add","path":"/status/externalID","value":"<verified-id>"}
]'
```

**The provider confirms that no database was created and no request is
still in flight.** Only then allow a new attempt. A single failed lookup
does not establish this. If deletion is pending, the controller will
release its finalizer without creating anything.

```sh
kubectl patch manageddatabase orders --subresource=status --type=json -p='[
  {"op":"test","path":"/status/state","value":"CreateUnknown"},
  {"op":"replace","path":"/status","value":{"state":"Pending"}}
]'
```

Restart with `go run .` using the same provider address.

---

## What you are building

This repository contains a running "provisioning API": a fake external service
that creates databases. Your task is to write a Kubernetes operator in Go so
that people can order databases declaratively:

```sh
kubectl apply -f - <<'EOF'
apiVersion: demo.example.com/v1alpha1
kind: ManagedDatabase
metadata:
  name: orders
spec:
  engine: postgres
  sizeGB: 20
EOF
```

```
$ kubectl get manageddatabase
NAME     ENGINE     SIZE   STATE   AGE
orders   postgres   20     Ready   47s
```

Deleting the resource must delete the database in the external API.

## Getting started

You need Docker, `kind`, `kubectl` and Go.

```sh
make up      # kind cluster named "take-home" + provisioning API on :8080
make check   # both are alive
make logs    # follow the API log, useful while debugging
make reset   # wipe the API's state, keep the cluster
make down    # tear everything down
```

The API is reachable from your machine at `http://localhost:8080`. Running your
controller locally against the cluster is fine and expected; you do not need to
containerise it.

If building the container image is awkward on your network, run the API
straight from source instead. It has no dependencies beyond the standard
library:

```sh
make provisioner-local
```

Read [`provisioner/README.md`](provisioner/README.md) before you start. It
describes the endpoints and, more importantly, the ways the service misbehaves.

## Requirements

1. `status` reflects reality. Someone running `kubectl get` and
   `kubectl describe` can tell whether the database is being provisioned, ready
   or failed, and how to connect to it once it is ready.
2. Deleting the custom resource deletes the external database.
3. **One custom resource must never result in two databases.** This has to hold
   even if your controller is killed at an arbitrary moment and restarted.
4. The controller keeps working while the API is unreliable.

Requirement 3 is the interesting one. Read the provisioner README carefully
before deciding how to satisfy it.

## Explicitly not required

No admission webhooks. No multi-tenancy. No metrics, dashboards or tracing. No
production hardening. A single namespace is fine. A couple of unit tests on the
core decision logic is enough; we are not looking for coverage.

Scaffolding the project with `kubebuilder` or `operator-sdk` is fine.

## Deliverables

**1. The code**, in a git repository with a readable history.

**2. `DECISIONS.md`**, one page maximum, answering these five questions:

- **a.** The API can create a database and then lose the response. How does
  your controller avoid creating a duplicate on the next reconcile? What risk
  remains that you did not eliminate?

- **b.** What would you change about this external API to make your job easier?
  How would you argue for it to the team that owns it and has its own backlog?

- **c.** Deleting the external database can keep failing. Do you block deletion
  of the custom resource indefinitely, or give up at some point and let it go?
  Justify the choice you made.

- **d.** Someone edits `sizeGB` after the database exists. The API has no
  resize operation. What does your controller do, and what does the user see?

- **e.** What did you deliberately leave out, and what would you do next?

**3. How to run it.** A few lines in the README. A short screen recording is
welcome but not required.

## On AI tools

Use whatever you like. 

