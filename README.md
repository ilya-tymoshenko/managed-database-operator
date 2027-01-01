# ManagedDatabase Operator

A Kubernetes operator written in Go. Apply a `ManagedDatabase` resource to
provision a database through the [demo API](provisioner/README.md). The
operator reports the connection endpoint in `status` and handles cleanup
when you delete the resource.

[Quick start](#quick-start) · [Failure handling](#failure-handling) · [Design decisions](DECISIONS.md) · [Tests](#tests) · [Recovery](#recovery) · [Assignment](#assignment)

```console
$ kubectl get manageddatabase
NAME     ENGINE     SIZE   STATE   AGE
orders   postgres   20     Ready   47s
```

The provider can create a database and lose the response. To prevent a
duplicate, the controller records `Creating` in Kubernetes before sending
the request. If the outcome is uncertain, it pauses that resource in
`CreateUnknown` while continuing to process others.

## Quick start

You'll need Go 1.26+, Docker, kind, kubectl and Make. Run one controller
instance per cluster. It watches all namespaces and has no leader election.

**1. Start the local environment.** Run these commands from the repository
root. If the cluster and provider are already running, skip `make up`.
Repeating it replaces the in-memory provider and erases its data.

```sh
make up
make check
kubectl config current-context  # expected: kind-take-home
```

**2. Install the [CRD](config/crd.yaml) and start the controller.**
Keep this terminal open through deletion.

```sh
kubectl apply -f config/crd.yaml
kubectl wait --for=condition=Established crd/manageddatabases.demo.example.com
go run .
```

**3. Request a database in a second terminal.** The CRD limits
`spec.engine` to 1–64 characters because the controller also copies the
engine name into `status`.

```sh
kubectl apply -f - <<'YAML'
apiVersion: demo.example.com/v1alpha1
kind: ManagedDatabase
metadata:
  name: orders
spec:
  engine: postgres
  sizeGB: 20
YAML

kubectl get manageddatabase orders -o wide -w
```

Provisioning normally takes 20–60 seconds. Press Ctrl+C to stop the watch.
Wide output includes the endpoint and requested settings. For a blocked
or failed request, check `status.message` with the command below.

```sh
kubectl describe manageddatabase orders
```

**4. Delete the database.** The [controller](controller.go) keeps a
finalizer on the resource until it can confirm cleanup. If the resource
stays in `CreateUnknown`, follow the [recovery steps](#recovery).

```sh
kubectl delete manageddatabase orders --wait=false
```

<details>
<summary>Use a different provider address</summary>

The default is `http://localhost:8080`. To override it, run
`go run . -api http://127.0.0.1:8081`. The [HTTP client](database.go)
adds `/databases` and rejects paths, credentials, queries and fragments.
Use the same provider across restarts. A valid URL can still point to
a different provider.

</details>

## Failure handling

| Event | Controller behavior |
| --- | --- |
| Connection fails before POST or the provider returns 503 | Records `Pending` and retries. The provider sends 503 before processing the request. |
| The create response is lost or the process restarts in `Creating` without an ID | Blocks another POST and reports `CreateUnknown`. |
| Kubernetes is unreachable after a successful POST | Keeps the ID in memory and retries the status write. Keep the controller running until the write succeeds. |
| The requested engine or size changes | Preserves the database and endpoint. Reports the actual settings and explains the mismatch in `status.message`. |
| Deletion fails or a route returns an unexpected 404 | Retains the finalizer and retries. Check the provider address and routing. |

See [Design decisions](DECISIONS.md) for the retry rules, remaining risks
and the proposed provider API change.

## Tests

The [controller tests](controller_test.go) use a fake Kubernetes client
and local HTTP servers. They run without a cluster or a running provider.

```sh
go test ./...
```

## Recovery

If Kubernetes goes down, **keep the controller running**. It retries
writing a known ID or a `Pending` update that failed to connect.
Restarting loses unsaved results.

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
If deletion is pending, the controller will delete the verified database.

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

## Assignment

<details>
<summary>View the take-home brief and acceptance criteria</summary>

We would much rather see 200 lines you can defend than 2000 you cannot.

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

</details>
