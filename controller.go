package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	finalizer    = "demo.example.com/database-cleanup"
	retryDelay   = 5 * time.Second
	pending      = "Pending"
	creating     = "Creating"
	unknown      = "CreateUnknown"
	provisioning = "Provisioning"
	failed       = "Failed"
	ready        = "Ready"
	deleting     = "Deleting"
)

type ManagedDatabase struct {
	ctrl.TypeMeta   `json:",inline"`
	ctrl.ObjectMeta `json:"metadata,omitempty"`
	Spec            databaseSpec   `json:"spec"`
	Status          databaseStatus `json:"status,omitempty"`
}

type databaseSpec struct {
	Engine string `json:"engine"`
	SizeGB int    `json:"sizeGB"`
}

type databaseStatus struct {
	State      string `json:"state,omitempty"`
	ExternalID string `json:"externalID,omitempty"`
	Endpoint   string `json:"endpoint,omitempty"`
	Message    string `json:"message,omitempty"`
}

func (db *ManagedDatabase) DeepCopyObject() runtime.Object {
	out := *db
	db.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	return &out
}

type reconciler struct {
	client.Client
	api *provisioner
}

func (r *reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var db ManagedDatabase
	if err := r.Get(ctx, req.NamespacedName, &db); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !db.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, &db)
	}
	if controllerutil.AddFinalizer(&db, finalizer) {
		if err := r.Update(ctx, &db); err != nil {
			return ctrl.Result{}, err
		}
	}
	if db.Status.ExternalID != "" {
		return r.observe(ctx, &db)
	}
	switch db.Status.State {
	case "", pending:
		return r.create(ctx, &db)
	case creating:
		return ctrl.Result{}, r.setStatus(ctx, &db, uncertainCreation())
	default:
		return ctrl.Result{}, nil
	}
}

func (r *reconciler) setStatus(ctx context.Context, db *ManagedDatabase, next databaseStatus) error {
	if db.Status == next {
		return nil
	}
	db.Status = next
	return r.Status().Update(ctx, db)
}

func uncertainCreation() databaseStatus {
	return databaseStatus{
		State:   unknown,
		Message: "Creation may have succeeded. Verify the database with the provider before taking further action.",
	}
}

func (r *reconciler) create(ctx context.Context, db *ManagedDatabase) (ctrl.Result, error) {
	// Only the writer that wins this resourceVersion check may send the POST.
	if err := r.setStatus(ctx, db, databaseStatus{State: creating}); err != nil {
		return ctrl.Result{}, err
	}

	created, err := r.api.create(ctx, db.Name, db.Spec)
	var op *net.OpError
	var next databaseStatus
	switch {
	case err == nil:
		ctrl.LoggerFrom(ctx).Info("Created database", "id", created.ID)
		next = databaseStatus{State: provisioning, ExternalID: created.ID}
	case err == apiError(http.StatusServiceUnavailable), errors.As(err, &op) && op.Op == "dial":
		next = databaseStatus{State: pending, Message: "Provisioner unavailable. Retrying."}
	case err == apiError(http.StatusBadRequest):
		next = databaseStatus{State: failed, Message: err.Error()}
	default:
		ctrl.LoggerFrom(ctx).Error(err, "Creation outcome unknown")
		return ctrl.Result{}, r.setStatus(ctx, db, uncertainCreation())
	}

	if err := r.saveCreateResult(ctx, db, next); err != nil {
		return ctrl.Result{}, err
	}
	if next.State == failed {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: retryDelay}, nil
}

func (r *reconciler) saveCreateResult(ctx context.Context, db *ManagedDatabase, next databaseStatus) error {
	// Retry saving an ID, but never replay a Pending write whose outcome is unknown.
	retryable := func(err error) bool {
		return ctx.Err() == nil && (next.ExternalID != "" || apierrors.IsConflict(err))
	}
	return retry.OnError(retry.DefaultBackoff, retryable, func() error {
		var latest ManagedDatabase
		if err := r.Get(ctx, client.ObjectKeyFromObject(db), &latest); err != nil {
			return err
		}
		if latest.UID != db.UID || latest.Status.ExternalID != "" {
			return nil
		}
		return r.setStatus(ctx, &latest, next)
	})
}

func (r *reconciler) observe(ctx context.Context, db *ManagedDatabase) (ctrl.Result, error) {
	id := db.Status.ExternalID
	actual, err := r.api.get(ctx, id)
	next := databaseStatus{ExternalID: id}
	delay := 30 * time.Second

	switch {
	case err == apiError(http.StatusNotFound):
		next.State = failed
		next.Message = "External database no longer exists."
	case err != nil:
		next = db.Status
		next.Message = "Cannot refresh database. Showing last known state, retrying."
		delay = retryDelay
	case actual.ID != id:
		return ctrl.Result{}, fmt.Errorf("requested %s, received %s", id, actual.ID)
	case actual.State == "PROVISIONING":
		next.State = provisioning
		delay = retryDelay
	case actual.State == "READY":
		next.State = ready
		next.Endpoint = actual.Endpoint
	case actual.State == "FAILED":
		next.State = failed
		next.Message = "Provisioner failed to create the database."
	default:
		return ctrl.Result{}, fmt.Errorf("unexpected database state %q", actual.State)
	}
	if err == nil && db.Spec != actual.databaseSpec {
		if next.Message != "" {
			next.Message += " "
		}
		next.Message += fmt.Sprintf("Requested %s %d GB, actual %s %d GB. Changes are unsupported.",
			db.Spec.Engine, db.Spec.SizeGB, actual.Engine, actual.SizeGB)
	}
	if err := r.setStatus(ctx, db, next); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: delay}, nil
}

func (r *reconciler) finalize(ctx context.Context, db *ManagedDatabase) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(db, finalizer) {
		return ctrl.Result{}, nil
	}

	status := db.Status
	if status.ExternalID != "" {
		if status.State != deleting {
			status = databaseStatus{State: deleting, ExternalID: status.ExternalID}
			if err := r.setStatus(ctx, db, status); err != nil {
				return ctrl.Result{}, err
			}
		}
		err := r.api.delete(ctx, status.ExternalID)
		if err != nil && err != apiError(http.StatusNotFound) {
			status.Message = "External deletion failed. Retrying."
			if err := r.setStatus(ctx, db, status); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: retryDelay}, nil
		}
	} else if status.State == creating || status.State == unknown {
		status.State = unknown
		status.Message = "Deletion blocked. Verify creation with the provider and recover the database ID."
		return ctrl.Result{}, r.setStatus(ctx, db, status)
	}

	controllerutil.RemoveFinalizer(db, finalizer)
	return ctrl.Result{}, r.Update(ctx, db)
}
