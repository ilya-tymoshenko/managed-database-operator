package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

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
		return ctrl.Result{}, nil
	}
	if controllerutil.AddFinalizer(&db, finalizer) {
		if err := r.Update(ctx, &db); err != nil {
			return ctrl.Result{}, err
		}
	}
	if db.Status.ExternalID != "" {
		return ctrl.Result{}, nil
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
	if err == nil {
		ctrl.LoggerFrom(ctx).Info("Created database", "id", created.ID)
		return ctrl.Result{RequeueAfter: retryDelay}, r.saveID(ctx, db, created.ID)
	}

	var op *net.OpError
	switch {
	case err == apiError(http.StatusServiceUnavailable), errors.As(err, &op) && op.Op == "dial":
		next := databaseStatus{State: pending, Message: "Provisioner unavailable. Retrying."}
		return ctrl.Result{RequeueAfter: retryDelay}, r.setStatus(ctx, db, next)
	case err == apiError(http.StatusBadRequest):
		return ctrl.Result{}, r.setStatus(ctx, db, databaseStatus{State: failed, Message: err.Error()})
	default:
		ctrl.LoggerFrom(ctx).Error(err, "Creation outcome unknown")
		return ctrl.Result{}, r.setStatus(ctx, db, uncertainCreation())
	}
}

func (r *reconciler) saveID(ctx context.Context, db *ManagedDatabase, id string) error {
	// A spec edit or deletion may have raced the POST. Retry only the Kubernetes write.
	return retry.OnError(retry.DefaultBackoff, func(error) bool { return ctx.Err() == nil }, func() error {
		var latest ManagedDatabase
		if err := r.Get(ctx, client.ObjectKeyFromObject(db), &latest); err != nil {
			return err
		}
		if latest.UID != db.UID || latest.Status.ExternalID != "" {
			return nil
		}
		return r.setStatus(ctx, &latest, databaseStatus{State: provisioning, ExternalID: id})
	})
}
