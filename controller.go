package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	finalizer        = "demo.example.com/database-cleanup"
	retryDelay       = 5 * time.Second
	refreshInterval  = 30 * time.Second
	saveTimeout      = 10 * time.Second
	initialSaveDelay = 100 * time.Millisecond
	maxSaveDelay     = time.Second

	statePending       = "Pending"
	stateCreating      = "Creating"
	stateCreateUnknown = "CreateUnknown"
	stateProvisioning  = "Provisioning"
	stateFailed        = "Failed"
	stateReady         = "Ready"
	stateDeleting      = "Deleting"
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
	case "", statePending:
		return r.create(ctx, &db)
	case stateCreating:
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
		State:   stateCreateUnknown,
		Message: "Creation may have succeeded. Verify the database with the provider before taking further action.",
	}
}

func (r *reconciler) create(ctx context.Context, db *ManagedDatabase) (ctrl.Result, error) {
	// Only the writer that wins this resourceVersion check may send the POST.
	if err := r.setStatus(ctx, db, databaseStatus{State: stateCreating}); err != nil {
		return ctrl.Result{}, err
	}

	created, err := r.api.create(ctx, db.Name, db.Spec)
	var next databaseStatus
	switch {
	case err == nil:
		ctrl.LoggerFrom(ctx).Info("Created database", "id", created.ID)
		next = databaseStatus{State: stateProvisioning, ExternalID: created.ID}
	case canRetryCreate(err):
		next = databaseStatus{State: statePending, Message: "Provisioner unavailable. Retrying."}
	case err == apiError(http.StatusBadRequest):
		next = databaseStatus{State: stateFailed, Message: err.Error()}
	default:
		ctrl.LoggerFrom(ctx).Error(err, "Creation outcome unknown")
		return ctrl.Result{}, r.setStatus(ctx, db, uncertainCreation())
	}

	if err := r.saveCreateResult(ctx, db, next); err != nil {
		return ctrl.Result{}, err
	}
	if next.State == stateFailed {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: retryDelay}, nil
}

func (r *reconciler) saveCreateResult(ctx context.Context, db *ManagedDatabase, next databaseStatus) error {
	ctx, cancel := context.WithTimeout(ctx, saveTimeout)
	defer cancel()

	backoff := wait.Backoff{Duration: initialSaveDelay, Factor: 2, Steps: 4, Cap: maxSaveDelay}
	return backoff.DelayFunc().Until(ctx, true, true, func(ctx context.Context) (bool, error) {
		var latest ManagedDatabase
		err := r.Get(ctx, client.ObjectKeyFromObject(db), &latest)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, nil
		}
		if latest.UID != db.UID || latest.Status.ExternalID != "" {
			return true, nil
		}
		if latest.Status.State != stateCreating && latest.Status.State != stateCreateUnknown {
			return true, nil
		}

		err = r.setStatus(ctx, &latest, next)
		if err == nil {
			return true, nil
		}
		// A lost Pending write may already have enabled a new POST. Only a
		// conflict proves the write failed. Saving the same ID is safe to retry.
		if next.ExternalID == "" && !apierrors.IsConflict(err) {
			return false, err
		}
		return false, nil
	})
}

func (r *reconciler) observe(ctx context.Context, db *ManagedDatabase) (ctrl.Result, error) {
	id := db.Status.ExternalID
	actual, err := r.api.get(ctx, id)
	next := databaseStatus{ExternalID: id}
	delay := refreshInterval

	switch {
	case err == apiError(http.StatusNotFound):
		next.State = stateFailed
		next.Message = "External database no longer exists."
	case err != nil:
		next = db.Status
		next.Message = "Cannot refresh database. Showing last known state, retrying."
		delay = retryDelay
	case actual.State == "PROVISIONING":
		next.State = stateProvisioning
		delay = retryDelay
	case actual.State == "READY":
		next.State = stateReady
		next.Endpoint = actual.Endpoint
	case actual.State == "FAILED":
		next.State = stateFailed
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
		if status.State != stateDeleting {
			status = databaseStatus{State: stateDeleting, ExternalID: status.ExternalID}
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
	} else if status.State == stateCreating || status.State == stateCreateUnknown {
		status.State = stateCreateUnknown
		status.Message = "Deletion blocked. Verify creation with the provider and recover the database ID."
		return ctrl.Result{}, r.setStatus(ctx, db, status)
	}

	controllerutil.RemoveFinalizer(db, finalizer)
	return ctrl.Result{}, r.Update(ctx, db)
}
