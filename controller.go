package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	finalizer          = "demo.example.com/database-cleanup"
	retryDelay         = 5 * time.Second
	refreshInterval    = 30 * time.Second
	statusWriteTimeout = 10 * time.Second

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
	Engine     string `json:"engine,omitempty"`
	SizeGB     int    `json:"sizeGB,omitempty"`
	Endpoint   string `json:"endpoint,omitempty"`
	Message    string `json:"message,omitempty"`
}

func (db *ManagedDatabase) externalName() string {
	return db.Name + "-" + string(db.UID)
}

func (db *ManagedDatabase) DeepCopyObject() runtime.Object {
	out := *db
	db.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	return &out
}

type createResult struct {
	uid    types.UID
	status databaseStatus
}

type reconciler struct {
	client.Client
	api     *provisioner
	unsaved sync.Map // client.ObjectKey -> createResult
}

func (r *reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var db ManagedDatabase
	if err := r.Get(ctx, req.NamespacedName, &db); err != nil {
		if apierrors.IsNotFound(err) {
			r.unsaved.Delete(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Recover the ID before handling deletion or interpreting Creating as a crash.
	if value, ok := r.unsaved.LoadAndDelete(req.NamespacedName); ok {
		result := value.(createResult)
		if result.uid == db.UID && db.Status.ExternalID == "" &&
			(db.Status.State == stateCreating || db.Status.State == stateCreateUnknown) {
			return r.saveCreateResult(ctx, &db, result.status)
		}
	}

	if !db.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&db, finalizer) {
			return ctrl.Result{}, nil
		}
		if db.Status.ExternalID == "" {
			switch db.Status.State {
			case "", statePending, stateFailed:
				return r.finishDeletion(ctx, &db)
			default:
				return r.block(ctx, &db, "Deletion blocked. Verify creation with the provider.")
			}
		}
	} else if controllerutil.AddFinalizer(&db, finalizer) {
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
		return r.block(ctx, &db, "Creation was interrupted. Verify the outcome with the provider.")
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

func (r *reconciler) block(ctx context.Context, db *ManagedDatabase, message string) (ctrl.Result, error) {
	return ctrl.Result{}, r.setStatus(ctx, db, databaseStatus{
		State: stateCreateUnknown, ExternalID: db.Status.ExternalID, Message: message,
	})
}

func (r *reconciler) create(ctx context.Context, db *ManagedDatabase) (ctrl.Result, error) {
	// Only the writer that wins this resourceVersion check may send the POST.
	if err := r.setStatus(ctx, db, databaseStatus{State: stateCreating}); err != nil {
		return ctrl.Result{}, err
	}

	name := db.externalName()
	created, err := r.api.create(ctx, name, db.Spec)
	var next databaseStatus
	switch {
	case err == nil:
		ctrl.LoggerFrom(ctx).Info("Created database", "id", created.ID, "externalName", name)
		next = databaseStatus{State: stateProvisioning, ExternalID: created.ID}
		if created.Name == name {
			next.Engine, next.SizeGB = created.Engine, created.SizeGB
		} else {
			next.State = stateCreateUnknown
			next.Message = "Unexpected name in create response. Verifying the returned ID."
		}
	case err == apiError(http.StatusServiceUnavailable) || isDialError(err):
		next = databaseStatus{State: statePending, Message: "Provisioner unavailable. Retrying."}
	case err == apiError(http.StatusBadRequest):
		next = databaseStatus{State: stateFailed, Message: err.Error()}
	default:
		ctrl.LoggerFrom(ctx).Error(err, "Creation outcome unknown")
		return r.block(ctx, db, "Creation may have succeeded. Verify the outcome with the provider.")
	}

	return r.saveCreateResult(ctx, db, next)
}

func (r *reconciler) saveCreateResult(ctx context.Context, db *ManagedDatabase, next databaseStatus) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, statusWriteTimeout)
	defer cancel()

	if err := r.setStatus(ctx, db, next); err != nil {
		// A lost Pending acknowledgement may already have enabled another POST.
		// Only replay it when the write failed before it could take effect.
		if next.ExternalID != "" || apierrors.IsConflict(err) || isDialError(err) {
			r.unsaved.Store(client.ObjectKeyFromObject(db), createResult{uid: db.UID, status: next})
		}
		return ctrl.Result{}, err
	}
	if next.State == stateFailed && db.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: retryDelay}, nil
}

func (r *reconciler) observe(ctx context.Context, db *ManagedDatabase) (ctrl.Result, error) {
	id := db.Status.ExternalID
	actual, err := r.api.get(ctx, id)
	deleting := !db.DeletionTimestamp.IsZero()
	unverified := db.Status.State == stateCreateUnknown || db.Status.State == stateCreating
	if err == errDatabaseNotFound {
		if unverified {
			return r.block(ctx, db, "Recovery ID was not found. Verify the ID with the provider.")
		}
		if deleting {
			return r.finishDeletion(ctx, db)
		}
		next := databaseStatus{State: stateFailed, ExternalID: id, Message: "External database no longer exists."}
		return r.report(ctx, db, next, refreshInterval)
	}
	if err != nil {
		next := db.Status
		next.Message = "Cannot refresh database. Showing last known state, retrying."
		if deleting {
			next.Message = "Cannot verify the database before deletion. Retrying."
			if !unverified {
				next.State, next.Endpoint = stateDeleting, ""
			}
		}
		return r.report(ctx, db, next, retryDelay)
	}
	if expected := db.externalName(); actual.Name != expected {
		return r.block(ctx, db, fmt.Sprintf("ID %s belongs to %q, expected %q. Check the ID before proceeding.", id, actual.Name, expected))
	}

	next := databaseStatus{ExternalID: id, Engine: actual.Engine, SizeGB: actual.SizeGB}
	if deleting {
		return r.deleteDatabase(ctx, db, next)
	}
	switch actual.State {
	case "PROVISIONING":
		next.State = stateProvisioning
		return r.report(ctx, db, next, retryDelay)
	case "READY":
		next.State = stateReady
		next.Endpoint = actual.Endpoint
	case "FAILED":
		next.State = stateFailed
		next.Message = "Provisioner failed to create the database."
	default:
		return ctrl.Result{}, fmt.Errorf("unexpected database state %q", actual.State)
	}
	return r.report(ctx, db, next, refreshInterval)
}

func (r *reconciler) report(ctx context.Context, db *ManagedDatabase, next databaseStatus, delay time.Duration) (ctrl.Result, error) {
	if next.Engine != "" && (db.Spec.Engine != next.Engine || db.Spec.SizeGB != next.SizeGB) {
		warning := fmt.Sprintf("Requested %s %d GB, actual %s %d GB. Changes are unsupported.",
			db.Spec.Engine, db.Spec.SizeGB, next.Engine, next.SizeGB)
		next.Message = strings.TrimSpace(next.Message + " " + warning)
	}
	if err := r.setStatus(ctx, db, next); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: delay}, nil
}

func (r *reconciler) deleteDatabase(ctx context.Context, db *ManagedDatabase, next databaseStatus) (ctrl.Result, error) {
	next.State = stateDeleting
	if db.Status.State != stateDeleting {
		if err := r.setStatus(ctx, db, next); err != nil {
			return ctrl.Result{}, err
		}
	}

	err := r.api.delete(ctx, next.ExternalID)
	if err == nil || err == errDatabaseNotFound {
		return r.finishDeletion(ctx, db)
	}
	next.Message = "External deletion failed. Retrying."
	return r.report(ctx, db, next, retryDelay)
}

func (r *reconciler) finishDeletion(ctx context.Context, db *ManagedDatabase) (ctrl.Result, error) {
	controllerutil.RemoveFinalizer(db, finalizer)
	return ctrl.Result{}, r.Update(ctx, db)
}
