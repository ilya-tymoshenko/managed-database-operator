package main

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
}

func (r *reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var db ManagedDatabase
	if err := r.Get(ctx, req.NamespacedName, &db); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ctrl.LoggerFrom(ctx).Info("Observed database", "spec", db.Spec)
	return ctrl.Result{}, nil
}
