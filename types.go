package main

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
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

func (s databaseStatus) createUncertain() bool {
	return s.State == stateCreating || s.State == stateCreateUnknown
}

func databaseScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	gv := ctrl.GroupVersion{Group: "demo.example.com", Version: "v1alpha1"}
	scheme.AddKnownTypes(gv, &ManagedDatabase{})
	metav1.AddToGroupVersion(scheme, gv)
	return scheme
}
