package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testController(t *testing.T, status databaseStatus, handler http.HandlerFunc) (*reconciler, *ManagedDatabase) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	db := &ManagedDatabase{
		ObjectMeta: ctrl.ObjectMeta{Name: "orders", Namespace: "default"},
		Spec:       databaseSpec{Engine: "postgres", SizeGB: 20},
		Status:     status,
	}
	if status.State != "" {
		db.Finalizers = []string{finalizer}
	}
	kube := fake.NewClientBuilder().WithScheme(databaseScheme()).
		WithStatusSubresource(db).WithObjects(db).Build()
	return &reconciler{Client: kube, api: newProvisioner(server.URL)}, db
}

func reconcileOnce(t *testing.T, r *reconciler, db *ManagedDatabase) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(db)})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestAmbiguousCreateIsNeverRepeated(t *testing.T) {
	for _, tc := range []struct {
		name, initialState string
		wantPosts          int32
	}{
		{"lost response", "", 1},
		{"restart during create", stateCreating, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			r, db := testController(t, databaseStatus{State: tc.initialState}, func(w http.ResponseWriter, req *http.Request) {
				posts.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			})
			reconcileOnce(t, r, db)
			reconcileOnce(t, r, db)
			if err := r.Get(t.Context(), client.ObjectKeyFromObject(db), db); err != nil {
				t.Fatal(err)
			}
			if posts.Load() != tc.wantPosts || db.Status.State != stateCreateUnknown || len(db.Finalizers) == 0 {
				t.Fatalf("posts=%d status=%+v finalizers=%v", posts.Load(), db.Status, db.Finalizers)
			}
		})
	}
}

func TestCreateRetriesAfter503(t *testing.T) {
	var posts atomic.Int32
	r, db := testController(t, databaseStatus{}, func(w http.ResponseWriter, req *http.Request) {
		if posts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"id":"db-1","state":"PROVISIONING"}`)
	})
	if reconcileOnce(t, r, db).RequeueAfter <= 0 {
		t.Fatal("expected a delayed retry")
	}
	reconcileOnce(t, r, db)
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(db), db); err != nil {
		t.Fatal(err)
	}
	if posts.Load() != 2 || db.Status.ExternalID != "db-1" {
		t.Fatalf("posts=%d status=%+v", posts.Load(), db.Status)
	}
}

func TestDeletionWaitsForConfirmedAbsence(t *testing.T) {
	var calls atomic.Int32
	r, db := testController(t, databaseStatus{State: stateReady, ExternalID: "db-1"}, func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet && req.URL.Path == "/databases/db-1" {
			fmt.Fprint(w, `{"id":"db-1","name":"orders","engine":"postgres","sizeGB":20,"state":"PROVISIONING"}`)
			return
		}
		if req.Method != http.MethodDelete || req.URL.Path != "/databases/db-1" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	if err := r.Delete(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if reconcileOnce(t, r, db).RequeueAfter <= 0 {
		t.Fatal("expected a delayed retry")
	}
	reconcileOnce(t, r, db)
	err := r.Get(t.Context(), client.ObjectKeyFromObject(db), db)
	if !apierrors.IsNotFound(err) || calls.Load() != 2 {
		t.Fatalf("delete calls=%d, get error=%v", calls.Load(), err)
	}
}

func TestForeignIDBlocksRecoveryAndDeletion(t *testing.T) {
	r, db := testController(t, databaseStatus{State: stateCreateUnknown, ExternalID: "db-2"}, func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			t.Errorf("unexpected %s during recovery", req.Method)
		}
		fmt.Fprint(w, `{"id":"db-2","name":"payments","engine":"postgres","sizeGB":20,"state":"READY","endpoint":"payments:5432"}`)
	})
	key := client.ObjectKeyFromObject(db)
	reconcileOnce(t, r, db)
	if err := r.Get(t.Context(), key, db); err != nil {
		t.Fatal(err)
	}
	if db.Status.State != stateCreateUnknown || db.Status.Endpoint != "" {
		t.Fatalf("adopted a different database: %+v", db.Status)
	}
	if err := r.Delete(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, db)
	if err := r.Get(t.Context(), key, db); err != nil || len(db.Finalizers) == 0 {
		t.Fatalf("expected deletion to stay blocked, err=%v", err)
	}
}
