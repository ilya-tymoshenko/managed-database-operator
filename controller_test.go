package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func testAPI(t *testing.T, handler http.HandlerFunc) *provisioner {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	api, err := newProvisioner(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return api
}

func testController(status databaseStatus) (*reconciler, *ManagedDatabase) {
	db := &ManagedDatabase{
		ObjectMeta: ctrl.ObjectMeta{Name: "orders", Namespace: "default", UID: "uid-1"},
		Spec:       databaseSpec{Engine: "postgres", SizeGB: 20},
		Status:     status,
	}
	if status.State != "" {
		db.Finalizers = []string{finalizer}
	}
	kube := fake.NewClientBuilder().WithScheme(databaseScheme()).
		WithStatusSubresource(db).WithObjects(db).Build()
	return &reconciler{Client: kube}, db
}

func reconcileOnce(t *testing.T, r *reconciler, db *ManagedDatabase) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(db)})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func failStatusWrites(r *reconciler, state string, count int, err error) {
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if count > 0 && obj.(*ManagedDatabase).Status.State == state {
				count--
				return err
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
}

func TestCreateRequiresDurableMarker(t *testing.T) {
	for _, tc := range []struct {
		name, initialState string
		wantPosts          int32
	}{
		{"lost response", "", 1},
		{"restart during create", stateCreating, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			r, db := testController(databaseStatus{State: tc.initialState})
			key := client.ObjectKeyFromObject(db)
			r.api = testAPI(t, func(w http.ResponseWriter, req *http.Request) {
				posts.Add(1)
				var saved ManagedDatabase
				if err := r.Get(req.Context(), key, &saved); err != nil {
					t.Error(err)
				}
				if saved.Status.State != stateCreating || !slices.Contains(saved.Finalizers, finalizer) {
					t.Errorf("POST before marker and finalizer: %+v %v", saved.Status, saved.Finalizers)
				}
				w.WriteHeader(http.StatusInternalServerError)
			})
			reconcileOnce(t, r, db)
			reconcileOnce(t, r, db)
			if err := r.Get(t.Context(), key, db); err != nil {
				t.Fatal(err)
			}
			if posts.Load() != tc.wantPosts || db.Status.State != stateCreateUnknown || !slices.Contains(db.Finalizers, finalizer) {
				t.Fatalf("posts=%d status=%+v finalizers=%v", posts.Load(), db.Status, db.Finalizers)
			}
		})
	}

	t.Run("stale writer", func(t *testing.T) {
		r, db := testController(databaseStatus{State: statePending})
		r.api = testAPI(t, func(http.ResponseWriter, *http.Request) {
			t.Error("sent POST without winning the status update")
		})
		if err := r.Get(t.Context(), client.ObjectKeyFromObject(db), db); err != nil {
			t.Fatal(err)
		}
		stale := *db
		db.Status.State = stateCreating
		if err := r.Status().Update(t.Context(), db); err != nil {
			t.Fatal(err)
		}
		if _, err := r.create(t.Context(), &stale); !apierrors.IsConflict(err) {
			t.Fatalf("expected a conflict, got %v", err)
		}
	})
}

func TestCreateRetriesAfter503AndRefusedStatusWrite(t *testing.T) {
	var posts atomic.Int32
	r, db := testController(databaseStatus{})
	r.api = testAPI(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost || req.URL.Path != "/databases" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		var body database
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.Name != "orders-uid-1" {
			t.Errorf("unexpected create name %q, err=%v", body.Name, err)
		}
		if posts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"id":"db-1","name":"orders-uid-1","engine":"postgres","sizeGB":20,"state":"PROVISIONING"}`)
	})
	key := client.ObjectKeyFromObject(db)
	refused := &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
	failStatusWrites(r, statePending, 1, refused)
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != refused {
		t.Fatalf("expected a refused status write, got %v", err)
	}
	if reconcileOnce(t, r, db).RequeueAfter <= 0 || posts.Load() != 1 {
		t.Fatal("expected to save Pending before retrying the POST")
	}
	reconcileOnce(t, r, db)
	if err := r.Get(t.Context(), key, db); err != nil {
		t.Fatal(err)
	}
	if posts.Load() != 2 || db.Status.ExternalID != "db-1" {
		t.Fatalf("posts=%d status=%+v", posts.Load(), db.Status)
	}
}

func TestCreateIDSurvivesStatusWriteFailures(t *testing.T) {
	r, db := testController(databaseStatus{})
	var posts atomic.Int32
	r.api = testAPI(t, func(w http.ResponseWriter, req *http.Request) {
		posts.Add(1)
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"id":"db-1","name":"orders-uid-1","engine":"postgres","sizeGB":20}`)
	})
	failStatusWrites(r, stateProvisioning, 2, apierrors.NewServiceUnavailable("cannot save ID"))
	key := client.ObjectKeyFromObject(db)
	for range 2 {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); !apierrors.IsServiceUnavailable(err) {
			t.Fatalf("expected a failed status write, got %v", err)
		}
	}
	reconcileOnce(t, r, db)
	if err := r.Get(t.Context(), key, db); err != nil {
		t.Fatal(err)
	}
	if posts.Load() != 1 || db.Status.ExternalID != "db-1" || db.Status.State != stateProvisioning {
		t.Fatalf("posts=%d status=%+v", posts.Load(), db.Status)
	}
}

func TestReadyKeepsObservedSizeAfterEdit(t *testing.T) {
	r, db := testController(databaseStatus{State: stateProvisioning, ExternalID: "db-1"})
	r.api = testAPI(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || req.URL.Path != "/databases/db-1" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		fmt.Fprint(w, `{"id":"db-1","name":"orders-uid-1","engine":"postgres","sizeGB":20,"state":"READY","endpoint":"db-1:5432"}`)
	})
	key := client.ObjectKeyFromObject(db)
	for _, size := range []int{20, 50, 20} {
		if db.Spec.SizeGB != size {
			db.Spec.SizeGB = size
			if err := r.Update(t.Context(), db); err != nil {
				t.Fatal(err)
			}
		}
		reconcileOnce(t, r, db)
		if err := r.Get(t.Context(), key, db); err != nil {
			t.Fatal(err)
		}
		s := db.Status
		if s.State != stateReady || s.Endpoint != "db-1:5432" || s.SizeGB != 20 ||
			strings.Contains(s.Message, "50 GB") != (size == 50) {
			t.Fatalf("requested=%d status=%+v", size, s)
		}
	}
}

func TestDeletionWaitsForConfirmedAbsence(t *testing.T) {
	var calls atomic.Int32
	var reads atomic.Int32
	r, db := testController(databaseStatus{State: stateReady, ExternalID: "db-1"})
	r.api = testAPI(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet && req.URL.Path == "/databases/db-1" {
			if reads.Add(1) == 1 {
				http.NotFound(w, req)
				return
			}
			fmt.Fprint(w, `{"id":"db-1","name":"orders-uid-1","engine":"postgres","sizeGB":20,"state":"PROVISIONING"}`)
			return
		}
		if req.Method != http.MethodDelete || req.URL.Path != "/databases/db-1" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			http.NotFound(w, req)
		default:
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":"no such database"}`)
		}
	})
	if err := r.Delete(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if reconcileOnce(t, r, db).RequeueAfter <= 0 {
			t.Fatal("expected a retry until absence is confirmed")
		}
	}
	reconcileOnce(t, r, db)
	err := r.Get(t.Context(), client.ObjectKeyFromObject(db), db)
	if !apierrors.IsNotFound(err) || calls.Load() != 3 {
		t.Fatalf("delete calls=%d, get error=%v", calls.Load(), err)
	}
}

func TestDifferentUIDBlocksRecoveryAndDeletion(t *testing.T) {
	r, db := testController(databaseStatus{State: stateCreateUnknown, ExternalID: "db-2"})
	r.api = testAPI(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			t.Errorf("unexpected %s during recovery", req.Method)
		}
		fmt.Fprint(w, `{"id":"db-2","name":"orders-uid-2","engine":"postgres","sizeGB":20,"state":"READY","endpoint":"db-2:5432"}`)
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
	if err := r.Get(t.Context(), key, db); err != nil || !slices.Contains(db.Finalizers, finalizer) {
		t.Fatalf("expected deletion to stay blocked, err=%v", err)
	}
}
