package main

import (
	"flag"
	"log"
	"log/slog"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

func databaseScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	gv := ctrl.GroupVersion{Group: "demo.example.com", Version: "v1alpha1"}
	scheme.AddKnownTypes(gv, &ManagedDatabase{})
	metav1.AddToGroupVersion(scheme, gv)
	return scheme
}

func main() {
	address := flag.String("api", "http://localhost:8080", "Provisioning API URL without a path")
	flag.Parse()
	api, err := newProvisioner(*address)
	if err != nil {
		log.Fatalf("invalid -api: %v", err)
	}
	ctrl.SetLogger(logr.FromSlogHandler(slog.Default().Handler()))
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:  databaseScheme(),
		Metrics: metrics.Options{BindAddress: "0"},
		// Watch metadata, but read the full resource directly before acting.
		Client: client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&ManagedDatabase{}}}},
	})
	if err != nil {
		log.Fatal(err)
	}

	r := &reconciler{Client: mgr.GetClient(), api: api}
	// Our own status updates must not bypass the retry delay after a 503.
	changes := predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		old, next := e.ObjectOld, e.ObjectNew
		return old.GetUID() != next.GetUID() || old.GetGeneration() != next.GetGeneration() ||
			!old.GetDeletionTimestamp().Equal(next.GetDeletionTimestamp())
	}}
	err = ctrl.NewControllerManagedBy(mgr).
		For(&ManagedDatabase{}, builder.OnlyMetadata, builder.WithPredicates(changes)).
		Complete(r)
	if err != nil {
		log.Fatal(err)
	}
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Fatal(err)
	}
}
