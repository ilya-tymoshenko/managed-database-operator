package main

import (
	"log"
	"log/slog"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func databaseScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	gv := ctrl.GroupVersion{Group: "demo.example.com", Version: "v1alpha1"}
	scheme.AddKnownTypes(gv, &ManagedDatabase{})
	metav1.AddToGroupVersion(scheme, gv)
	return scheme
}

func main() {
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

	r := &reconciler{Client: mgr.GetClient()}
	err = ctrl.NewControllerManagedBy(mgr).For(&ManagedDatabase{}, builder.OnlyMetadata).Complete(r)
	if err != nil {
		log.Fatal(err)
	}
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Fatal(err)
	}
}
