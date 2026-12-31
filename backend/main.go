package main

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/controller"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/cnpg"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/mariadb"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/mssql"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/peat"
)

// dist/main.js is copied from the frontend build during the Docker build.
//
//go:embed dist/main.js
var distFS embed.FS

var (
	bundleData    []byte
	bundleDataErr error
	bundleETag    string
	bundleOnce    sync.Once
)

func loadBundle() {
	bundleData, bundleDataErr = distFS.ReadFile("dist/main.js")
	if bundleDataErr == nil {
		sum := sha256.Sum256(bundleData)
		bundleETag = `"` + hex.EncodeToString(sum[:]) + `"`
	}
}

// GET /main.js — stable URL, so revalidate via a content ETag instead of a hashed filename.
func handleBundle(w http.ResponseWriter, r *http.Request) {
	bundleOnce.Do(loadBundle)
	if bundleDataErr != nil {
		http.Error(w, "bundle not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/javascript")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("ETag", bundleETag)
	if r.Header.Get("If-None-Match") == bundleETag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	_, _ = w.Write(bundleData)
}

func handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func kubeConfig() (*rest.Config, error) {
	if cfg, err := rest.InClusterConfig(); err == nil {
		return cfg, nil
	}
	// Local development outside the cluster.
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
}

// Client rate limits. Engines read through the API reader, not the cache, so
// a branch takes about ten requests; client-go's defaults (20 QPS, burst 30)
// made a burst of branches wait on the client rather than on PostgreSQL.
const (
	defaultQPS   = 50
	defaultBurst = 100
)

// setRateLimits applies KUBE_API_QPS and KUBE_API_BURST, or the defaults.
func setRateLimits(cfg *rest.Config) {
	cfg.QPS, cfg.Burst = defaultQPS, defaultBurst
	if v, err := strconv.ParseFloat(os.Getenv("KUBE_API_QPS"), 32); err == nil && v > 0 {
		cfg.QPS = float32(v)
	}
	if v, err := strconv.Atoi(os.Getenv("KUBE_API_BURST")); err == nil && v > 0 {
		cfg.Burst = v
	}
}

func newMux(s *server) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /main.js", handleBundle)
	mux.HandleFunc("GET /healthz", handleHealthz)
	mux.HandleFunc("GET /api/branches", s.handleListBranches)
	mux.HandleFunc("POST /api/branches", s.handleCreateBranch)
	mux.HandleFunc("DELETE /api/branches/{name}", s.handleDeleteBranch)
	mux.HandleFunc("POST /api/branches/{name}/reset", s.handleResetBranch)
	mux.HandleFunc("POST /api/branches/{name}/promote", s.handlePromoteBranch)
	mux.HandleFunc("POST /api/restore-points", s.handleCreateRestorePoint)
	mux.HandleFunc("DELETE /api/restore-points/{name}", s.handleDeleteRestorePoint)
	mux.HandleFunc("POST /api/restore-points/{name}/rollback", s.handleRollback)
	return mux
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func newScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	return scheme, nil
}

func newManager(cfg *rest.Config) (ctrl.Manager, error) {
	scheme, err := newScheme()
	if err != nil {
		return nil, err
	}
	return ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme,
		// The HTTP server below serves health checks; no metrics endpoint yet.
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		LeaderElection:         true,
		LeaderElectionID:       "plugin-branching.plugins.openeverest.io",
		// Set from the pod's namespace by the chart; needed when running out of cluster.
		LeaderElectionNamespace: os.Getenv("POD_NAMESPACE"),
		Client: client.Options{Cache: &client.CacheOptions{
			// The engine reads Secrets through the API reader; never cache them all.
			DisableFor: []client.Object{&corev1.Secret{}},
		}},
	})
}

func main() {
	ctrl.SetLogger(zap.New())
	// Where OpenEverest is (core.go); the plugin can't serve without it.
	core, err := locateCore(os.Getenv)
	if err != nil {
		log.Fatal(err)
	}
	cfg, err := kubeConfig()
	if err != nil {
		log.Fatalf("kubernetes config: %v", err)
	}
	setRateLimits(cfg)
	mgr, err := newManager(cfg)
	if err != nil {
		log.Fatalf("controller manager: %v", err)
	}
	engines := map[engine.Key]engine.Engine{
		{Provider: cnpg.ProviderName, Method: v1alpha1.MethodClone}:    cnpg.New(mgr.GetAPIReader(), mgr.GetClient()),
		{Provider: cnpg.ProviderName, Method: v1alpha1.MethodSnapshot}: cnpg.NewSnapshot(mgr.GetAPIReader(), mgr.GetClient()),
		// Until GA, also under the name the provider registered before
		// openeverest/openeverest#4189.
		{Provider: cnpg.LegacyProviderName, Method: v1alpha1.MethodClone}:    cnpg.New(mgr.GetAPIReader(), mgr.GetClient()),
		{Provider: cnpg.LegacyProviderName, Method: v1alpha1.MethodSnapshot}: cnpg.NewSnapshot(mgr.GetAPIReader(), mgr.GetClient()),
		{Provider: mariadb.ProviderName, Method: v1alpha1.MethodSnapshot}:    mariadb.NewSnapshot(mgr.GetAPIReader(), mgr.GetClient()),
		{Provider: mssql.ProviderName, Method: v1alpha1.MethodSnapshot}:      mssql.NewSnapshot(mgr.GetAPIReader(), mgr.GetClient()),
		{Provider: peat.ProviderName, Method: v1alpha1.MethodSnapshot}:       peat.NewSnapshot(mgr.GetAPIReader(), mgr.GetClient()),
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := controller.IndexInstance(ctx, mgr); err != nil {
		log.Fatalf("index Branches: %v", err)
	}
	if err := controller.IndexOperations(ctx, mgr); err != nil {
		log.Fatalf("index Operations: %v", err)
	}
	if err := (&controller.Reconciler{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(), Engines: engines}).SetupWithManager(mgr); err != nil {
		log.Fatalf("set up controller: %v", err)
	}
	if err := controller.NewRestorePointReconciler(mgr.GetClient(), mgr.GetAPIReader(), engines).SetupWithManager(mgr); err != nil {
		log.Fatalf("set up restore point controller: %v", err)
	}
	if err := controller.NewOperationReconciler(mgr.GetClient(), mgr.GetAPIReader(), engines).SetupWithManager(mgr); err != nil {
		log.Fatalf("set up operation controller: %v", err)
	}

	s := &server{
		everest:    newEverestClient(core),
		k8sCluster: envOrDefault("K8S_CLUSTER", defaultK8sCluster),
		kube:       mgr.GetClient(),
		reader:     mgr.GetAPIReader(),
		engines:    engines,
	}
	srv := &http.Server{
		Addr:              ":" + envOrDefault("PORT", "8080"),
		Handler:           newMux(s),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	go func() {
		// Every replica serves the API from the shared cache; only the leader reconciles.
		if err := mgr.Start(ctx); err != nil {
			log.Fatalf("controller manager: %v", err)
		}
	}()
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		log.Fatal("controller cache did not sync")
	}

	log.Printf("plugin-branching backend listening on %s (everest API: %s)", srv.Addr, s.everest.baseURL)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(fmt.Errorf("server error: %w", err))
	}
}
