package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/internal/manager/pkg/auth"
	"github.com/MrHachi/mongodb-operator/internal/manager/pkg/config"
	mgr "github.com/MrHachi/mongodb-operator/internal/manager/pkg/manager"
	"github.com/MrHachi/mongodb-operator/internal/manager/pkg/mongodb"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func main() {
	cfg := config.LoadConfig()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	if cfg.LogLevelError != nil {
		logger.Warn("Invalid instance-manager log level", "error", cfg.LogLevelError)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Use in-cluster config for running in Pod
	k8sCfg, err := rest.InClusterConfig()
	if err != nil {
		logger.Error("Could not load in-cluster Kubernetes configuration", "error", err)
		os.Exit(1)
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(dbv1beta1.AddToScheme(scheme))

	kubeClient, err := client.New(k8sCfg, client.Options{Scheme: scheme})
	if err != nil {
		logger.Error("Could not create Kubernetes client", "error", err)
		os.Exit(1)
	}

	dbClient, err := mongodb.NewClient(ctx, cfg.MongoURI)
	if err != nil {
		logger.Error("Could not connect to MongoDB", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := dbClient.Close(ctx); err != nil {
			logger.Error("Failed to close MongoDB client", "error", err)
		}
	}()

	authenticator := auth.NewAuthenticator(kubeClient)

	leaseClient, err := coordinationclient.NewForConfig(k8sCfg)
	if err != nil {
		logger.Error("Could not create Kubernetes Lease client", "error", err)
		os.Exit(1)
	}

	m := mgr.NewInstanceManager(
		kubeClient,
		dbClient,
		authenticator,
		logger,
		cfg.InstanceManagerPasswordFile,
		cfg.RSName,
		cfg.Hostname,
		cfg.ServiceName,
		cfg.Namespace,
		cfg.OperatorServiceAccountNamespace,
		cfg.OperatorServiceAccountName,
	)
	go m.RunLeadershipElection(ctx, leaseClient)
	go m.RunPromotionLoop(ctx)
	router := m.Serve()

	port := "8080"
	logger.Info("Starting instance-manager API server", "port", port)
	if err := http.ListenAndServe(":"+port, router); err != nil {
		logger.Error("Instance-manager API server failed", "error", err)
		os.Exit(1)
	}
}
