package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	managerapi "github.com/MrHachi/mongodb-operator/internal/manager/pkg/api"
	"github.com/MrHachi/mongodb-operator/internal/manager/pkg/auth"
	"github.com/MrHachi/mongodb-operator/internal/manager/pkg/mongodb"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type InstanceManager struct {
	mu                          sync.RWMutex
	mdbClient                   *mongodb.Client
	clientIsLocalhost           bool
	instanceManagerPasswordFile string
	leadership                  leadershipState
	kubeClient                  client.Client
	logger                      *slog.Logger

	authenticator                   *auth.Authenticator
	rsName, hostname                string
	serviceName                     string
	namespace                       string
	operatorServiceAccountNamespace string
	operatorServiceAccountName      string
}

func NewInstanceManager(
	kubeClient client.Client,
	mdbClient *mongodb.Client,
	authenticator *auth.Authenticator,
	logger *slog.Logger,
	instanceManagerPasswordFile, rsName, hostname,
	serviceName, namespace,
	operatorServiceAccountNamespace, operatorServiceAccountName string,
) *InstanceManager {
	if logger == nil {
		logger = slog.Default()
	}
	return &InstanceManager{
		kubeClient:                  kubeClient,
		mdbClient:                   mdbClient,
		clientIsLocalhost:           true,
		instanceManagerPasswordFile: instanceManagerPasswordFile,
		logger:                      logger,
		authenticator:               authenticator,
		rsName:                      rsName,
		hostname: fmt.Sprintf(
			"%s.%s.%s.svc.cluster.local:27017",
			hostname,
			serviceName,
			namespace,
		),
		serviceName:                     serviceName,
		namespace:                       namespace,
		operatorServiceAccountNamespace: operatorServiceAccountNamespace,
		operatorServiceAccountName:      operatorServiceAccountName,
	}
}

// RunPromotionLoop periodically promotes the direct localhost client once the
// instance-manager MongoDB user is available.
func (m *InstanceManager) RunPromotionLoop(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.promoteClient(ctx)
		}
	}
}

func (m *InstanceManager) promoteClient(ctx context.Context) {
	m.mu.RLock()
	if !m.clientIsLocalhost {
		m.mu.RUnlock()
		return
	}
	directClient := m.mdbClient
	m.mu.RUnlock()
	if directClient == nil {
		m.logger.Warn(
			"Cannot promote MongoDB client because no direct client is configured",
			"replica_set", m.rsName, "hostname", m.hostname,
		)
		return
	}
	password, err := m.readInstanceManagerPassword()
	if err != nil {
		m.logger.Warn(
			"Could not read instance-manager credentials for MongoDB client promotion",
			"replica_set", m.rsName, "hostname", m.hostname, "error", err,
		)
		return
	}

	authenticatedClient, err := directClient.NewAuthenticatedClient(
		ctx,
		mongodb.InstanceManagerUsername,
		password,
		"admin",
	)
	if err != nil {
		m.logger.Warn(
			"Could not authenticate MongoDB client with instance-manager credentials",
			"replica_set", m.rsName, "hostname", m.hostname, "error", err,
		)
		return
	}

	m.mu.Lock()
	if !m.clientIsLocalhost {
		m.mu.Unlock()
		_ = authenticatedClient.Close(context.Background())
		return
	}
	m.mdbClient = authenticatedClient
	m.clientIsLocalhost = false
	m.mu.Unlock()

	if err := directClient.Close(context.Background()); err != nil {
		m.logger.Warn(
			"Could not close direct MongoDB client after promotion",
			"replica_set", m.rsName, "hostname", m.hostname, "error", err,
		)
	}
	m.logger.Info("Promoted MongoDB client to instance-manager credentials", "replica_set", m.rsName, "hostname", m.hostname)
}

func (m *InstanceManager) acquireClient() (*mongodb.Client, string, func()) {
	m.mu.RLock()
	mode := "authenticated"
	if m.clientIsLocalhost {
		mode = "direct"
	}
	if m.mdbClient == nil {
		mode = "unavailable"
	}
	return m.mdbClient, mode, m.mu.RUnlock
}

func (m *InstanceManager) readInstanceManagerPassword() (string, error) {
	passwordBytes, err := os.ReadFile(m.instanceManagerPasswordFile)
	if err != nil {
		return "", fmt.Errorf("read instance-manager password file: %w", err)
	}
	password := strings.TrimSpace(string(passwordBytes))
	if password == "" {
		return "", fmt.Errorf("instance-manager password file is empty")
	}
	return password, nil
}

func (m *InstanceManager) requirePermission(verb string) func(http.Handler) http.Handler {
	return m.requireToken(func(ctx context.Context, token string) error {
		return m.authenticator.VerifyOperatorToken(ctx, token, m.namespace, verb)
	})
}

func (m *InstanceManager) requireOperator() func(http.Handler) http.Handler {
	return m.requireToken(func(ctx context.Context, token string) error {
		return m.authenticator.VerifyOperatorTokenIdentity(
			ctx,
			token,
			m.operatorServiceAccountNamespace,
			m.operatorServiceAccountName,
		)
	})
}

func (m *InstanceManager) requireToken(verify func(context.Context, string) error) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authHeader := r.Header.Get("Authorization")
			if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
				http.Error(w, "Missing or invalid authorization header", http.StatusUnauthorized)
				return
			}
			token := strings.TrimPrefix(authHeader, "Bearer ")

			if err := verify(r.Context(), token); err != nil {
				http.Error(w, fmt.Sprintf("verify operator token: %v", err), http.StatusForbidden)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func (m *InstanceManager) memberHost(podName string) string {
	return fmt.Sprintf("%s.%s.%s.svc.cluster.local:27017", podName, m.serviceName, m.namespace)
}

func writeMongoError(w http.ResponseWriter, err error) bool {
	var code string
	switch {
	case errors.Is(err, mongodb.ErrNotInitialized):
		code = managerapi.ErrorCodeMongoNotInitialized
	case errors.Is(err, mongodb.ErrUnauthorized):
		code = managerapi.ErrorCodeMongoUnauthorized
	default:
		return false
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusPreconditionFailed)
	_ = json.NewEncoder(w).Encode(managerapi.ErrorResponse{
		Code:    code,
		Message: err.Error(),
	})
	return true
}
