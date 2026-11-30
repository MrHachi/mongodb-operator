package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/MrHachi/mongodb-operator/internal/manager/pkg/mongodb"
	"github.com/go-chi/chi/v5"
)

func (m *InstanceManager) HandleLivez(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNoContent)
}

func (m *InstanceManager) HandleReadyz(w http.ResponseWriter, r *http.Request) {
	client, clientMode, release := m.acquireClient()
	defer release()

	if client == nil {
		m.logger.Warn(
			"MongoDB readiness check failed because no client is available",
			"mongo_client_mode", clientMode,
		)
		http.Error(w, "MongoDB is not ready", http.StatusServiceUnavailable)
		return
	}
	if err := client.Ping(r.Context()); err != nil {
		m.logger.Warn(
			"MongoDB readiness check failed",
			"mongo_client_mode", clientMode, "error", err,
		)
		http.Error(w, "MongoDB is not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (m *InstanceManager) HandleInitiate(w http.ResponseWriter, r *http.Request) {
	client, clientMode, release := m.acquireClient()
	defer release()

	err := client.InitiateReplicaSet(r.Context(), m.rsName, m.hostname)
	if err != nil {
		m.logger.Error(
			"Could not initiate MongoDB replica set",
			"replica_set", m.rsName, "mongo_client_mode", clientMode, "error", err,
		)
		if writeMongoError(w, err) {
			return
		}
		if strings.Contains(err.Error(), "already exists") || strings.Contains(err.Error(), "already initialized") {
			w.WriteHeader(http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	m.logger.Info("Initiated MongoDB replica set", "replica_set", m.rsName)
	w.WriteHeader(http.StatusOK)
}

func (m *InstanceManager) HandleAdmin(w http.ResponseWriter, r *http.Request) {
	var req AdminRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	if err := decoder.Decode(&req); err != nil || req.Username == "" || req.Password == "" {
		http.Error(w, "Invalid admin credentials", http.StatusBadRequest)
		return
	}

	client, clientMode, release := m.acquireClient()
	defer release()

	adminClient, err := client.NewAuthenticatedClient(r.Context(), req.Username, req.Password, "admin")
	if err == nil {
		_ = adminClient.Close(context.Background())
		m.logger.Info("Validated existing MongoDB admin credentials", "mongo_client_mode", clientMode)
		w.WriteHeader(http.StatusOK)
		return
	}
	m.logger.Info(
		"Could not authenticate existing MongoDB admin user; attempting creation",
		"mongo_client_mode", clientMode, "error", err,
	)

	err = client.CreateAdminUser(r.Context(), req.Username, req.Password)
	if err != nil {
		m.logger.Error(
			"Could not create MongoDB admin user",
			"mongo_client_mode", clientMode, "error", err,
		)
		if writeMongoError(w, err) {
			return
		}
		if strings.Contains(err.Error(), "already exists") {
			w.WriteHeader(http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	m.logger.Info("Created MongoDB admin user", "mongo_client_mode", clientMode)
	w.WriteHeader(http.StatusOK)
}

type AdminRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func (m *InstanceManager) HandleInstanceManagerUser(w http.ResponseWriter, r *http.Request) {
	var req AdminRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	if err := decoder.Decode(&req); err != nil || req.Username == "" || req.Password == "" {
		http.Error(w, "Invalid admin credentials", http.StatusBadRequest)
		return
	}

	client, clientMode, release := m.acquireClient()
	defer release()
	adminClient, err := client.NewAuthenticatedClient(r.Context(), req.Username, req.Password, "admin")
	if err != nil {
		m.logger.Warn(
			"Could not authenticate admin credentials while provisioning instance-manager user",
			"mongo_client_mode", clientMode, "error", err,
		)
		if errors.Is(err, mongodb.ErrAuthenticationFailed) {
			http.Error(w, "Admin authentication failed", http.StatusUnauthorized)
			return
		}
		if writeMongoError(w, err) {
			return
		}
		http.Error(w, "Could not authenticate with MongoDB", http.StatusServiceUnavailable)
		return
	}
	defer func() { _ = adminClient.Close(context.Background()) }()

	instanceManagerPassword, err := m.readInstanceManagerPassword()
	if err != nil {
		m.logger.Error("Could not read instance-manager credentials", "error", err)
		http.Error(w, "Could not read instance-manager credentials", http.StatusInternalServerError)
		return
	}
	if err := adminClient.EnsureInstanceManagerUser(r.Context(), instanceManagerPassword); err != nil {
		m.logger.Error("Could not ensure instance-manager MongoDB user", "error", err)
		if writeMongoError(w, err) {
			return
		}
		http.Error(w, "Could not create or update instance-manager user", http.StatusInternalServerError)
		return
	}
	m.logger.Info("Ensured instance-manager MongoDB user")
	w.WriteHeader(http.StatusNoContent)
}

func (m *InstanceManager) HandleGetTopology(w http.ResponseWriter, r *http.Request) {
	client, clientMode, release := m.acquireClient()
	defer release()

	topology, err := client.GetTopology(r.Context())
	if err != nil {
		m.logger.Error(
			"Could not get MongoDB topology",
			"mongo_client_mode", clientMode, "error", err,
		)
		if !writeMongoError(w, err) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	m.logger.Info(
		"Retrieved MongoDB topology",
		"mongo_client_mode", clientMode, "member_count", len(topology.Members),
	)
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(topology); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}

func (m *InstanceManager) HandleGetConfig(w http.ResponseWriter, r *http.Request) {
	client, clientMode, release := m.acquireClient()
	defer release()

	config, err := client.GetConfig(r.Context())
	if err != nil {
		m.logger.Error("Could not get MongoDB replica set configuration",
			"mongo_client_mode", clientMode, "error", err,
		)
		if !writeMongoError(w, err) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	m.logger.Info(
		"Retrieved MongoDB replica set configuration",
		"mongo_client_mode", clientMode, "version", config.Version, "member_count", len(config.Members),
	)
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(config); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (m *InstanceManager) HandleRemoveMember(w http.ResponseWriter, r *http.Request) {
	podName := chi.URLParam(r, "podName")
	if podName == "" {
		http.Error(w, "Pod name is required", http.StatusBadRequest)
		return
	}

	client, clientMode, release := m.acquireClient()
	defer release()

	if err := client.RemoveMember(r.Context(), m.memberHost(podName)); err != nil {
		m.logger.Error(
			"Could not remove MongoDB replica-set member",
			"pod_name", podName, "mongo_client_mode", clientMode, "error", err,
		)
		if !writeMongoError(w, err) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	m.logger.Info(
		"Removed MongoDB replica-set member",
		"pod_name", podName, "mongo_client_mode", clientMode,
	)
	w.WriteHeader(http.StatusNoContent)
}

func (m *InstanceManager) HandleAddMember(w http.ResponseWriter, r *http.Request) {
	podName := chi.URLParam(r, "podName")
	if podName == "" {
		http.Error(w, "Pod name is required", http.StatusBadRequest)
		return
	}

	client, clientMode, release := m.acquireClient()
	defer release()

	if err := client.AddMember(r.Context(), m.memberHost(podName)); err != nil {
		m.logger.Error(
			"Could not add MongoDB replica-set member",
			"pod_name", podName, "mongo_client_mode", clientMode, "error", err,
		)
		if !writeMongoError(w, err) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	m.logger.Info(
		"Added MongoDB replica-set member",
		"pod_name", podName, "mongo_client_mode", clientMode,
	)
	w.WriteHeader(http.StatusNoContent)
}

func (m *InstanceManager) HandleTransferLeadership(w http.ResponseWriter, _ *http.Request) {
	m.transferLeadership()
	w.WriteHeader(http.StatusAccepted)
}

func (m *InstanceManager) HandleGetLeadership(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(LeadershipStatus{Leading: m.leadershipStatus()}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// LeadershipStatus reports the current instance-manager lease holder.
type LeadershipStatus struct {
	Leading bool `json:"leading"`
}
