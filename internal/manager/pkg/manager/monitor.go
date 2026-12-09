package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/internal/manager/pkg/monitoring"
	mdb "github.com/MrHachi/mongodb-operator/internal/mongodb"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	monitoringInterval = 5 * time.Second
	monitoringTimeout  = 5 * time.Second
)

// RunMonitoring reports replica set health for the current leadership term.
// Call it after publishing the term's epoch with advanceEpoch.
func (m *InstanceManager) RunMonitoring(ctx context.Context) error {
	m.leadership.mu.RLock()
	epoch := m.leadership.epoch
	m.leadership.mu.RUnlock()

	var primaryCheck monitoring.PrimaryCheck
	ticker := time.NewTicker(monitoringInterval)
	defer ticker.Stop()

	for ctx.Err() == nil {
		topology, config := m.pollMongoDB(ctx)
		if ctx.Err() != nil {
			return nil
		}
		conditions := m.evaluateMonitoringConditions(topology, config, &primaryCheck)

		reportCtx, cancel := context.WithTimeout(ctx, monitoringTimeout)
		err := m.publishMonitoringConditions(reportCtx, epoch, conditions)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			if errors.Is(err, errStaleLeadershipEpoch) {
				return fmt.Errorf("publish monitoring conditions: %w", err)
			}
			m.logger.Warn("Could not publish monitoring conditions", "error", err)
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

// pollMongoDB polls MongoDB for replica set toplogy and config.
// In event of error, it logs the error and returns what it was able to find
// to enable performing checks on the information available.
func (m *InstanceManager) pollMongoDB(ctx context.Context) (*mdb.Topology, *mdb.ReplicaSetConfig) {
	pollCtx, cancel := context.WithTimeout(ctx, monitoringTimeout)
	defer cancel()

	mongoClient, _, release := m.acquireClient()
	defer release()
	if mongoClient == nil {
		m.logger.Warn("Could not poll MongoDB because the client is unavailable")
		return nil, nil
	}

	topology, err := mongoClient.GetTopology(pollCtx)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("Could not get MongoDB topology for monitoring", "error", err)
		}
		return nil, nil
	}
	config, err := mongoClient.GetConfig(pollCtx)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("Could not get MongoDB voting configuration for monitoring", "error", err)
		}
		return topology, nil
	}

	return topology, config
}

func (m *InstanceManager) evaluateMonitoringConditions(
	topology *mdb.Topology, config *mdb.ReplicaSetConfig, primary *monitoring.PrimaryCheck,
) []metav1.Condition {
	quorum, quorumOK, err := monitoring.CheckNoQuorum(topology, config)
	if err != nil {
		m.logger.Warn("Failed to check quorum", "error", err)
	}
	instances, instancesOK, err := monitoring.CheckUnhealthyInstances(topology)
	if err != nil {
		m.logger.Warn("Failed to check topology health", "error", err)
	}
	noPrimary, primaryOK, err := primary.CheckNoPrimary(topology, time.Now())
	if err != nil {
		m.logger.Warn("Failed to check for primary", "error", err)
	}

	// The checks return no condition for missing inputs. The polling code
	// logs the underlying cause, and the CR records which checks were unavailable.
	if !quorumOK {
		quorum = unavailableMonitoringCondition(dbv1beta1.ConditionNoQuorum)
		if topology != nil {
			quorum.Reason = dbv1beta1.ReasonVotingInformationUnavailable
			quorum.Message = "MongoDB voting configuration is unavailable."
		}
	}
	if !instancesOK {
		instances = unavailableMonitoringCondition(dbv1beta1.ConditionUnhealthyInstances)
	}
	if !primaryOK {
		noPrimary = unavailableMonitoringCondition(dbv1beta1.ConditionNoPrimary)
	}

	conditions := make([]metav1.Condition, 0, 4)
	conditions = append(conditions, quorum, instances, noPrimary)
	return append(conditions, monitoring.DegradedCondition(conditions))
}

func unavailableMonitoringCondition(kind string) metav1.Condition {
	return metav1.Condition{
		Type:    kind,
		Status:  metav1.ConditionUnknown,
		Reason:  dbv1beta1.ReasonTopologyUnavailable,
		Message: "MongoDB replica set topology is unavailable.",
	}
}

func (m *InstanceManager) publishMonitoringConditions(ctx context.Context, epoch int32, conditions []metav1.Condition) error {
	key := client.ObjectKey{Namespace: m.namespace, Name: m.rsName}
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		current := &dbv1beta1.MongoDB{}
		if err := m.kubeClient.Get(ctx, key, current); err != nil {
			return fmt.Errorf("get MongoDB %s: %w", key, err)
		}
		if current.Status.Monitoring.Epoch != epoch {
			return fmt.Errorf("monitoring epoch %d differs from MongoDB status epoch %d: %w",
				epoch, current.Status.Monitoring.Epoch, errStaleLeadershipEpoch)
		}

		changed := false
		for _, condition := range conditions {
			condition.ObservedGeneration = current.Generation
			if apiMeta.SetStatusCondition(&current.Status.Conditions, condition) {
				changed = true
			}
		}
		if !changed {
			return nil
		}

		if err := ctx.Err(); err != nil {
			return fmt.Errorf("monitoring context ended before status update: %w", err)
		}
		resourceVersion := current.ResourceVersion
		m.logger.Debug("Updating MongoDB monitoring status",
			"mongodb", key.String(), "identity", m.hostname, "epoch", epoch, "resource_version", resourceVersion)
		if err := m.kubeClient.Status().Update(ctx, current); err != nil {
			if apiErrors.IsConflict(err) {
				m.logger.Debug("MongoDB monitoring status update conflicted",
					"mongodb", key.String(), "identity", m.hostname, "epoch", epoch, "resource_version", resourceVersion, "error", err)
			}
			return fmt.Errorf("update MongoDB %s status: %w", key, err)
		}
		m.logger.Debug("Updated MongoDB monitoring status",
			"mongodb", key.String(), "identity", m.hostname, "epoch", epoch, "resource_version", current.ResourceVersion)
		return nil
	})
	if err != nil {
		return fmt.Errorf("update monitoring status: %w", err)
	}
	return nil
}
