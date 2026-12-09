package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	mdb "github.com/MrHachi/mongodb-operator/internal/mongodb"
)

const (
	leaseDuration = 15 * time.Second
	renewDeadline = 10 * time.Second
	retryPeriod   = 2 * time.Second

	electionCooldown       = 15 * time.Second
	membershipCheckTimeout = 5 * time.Second
)

var (
	errStaleLeadershipEpoch = errors.New("stale leadership epoch in instance manager node")
)

type leadershipState struct {
	mu         sync.RWMutex
	electionID uint8

	// used in node leadership reporting
	leading bool

	// used as a fencing token and only sent by the leader,
	// so we will only update this in our memory once the node becomes leader
	epoch int32

	// a context.CancelFunc to exit the inner context (electionCtx) and
	// allow another node to become leader
	stepDown context.CancelFunc
}

// RunLeadershipElection starts the leadership election code loop, running the
// MongoDB service degradation status reporting when leadership is acquired.
func (m *InstanceManager) RunLeadershipElection(ctx context.Context, leaseClient coordinationclient.LeasesGetter) {
	if m.kubeClient == nil {
		m.logger.Error("Could not run leadership election", "error", errors.New("kubernetes client is required"))
		return
	}
	if m.hostname == "" {
		m.logger.Error("Could not run leadership election", "error", errors.New("mongoDB hostname is required"))
		return
	}

	leaseName := instanceManagerLeaseName(m.rsName)
	leaseNamespace := m.namespace

	lock := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Name: leaseName, Namespace: leaseNamespace},
		Client:     leaseClient,
		LockConfig: resourcelock.ResourceLockConfig{Identity: m.hostname},
	}

	for {
		leCtx, cancel := context.WithCancel(ctx)

		m.leadership.mu.Lock()
		m.leadership.electionID++
		electionID := m.leadership.electionID
		m.leadership.stepDown = cancel
		m.leadership.leading = false
		m.leadership.mu.Unlock()

		leaderelection.RunOrDie(leCtx, leaderelection.LeaderElectionConfig{
			Lock: lock,

			// "IMPORTANT: you MUST ensure that any code you have that
			// is protected by the lease must terminate **before**
			// you call cancel. Otherwise, you could have a background
			// loop still running and another process could
			// get elected before your background loop finished, violating
			// the stated goal of the lease."
			// ~ The Guy from the Example
			// (Also in the doc comment on `ReleaseOnCancel`)
			ReleaseOnCancel: true,

			LeaseDuration: leaseDuration,
			RenewDeadline: renewDeadline,
			RetryPeriod:   retryPeriod,

			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(ctx context.Context) {
					defer cancel()

					lease := &coordinationv1.Lease{}
					if err := m.kubeClient.Get(ctx, client.ObjectKey{
						Name:      leaseName,
						Namespace: leaseNamespace,
					}, lease); err != nil {
						m.logger.Error("Failed to get lease",
							"error", err,
						)
						return
					}

					if lease.Spec.HolderIdentity == nil || lease.Spec.LeaseTransitions == nil {
						m.logger.Warn("Incomplete lease object",
							"holder_identity", lease.Spec.HolderIdentity,
							"lease_transitions", lease.Spec.LeaseTransitions,
						)
						return
					}

					if *lease.Spec.HolderIdentity != m.hostname {
						m.logger.Warn("Unexpected lease holder",
							"expected", m.hostname,
							"actual", *lease.Spec.HolderIdentity,
						)
						return
					}

					member, err := m.isReplicaSetMember(ctx)
					if err != nil {
						m.logger.Warn("Could not verify replica set membership for leadership", "hostname", m.hostname, "error", err)
						return
					}
					if !member {
						m.logger.Info("Skipped leadership because local MongoDB is outside the replica set", "hostname", m.hostname)
						return
					}

					m.leadership.mu.Lock()
					if m.leadership.electionID != electionID || ctx.Err() != nil {
						m.leadership.mu.Unlock()
						return
					}
					m.leadership.epoch = *lease.Spec.LeaseTransitions + 1
					m.leadership.leading = true
					epoch := m.leadership.epoch
					m.leadership.mu.Unlock()

					if err := m.advanceEpoch(ctx, epoch); err != nil {
						m.logger.Error("Failed to advance epoch",
							"error", err,
						)
						return
					}

					m.logger.Info("Became leader", "identity", m.hostname)

					if err := m.RunMonitoring(ctx); err != nil {
						m.logger.Warn("Monitoring stopped", "identity", m.hostname, "epoch", epoch, "error", err)
					}
				},
				OnStoppedLeading: func() {
					cancel()
					m.leadership.mu.Lock()
					if m.leadership.electionID == electionID {
						m.leadership.electionID++
						m.leadership.leading = false
						m.leadership.stepDown = nil
					}
					m.leadership.mu.Unlock()
				},
				OnNewLeader: func(identity string) {
					if identity != m.hostname {
						m.logger.Info("Leadership change detected", "identity", identity)
					}
				},
			},
		})

		select {
		case <-ctx.Done():
			return
		case <-time.After(electionCooldown):
		}
	}
}

func (m *InstanceManager) isReplicaSetMember(ctx context.Context) (bool, error) {
	mongoClient, _, release := m.acquireClient()
	defer release()
	if mongoClient == nil {
		return false, errors.New("MongoDB client is required to verify replica set membership")
	}

	checkCtx, cancel := context.WithTimeout(ctx, membershipCheckTimeout)
	defer cancel()
	topology, err := mongoClient.GetTopology(checkCtx)
	if err != nil {
		return false, fmt.Errorf("verify local replica set membership: %w", err)
	}

	for _, member := range topology.Members {
		if member.Self && member.Host == m.hostname && member.State != mdb.StateRemoved {
			return true, nil
		}
	}
	return false, nil
}

// advanceEpoch updates the MongoDB's monitoring leader epoch.
// This will return an errStaleLeadershipEpoch if the instance manager's epoch is not
// strictly greater than the current epoch observed on the MongoDB resource.
func (m *InstanceManager) advanceEpoch(ctx context.Context, epoch int32) error {
	if m.kubeClient == nil {
		return errors.New("kubernetes client is required")
	}

	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		current := &dbv1beta1.MongoDB{}
		if err := m.kubeClient.Get(ctx, client.ObjectKey{
			Namespace: m.namespace,
			Name:      m.rsName,
		}, current); err != nil {
			return fmt.Errorf("get MongoDB: %w", err)
		}

		if epoch <= current.Status.Monitoring.Epoch {
			m.logger.Error(
				errStaleLeadershipEpoch.Error(),
				"new", epoch,
				"current", current.Status.Monitoring.Epoch,
			)
			return errStaleLeadershipEpoch
		}
		current.Status.Monitoring.Epoch = epoch

		if err := m.kubeClient.Status().Update(ctx, current); err != nil {
			return fmt.Errorf("update MongoDB status: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("update epoch: %w", err)
	}

	return nil
}

func (m *InstanceManager) transferLeadership() {
	m.leadership.mu.Lock()
	defer m.leadership.mu.Unlock()

	if m.leadership.stepDown == nil {
		m.logger.Warn("stepDown function is nil, election not running")
	} else {
		m.leadership.stepDown()
	}
}

func (m *InstanceManager) leadershipStatus() bool {
	m.leadership.mu.Lock()
	defer m.leadership.mu.Unlock()

	return m.leadership.leading
}

func instanceManagerLeaseName(mongodbName string) string {
	const suffix = "-instance-manager"
	name := mongodbName + suffix
	if len(name) <= 253 && len(validation.IsDNS1123Subdomain(name)) == 0 {
		return name
	}

	// Keep long names unique while respecting Kubernetes' object-name limit.
	sum := sha256.Sum256([]byte(mongodbName))
	hashSuffix := "-" + hex.EncodeToString(sum[:8]) + suffix

	base := strings.ReplaceAll(mongodbName, ".", "-")

	maxBaseLength := 253 - len(hashSuffix)

	if len(base) > maxBaseLength {
		base = base[:maxBaseLength]
	}
	base = strings.TrimRight(base, "-.")

	return base + hashSuffix
}
