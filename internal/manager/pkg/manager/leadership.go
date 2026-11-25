package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

type leadershipState struct {
	mu      sync.RWMutex
	leader  string
	active  bool
	blocked bool
	cancel  context.CancelFunc
}

func (m *InstanceManager) RunLeadershipElection(ctx context.Context, client kubernetes.Interface) {
	if client == nil {
		m.logger.Error("Could not run leadership election", "error", fmt.Errorf("Kubernetes client is required"))
		return
	}

	identity := m.hostname
	if identity == "" {
		m.logger.Error("Could not run leadership election", "error", fmt.Errorf("MongoDB hostname is required"))
		return
	}

	electionCtx, cancel := context.WithCancel(ctx)
	m.leadership = &leadershipState{cancel: cancel}
	leaseName := instanceManagerLeaseName(m.rsName)
	leaderelection.RunOrDie(electionCtx, leaderelection.LeaderElectionConfig{
		Lock: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Name: leaseName, Namespace: m.namespace},
			Client:     client.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{Identity: identity},
		},
		LeaseDuration:   15 * time.Second,
		RenewDeadline:   10 * time.Second,
		RetryPeriod:     2 * time.Second,
		ReleaseOnCancel: false,
		Name:            "mongodb-instance-manager",
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { m.setLeadership(m.hostname, true) },
			OnStoppedLeading: func() { m.setLeadership("", false) },
			OnNewLeader: func(holder string) {
				if holder != identity {
					m.setLeadership(holder, false)
				}
			},
		},
	})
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

func (m *InstanceManager) setLeadership(holder string, active bool) {
	state := m.leadership
	if state == nil {
		return
	}

	state.mu.Lock()
	if !state.blocked || !active {
		state.leader, state.active = holder, active
	}
	state.mu.Unlock()
}

func (m *InstanceManager) leadershipStatus() string {
	state := m.leadership
	if state == nil {
		return ""
	}

	state.mu.RLock()
	defer state.mu.RUnlock()
	return state.leader
}

func (m *InstanceManager) transferLeadership() {
	state := m.leadership
	if state == nil {
		return
	}

	state.mu.Lock()
	state.blocked = true
	cancel := state.cancel
	state.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
