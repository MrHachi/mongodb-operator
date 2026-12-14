/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/internal/controller/discovery"
	"github.com/MrHachi/mongodb-operator/internal/controller/resources"
	mdb "github.com/MrHachi/mongodb-operator/internal/mongodb"
)

// selectScaleInCandidate returns an error when it can't establish that scale-in
// is safe right now; that does not mean the reconciliation operation failed.
func selectScaleInCandidate(topology *mdb.Topology, config *mdb.ReplicaSetConfig, pods []corev1.Pod, threshold time.Duration) (*corev1.Pod, error) {
	if err := validateTopologyConfigMembers(topology, config); err != nil {
		return nil, fmt.Errorf("validate topology and configuration members: %w", err)
	}

	podsByMemberID, err := stableMemberPods(topology, pods)
	if err != nil {
		return nil, fmt.Errorf("get stable member pods: %w", err)
	}

	secondaries := eligibleDrainSecondaries(topology.Members, podsByMemberID, threshold)
	votingSecondaries, err := filterVotingEligibleSecondaries(secondaries, config)
	if err != nil {
		return nil, fmt.Errorf("check voting eligibility: %w", err)
	}
	if len(votingSecondaries) == 0 {
		return nil, fmt.Errorf("no voting %s has known replication lag within the %s drainThreshold", mdb.StateSecondary, threshold)
	}
	slices.SortFunc(votingSecondaries, func(a, b *mdb.Member) int {
		return cmp.Or(
			cmp.Compare(b.ReplicationLag, a.ReplicationLag),
			cmp.Compare(a.ID, b.ID),
		)
	})

	candidate := votingSecondaries[0]
	if err := verifyScaleInSafety(topology, config, candidate.ID, threshold); err != nil {
		return nil, fmt.Errorf("verify scale-in safety: %w", err)
	}
	return podsByMemberID[candidate.ID], nil
}

// verifyScaleInSafety reports whether removing candidateID preserves voting
// quorum, survivor replication health, and a stable topology/configuration view.
func verifyScaleInSafety(topology *mdb.Topology, config *mdb.ReplicaSetConfig, candidateID int, threshold time.Duration) error {
	if err := validateTopologyConfigMembers(topology, config); err != nil {
		return fmt.Errorf("replica set configuration is unstable: %w", err)
	}

	votingMembers, healthyVotingMembers, err := countHealthyVoters(topology.Members, config)
	if err != nil {
		return fmt.Errorf("count healthy voting members: %w", err)
	}
	if votingMembers == 0 {
		return errors.New("replica set voting configuration is unavailable")
	}
	if currentQuorum := votingMembers/2 + 1; healthyVotingMembers < currentQuorum {
		return fmt.Errorf("current replica set has %d healthy voters, but quorum requires %d", healthyVotingMembers, currentQuorum)
	}
	if newQuorum, newHealthyVotingMembers := (votingMembers-1)/2+1, healthyVotingMembers-1; newHealthyVotingMembers < newQuorum {
		return fmt.Errorf(
			"after removing member %d, the replica set would have %d healthy voters, but quorum would require %d",
			candidateID, newHealthyVotingMembers, newQuorum,
		)
	}

	if err := validateSurvivingMembers(topology.Members, config, candidateID, threshold); err != nil {
		return fmt.Errorf("validate surviving members: %w", err)
	}
	return nil
}

func stableMemberPods(topology *mdb.Topology, pods []corev1.Pod) (map[int]*corev1.Pod, error) {
	if topology == nil || len(topology.Members) == 0 {
		return nil, errors.New("replica set configuration is unavailable or unstable")
	}

	podsByMemberID := make(map[int]*corev1.Pod, len(topology.Members))
	primaryCount := 0
	for i := range topology.Members {
		member := &topology.Members[i]

		if pod := discovery.PodForMember(pods, member.Host); pod != nil {
			podsByMemberID[member.ID] = pod
		}

		if member.State == mdb.StatePrimary {
			primaryCount++
			if member.ConfigVersion <= 0 {
				return nil, errors.New("PRIMARY replica set configuration version is unavailable")
			}
			if member.Optimes.AppliedAt.IsZero() {
				return nil, fmt.Errorf("%s applied optime is unavailable", mdb.StatePrimary)
			}
		}
	}

	if primaryCount != 1 {
		return nil, fmt.Errorf("replica set must report exactly one %s before scale-in", mdb.StatePrimary)
	}
	return podsByMemberID, nil
}

func countHealthyVoters(members []mdb.Member, config *mdb.ReplicaSetConfig) (int, int, error) {
	total, healthy := 0, 0
	for i := range members {
		member := &members[i]
		configMember, ok := configMemberForID(config, member.ID)
		if !ok {
			return 0, 0, fmt.Errorf("replica set configuration is missing member ID %d", member.ID)
		}
		if configMember.Config.Votes == nil || *configMember.Config.Votes == 0 {
			continue
		}
		total++

		if member.State == mdb.StatePrimary || member.State == mdb.StateSecondary {
			healthy++
		}
	}
	return total, healthy, nil
}

func eligibleDrainSecondaries(members []mdb.Member, podsByMemberID map[int]*corev1.Pod, threshold time.Duration) []*mdb.Member {
	secondaries := make([]*mdb.Member, 0, len(members))
	for i := range members {
		member := &members[i]

		if member.State != mdb.StateSecondary {
			continue
		}

		if !member.LagAvailable ||
			member.ReplicationLag > threshold ||
			member.Optimes.AppliedAt.IsZero() {
			continue
		}

		pod := podsByMemberID[member.ID]
		if pod == nil || !discovery.PodReadyWithIP(pod) {
			continue
		}

		secondaries = append(secondaries, member)
	}
	return secondaries
}

func filterVotingEligibleSecondaries(secondaries []*mdb.Member, config *mdb.ReplicaSetConfig) ([]*mdb.Member, error) {
	votingSecondaries := make([]*mdb.Member, 0, len(secondaries))
	for _, member := range secondaries {
		configMember, ok := configMemberForID(config, member.ID)
		if !ok {
			return nil, fmt.Errorf("replica set configuration is missing member ID %d", member.ID)
		}
		if configMember.Config.VotingEligible {
			votingSecondaries = append(votingSecondaries, member)
		}
	}
	return votingSecondaries, nil
}

func validateSurvivingMembers(members []mdb.Member, config *mdb.ReplicaSetConfig, candidateID int, threshold time.Duration) error {
	for i := range members {
		member := &members[i]
		if member.ID == candidateID {
			continue
		}

		configMember, ok := configMemberForID(config, member.ID)
		if !ok {
			return fmt.Errorf("replica set configuration is missing member ID %d", member.ID)
		}
		if configMember.Config.ArbiterOnly {
			continue
		}

		if member.State != mdb.StatePrimary && member.State != mdb.StateSecondary {
			return fmt.Errorf("surviving data-bearing member %q is not healthy (state %s)", member.Host, member.State)
		}
		if member.State == mdb.StateSecondary && (!member.LagAvailable || member.ReplicationLag > threshold) {
			return fmt.Errorf("surviving %s %q is outside the %s replication health threshold", mdb.StateSecondary, member.Host, threshold)
		}
	}
	return nil
}

func validateTopologyConfigMembers(topology *mdb.Topology, config *mdb.ReplicaSetConfig) error {
	if topology == nil {
		return errors.New("received nil topology")
	}
	if config == nil {
		return errors.New("received nil config")
	}
	if len(topology.Members) == 0 {
		return errors.New("replica set topology member list empty")
	}
	if len(topology.Members) != len(config.Members) {
		return errors.New("replica set topology and configuration member lists do not match")
	}

	for i, member := range topology.Members {
		for j := range i {
			if topology.Members[j].ID == member.ID {
				return fmt.Errorf("replica set topology contains duplicate member ID %d", member.ID)
			}
		}
	}
	for i, member := range config.Members {
		for j := range i {
			if config.Members[j].ID == member.ID {
				return fmt.Errorf("replica set configuration contains duplicate member ID %d", member.ID)
			}
		}
		if _, ok := topologyMemberForID(topology.Members, member.ID); !ok {
			return fmt.Errorf("replica set topology is missing member ID %d", member.ID)
		}
	}
	return nil
}

func configMemberForID(config *mdb.ReplicaSetConfig, memberID int) (mdb.ReplicaSetConfigMember, bool) {
	if config == nil {
		return mdb.ReplicaSetConfigMember{}, false
	}
	for i := range config.Members {
		if config.Members[i].ID == memberID {
			return config.Members[i], true
		}
	}
	return mdb.ReplicaSetConfigMember{}, false
}

func topologyMemberForID(members []mdb.Member, memberID int) (mdb.Member, bool) {
	for i := range members {
		if members[i].ID == memberID {
			return members[i], true
		}
	}
	return mdb.Member{}, false
}

func primaryHost(topology *mdb.Topology) string {
	for i := range topology.Members {
		if topology.Members[i].State == mdb.StatePrimary {
			return topology.Members[i].Host
		}
	}
	return ""
}

func topologyMemberForPod(topology *mdb.Topology, pods []corev1.Pod, pod *corev1.Pod) *mdb.Member {
	for i := range topology.Members {
		memberPod := discovery.PodForMember(pods, topology.Members[i].Host)
		if memberPod != nil && memberPod.Name == pod.Name {
			return &topology.Members[i]
		}
	}
	return nil
}

// getScaleOutReplicaCandidate prioritizes an eligible jettisoned PVC and
// returns its replica ID and PVC. If no eligible PVC exists, it issues the
// next available ID and returns a nil PVC; the caller must create the PVC.
func (r *MongoDBReconciler) getScaleOutReplicaCandidate(ctx context.Context, mongodb *dbv1beta1.MongoDB, pods []corev1.Pod) (string, *corev1.PersistentVolumeClaim, error) {
	occupied := make(map[string]struct{}, len(pods))
	for i := range pods {
		if id, ok := replicaIDFromResourceName(pods[i].Name, mongodb.Name+"-r-", ""); ok {
			occupied[id] = struct{}{}
		}
	}

	pvcList := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcList, client.InNamespace(mongodb.Namespace), client.MatchingLabels(resources.Labels(mongodb))); err != nil {
		return "", nil, fmt.Errorf("list managed replica PVCs: %w", err)
	}
	slices.SortFunc(pvcList.Items, func(a, b corev1.PersistentVolumeClaim) int { return cmp.Compare(a.Name, b.Name) })

	var candidateID string
	var candidatePVC *corev1.PersistentVolumeClaim
	for i := range pvcList.Items {
		replicaPvc := &pvcList.Items[i]

		owner := metav1.GetControllerOf(replicaPvc)
		if owner == nil || owner.UID != mongodb.UID || owner.Kind != dbv1beta1.MongoDBKind {
			continue
		}
		if replicaPvc.Labels[resources.PVCStatusLabel] != resources.PVCStatusJettisoned {
			continue
		}

		memberId := replicaPvc.Labels[resources.PVCMemberLabel]
		replicaId, ok := strings.CutPrefix(memberId, "r-")
		if !ok || replicaId == "" || !isReplicaID(replicaId) {
			continue
		}
		if _, exists := occupied[replicaId]; exists {
			continue
		}
		candidateID, candidatePVC = replicaId, replicaPvc
		break
	}
	if candidatePVC == nil {
		var err error
		candidateID, err = nextReplicaID(mongodb.Name, pods)
		if err != nil {
			return "", nil, fmt.Errorf("allocate replica ID: %w", err)
		}
	}
	return candidateID, candidatePVC, nil
}

func isReplicaID(id string) bool {
	for _, char := range id {
		if char < 'a' || char > 'z' {
			return false
		}
	}
	return id != ""
}
