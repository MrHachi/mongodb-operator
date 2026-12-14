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
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/internal/controller/discovery"
	"github.com/MrHachi/mongodb-operator/internal/controller/resources"
	mdb "github.com/MrHachi/mongodb-operator/internal/mongodb"
)

// reconcileScaleOut assigns a new replica ID, optionally reclaims a jettisoned PVC,
// and creates the new replica's Pod, before calling provisionReplicaScaleOut to
// perform the rest of the scale-out procedure.
func (r *MongoDBReconciler) reconcileScaleOut(ctx context.Context, mongodb *dbv1beta1.MongoDB, pods []corev1.Pod) (ctrl.Result, error) {
	kubeResources := r.kubernetesResources()
	// 1. Assign a new replica ID (or derive it from a jettisoned PVC to be reclaimed)
	candidateID, candidatePVC, err := r.getScaleOutReplicaCandidate(ctx, mongodb, pods)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("select scale-out candidate: %w", err)
	}

	// 2. Reclaim or provision new PVC
	if candidatePVC != nil {
		if err := r.reclaimReplicaPVC(ctx, candidatePVC); err != nil {
			return ctrl.Result{}, fmt.Errorf("reclaim PVC %s for scale-out: %w", candidatePVC.Name, err)
		}
	} else if err := kubeResources.EnsurePVC(ctx, mongodb, candidateID); err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure scale-out PVC: %w", err)
	}

	// 3. Ensure replica Pod
	pod, err := kubeResources.EnsureReplicaPod(ctx, mongodb, candidateID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure replica Pod: %w", err)
	}

	// Perform the rest of scale-out
	return r.provisionReplicaScaleOut(ctx, mongodb, pod, pods)
}

// provisionReplicaScaleOut waits for the given replica Pod to become ready,
// then joins it to the MongoDB cluster and removes the provisioning
// annotation.
func (r *MongoDBReconciler) provisionReplicaScaleOut(ctx context.Context, mongodb *dbv1beta1.MongoDB, pod *corev1.Pod, pods []corev1.Pod) (ctrl.Result, error) {
	if !discovery.PodReadyWithIP(pod) {
		return r.waitForReconciliation(ctx, mongodb, "ScaleOutPending", fmt.Sprintf("Scale-out is waiting for replica Pod %s to become ready", pod.Name), 15*time.Second)
	}

	topology, _, err := discovery.ClusterTopology(ctx, pods, mongodb.Name+"-r-a", r.discoveryManagerForPod)
	if err != nil {
		return r.waitForReconciliation(ctx, mongodb, "TopologyUnavailable", fmt.Sprintf("Scale-out is waiting for a current replica set topology: %v", err), 15*time.Second)
	}

	member := topologyMemberForPod(topology, pods, pod)
	if member == nil {
		primary := discovery.PodForMember(pods, primaryHost(topology))
		if primary == nil || !discovery.PodReadyWithIP(primary) {
			return r.waitForReconciliation(ctx, mongodb, "PrimaryUnavailable", "Scale-out is waiting for a Ready PRIMARY Pod to add the replica-set member", 15*time.Second)
		}

		if err := r.managerClientForPod(primary).AddMember(ctx, pod.Name); err != nil {
			return ctrl.Result{}, fmt.Errorf("add replica Pod %s to replica set using PRIMARY Pod %s: %w", pod.Name, primary.Name, err)
		}
		return r.waitForReconciliation(ctx, mongodb, "MemberAdditionPending", fmt.Sprintf("Scale-out is waiting for replica set membership to converge for Pod %s", pod.Name), 15*time.Second)
	}
	if member.State != mdb.StateSecondary && member.State != mdb.StatePrimary {
		return r.waitForReconciliation(ctx, mongodb, "ScaleOutPending", fmt.Sprintf("Scale-out is waiting for replica Pod %s to become a SECONDARY", pod.Name), 15*time.Second)
	}

	before := pod.DeepCopy()
	delete(pod.Annotations, resources.ProvisioningPodAnnotation)

	if err := r.Patch(ctx, pod, client.MergeFrom(before)); err != nil {
		return ctrl.Result{}, fmt.Errorf("clear provisioning annotation from Pod %s: %w", pod.Name, err)
	}
	return r.waitForReconciliation(ctx, mongodb, "ScaleOutPending", fmt.Sprintf("Scale-out completed replica Pod %s membership; checking cluster convergence", pod.Name), 15*time.Second)
}

func (r *MongoDBReconciler) reclaimReplicaPVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	before := pvc.DeepCopy()
	pvc.Labels[resources.PVCStatusLabel] = resources.PVCStatusInUse
	delete(pvc.Annotations, resources.PVCJettisonedAtAnnotation)
	delete(pvc.Annotations, resources.PVCDataTimeAnnotation)

	if err := r.Patch(ctx, pvc, client.MergeFrom(before)); err != nil {
		return fmt.Errorf("patch PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
	}
	return nil
}
