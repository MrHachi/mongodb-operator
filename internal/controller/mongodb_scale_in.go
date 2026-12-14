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
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/internal/controller/discovery"
	"github.com/MrHachi/mongodb-operator/internal/controller/resources"
	mdb "github.com/MrHachi/mongodb-operator/internal/mongodb"
)

const drainingCheckpointAnnotation = "db.mrhachi.dev/draining-checkpoint"

var errMajorityCommitCheckpointUnavailable = errors.New("primary majority-commit checkpoint is unavailable")

type drainCheckpoint struct {
	TimestampSeconds   uint32    `json:"timestamp_seconds"`
	TimestampIncrement uint32    `json:"timestamp_increment"`
	Term               int64     `json:"term"`
	WallTime           time.Time `json:"wall_time"`
}

// reconcileScaleIn selects a member candidate to drain, marks it with the draining annotation,
// then calls drainReplicaScaleIn to perform the rest of the scale-in procedure.
func (r *MongoDBReconciler) reconcileScaleIn(ctx context.Context, mongodb *dbv1beta1.MongoDB, pods []corev1.Pod) (ctrl.Result, error) {
	for i := range pods {
		if pods[i].DeletionTimestamp != nil {
			return r.waitForReconciliation(ctx, mongodb, "ScaleInPending", "Scale-in is waiting for an existing Pod deletion to complete", 15*time.Second)
		}
	}

	// 1. Read replica-set status and election settings from MongoDB via the instance-manager
	topology, config, err := discovery.ClusterTopology(ctx, pods, mongodb.Name+"-r-a", r.discoveryManagerForPod)
	if err != nil {
		return r.waitForReconciliation(ctx, mongodb, "TopologyUnavailable", fmt.Sprintf("Scale-in is waiting for a current replica set topology: %v", err), 15*time.Second)
	}

	// 2. Select a SECONDARY to drain
	targetPod, err := selectScaleInCandidate(topology, config, pods, mongodb.Spec.Scaling.DrainThreshold.Duration)
	if err != nil {
		return r.waitForReconciliation(ctx, mongodb, "ScaleInDeferred", err.Error(), 15*time.Second)
	}

	// 3. Mark the Pod as draining
	if err := r.markPodDraining(ctx, targetPod); err != nil {
		return ctrl.Result{}, fmt.Errorf("mark pod draining: %w", err)
	}

	// Perform the rest of the scale-in Pod draining procedure
	return r.drainReplicaScaleIn(ctx, mongodb, targetPod)
}

func (r *MongoDBReconciler) markPodDraining(ctx context.Context, pod *corev1.Pod) error {
	if pod.Annotations[resources.DrainingPodAnnotation] != "" {
		return nil
	}

	before := pod.DeepCopy()
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[resources.DrainingPodAnnotation] = "selected"

	if err := r.Patch(ctx, pod, client.MergeFrom(before)); err != nil {
		return fmt.Errorf("mark Pod %s/%s as draining: %w", pod.Namespace, pod.Name, err)
	}
	return nil
}

// drainReplicaScaleIn performs the bulk of the scale-in procedure, ensuring instance-manager
// leadership is moved away from the selected Pod and removing it once its optime reaches
// a given majority checkpoint.
// If at any point removing the replica would violate voting quorum or replica-set configuration,
// we defer scale-in and wait for stability to be restored.
func (r *MongoDBReconciler) drainReplicaScaleIn(ctx context.Context, mongodb *dbv1beta1.MongoDB, pod *corev1.Pod) (ctrl.Result, error) {
	pods, err := r.listManagedReplicaPods(ctx, mongodb)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("list managed replica Pods while performing scale-in: %w", err)
	}

	targetFound := false
	for i := range pods {
		if pods[i].Name == pod.Name {
			pod = &pods[i]
			targetFound = true
			break
		}
	}
	if !targetFound {
		return r.waitForReconciliation(ctx, mongodb, "ScaleInPending", fmt.Sprintf("Scale-in target Pod %s is no longer present", pod.Name), 15*time.Second)
	}

	topology, config, err := discovery.ClusterTopology(ctx, pods, mongodb.Name+"-r-a", r.discoveryManagerForPod)
	if err != nil {
		// TODO: we will likely want to either waitForReconciliation or return a blocking error, depending on the content of the error returned
		return r.waitForReconciliation(ctx, mongodb, "TopologyUnavailable", fmt.Sprintf("Scale-in is waiting for a current replica set topology: %v", err), 15*time.Second)
	}

	member := topologyMemberForPod(topology, pods, pod)
	checkpoint, checkpointExists, err := persistedDrainCheckpoint(pod)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure drain checkpoint for Pod %s: %w", pod.Name, err)
	}

	// 4. Ensure majority-commit checkpoint has been captured and persisted on the Pod annotations
	// -or-
	// Once member has been removed from MongoDB topology (member from topology == nil):
	// 6. Drain Pod and jettison PVC
	if member == nil {
		var checkpointToPersist *drainCheckpoint
		if checkpointExists {
			checkpointToPersist = &checkpoint
		} else {
			// If removal happened outside this workflow, finish the drain without inventing a data-time.
			logf.FromContext(ctx).Info("WARNING: Draining Pod has no persisted checkpoint; continuing without PVC data-time", "pod", pod.Name)
		}
		if err := r.markDrainedPVC(ctx, mongodb, pod, checkpointToPersist); err != nil {
			return ctrl.Result{}, fmt.Errorf("mark PVC for Pod %s as jettisoned: %w", pod.Name, err)
		}
		if err := r.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("delete drained Pod %s: %w", pod.Name, err)
		}
		return r.waitForReconciliation(ctx, mongodb, "ScaleInPending", fmt.Sprintf("Scale-in is waiting for drained Pod %s deletion to complete", pod.Name), 15*time.Second)
	}

	if !checkpointExists {
		checkpoint, err = r.ensureDrainCheckpoint(ctx, pod, topology.Optimes.LastCommittedOptime, topology.Optimes.LastCommittedWallTime)
		if err != nil {
			if errors.Is(err, errMajorityCommitCheckpointUnavailable) {
				return r.waitForReconciliation(ctx, mongodb, "DrainCheckpointUnavailable", "Scale-in is waiting for the primary to report a majority-commit checkpoint", 15*time.Second)
			}
			return ctrl.Result{}, fmt.Errorf("ensure drain checkpoint for Pod %s: %w", pod.Name, err)
		}
	}

	if member.State != mdb.StateSecondary {
		return r.waitForReconciliation(ctx, mongodb, "DrainTargetNotSecondary", fmt.Sprintf("Scale-in is waiting for Pod %s to return to SECONDARY before removing it", pod.Name), 15*time.Second)
	}

	// Ensure instance-manager leadership not on draining Pod
	ok, err := r.ensureInstanceManagerLeadershipAwayFrom(ctx, pod)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure leadership is away from Pod %s: %w", pod.Name, err)
	}
	if !ok {
		return r.waitForReconciliation(ctx, mongodb, "LeadershipTransferPending", fmt.Sprintf("Scale-in is waiting for leadership to move away from Pod %s", pod.Name), 15*time.Second)
	}

	// Wait for draining replica's optime to pass checkpoint
	if !optimeAtLeast(member.Optimes.DurableOptime, checkpoint.optime()) {
		return r.waitForReconciliation(ctx, mongodb, "DrainCheckpointPending", fmt.Sprintf("Scale-in is waiting for Pod %s durable optime to reach the captured majority-commit checkpoint", pod.Name), 15*time.Second)
	}

	if err := verifyScaleInSafety(topology, config, member.ID, mongodb.Spec.Scaling.DrainThreshold.Duration); err != nil {
		return r.waitForReconciliation(ctx, mongodb, "ScaleInDeferred", err.Error(), 15*time.Second)
	}

	primary := discovery.PodForMember(pods, primaryHost(topology))
	if primary == nil || !discovery.PodReadyWithIP(primary) {
		return r.waitForReconciliation(ctx, mongodb, "PrimaryUnavailable", "Scale-in is waiting for a Ready PRIMARY Pod to remove the replica-set member", 15*time.Second)
	}

	// 5. Remove member from MongoDB replica-set configuration
	if err := r.managerClientForPod(primary).RemoveMember(ctx, pod.Name); err != nil {
		return ctrl.Result{}, fmt.Errorf("remove Pod %s from replica set using PRIMARY Pod %s: %w", pod.Name, primary.Name, err)
	}
	return r.waitForReconciliation(ctx, mongodb, "MemberRemovalPending", fmt.Sprintf("Scale-in is waiting for the replica set to recognize removal of Pod %s", pod.Name), 15*time.Second)
}

func (r *MongoDBReconciler) markDrainedPVC(ctx context.Context, mongodb *dbv1beta1.MongoDB, pod *corev1.Pod, checkpoint *drainCheckpoint) error {
	pvcName := ""
	for i := range pod.Spec.Volumes {
		volume := &pod.Spec.Volumes[i]
		if volume.Name == "data" && volume.PersistentVolumeClaim != nil {
			pvcName = volume.PersistentVolumeClaim.ClaimName
			break
		}
	}
	if pvcName == "" {
		return fmt.Errorf("Pod %s has no data PVC volume", pod.Name) //nolint:staticcheck // Keep Kubernetes "Pod" capitalized.
	}

	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: pvcName}, pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("data PVC %s for Pod %s was not found: %w", pvcName, pod.Name, err)
		}
		return fmt.Errorf("get data PVC %s for Pod %s: %w", pvcName, pod.Name, err)
	}

	owner := metav1.GetControllerOf(pvc)
	if owner == nil || owner.UID != mongodb.UID || owner.Kind != dbv1beta1.MongoDBKind {
		return fmt.Errorf("data PVC %s is not owned by MongoDB %s/%s", pvcName, mongodb.Namespace, mongodb.Name)
	}

	before := pvc.DeepCopy()
	if pvc.Labels == nil {
		pvc.Labels = make(map[string]string)
	}
	pvc.Labels[resources.PVCStatusLabel] = resources.PVCStatusJettisoned
	if pvc.Annotations == nil {
		pvc.Annotations = make(map[string]string)
	}
	if pvc.Annotations[resources.PVCJettisonedAtAnnotation] == "" {
		pvc.Annotations[resources.PVCJettisonedAtAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
	}

	if checkpoint == nil {
		delete(pvc.Annotations, resources.PVCDataTimeAnnotation)
	} else {
		pvc.Annotations[resources.PVCDataTimeAnnotation] = checkpoint.WallTime.UTC().Format(time.RFC3339Nano)
	}
	if err := r.Patch(ctx, pvc, client.MergeFrom(before)); err != nil {
		return fmt.Errorf("patch data PVC %s as jettisoned: %w", pvcName, err)
	}
	return nil
}

// ensureInstanceManagerLeadershipAwayFrom requests a transfer from the draining
// Pod's instance-manager and reports whether the leadership check allows
// scale-in to proceed.
func (r *MongoDBReconciler) ensureInstanceManagerLeadershipAwayFrom(ctx context.Context, pod *corev1.Pod) (bool, error) {
	manager := r.managerClientForPod(pod)
	if err := manager.TransferLeadership(ctx); err != nil {
		return false, fmt.Errorf("request leadership transfer: %w", err)
	}

	leadership, err := manager.GetLeadership(ctx)
	if err != nil {
		return false, fmt.Errorf("get leadership status: %w", err)
	}
	if leadership == nil {
		return false, fmt.Errorf("instance-manager returned an empty leadership status")
	}
	return !leadership.Leading, nil
}

func persistedDrainCheckpoint(pod *corev1.Pod) (drainCheckpoint, bool, error) {
	value, exists := pod.Annotations[drainingCheckpointAnnotation]
	if !exists {
		return drainCheckpoint{}, false, nil
	}

	var checkpoint drainCheckpoint
	if err := json.Unmarshal([]byte(value), &checkpoint); err != nil {
		return drainCheckpoint{}, true, fmt.Errorf("decode persisted checkpoint annotation: %w", err)
	}

	if !checkpoint.valid() {
		return drainCheckpoint{}, true, errors.New("persisted checkpoint annotation is invalid")
	}
	return checkpoint, true, nil
}

func (r *MongoDBReconciler) ensureDrainCheckpoint(ctx context.Context, pod *corev1.Pod, optime mdb.Optime, wallTime time.Time) (drainCheckpoint, error) {
	if checkpoint, exists, err := persistedDrainCheckpoint(pod); err != nil {
		return drainCheckpoint{}, err
	} else if exists {
		return checkpoint, nil
	}

	checkpoint := drainCheckpoint{
		TimestampSeconds:   optime.Timestamp.T,
		TimestampIncrement: optime.Timestamp.I,
		Term:               optime.Term,
		WallTime:           wallTime,
	}
	if !checkpoint.valid() {
		return drainCheckpoint{}, errMajorityCommitCheckpointUnavailable
	}

	value, err := json.Marshal(checkpoint)
	if err != nil {
		return drainCheckpoint{}, fmt.Errorf("encode checkpoint annotation: %w", err)
	}

	before := pod.DeepCopy()
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[drainingCheckpointAnnotation] = string(value)

	if err := r.Patch(ctx, pod, client.MergeFrom(before)); err != nil {
		return drainCheckpoint{}, fmt.Errorf("persist checkpoint annotation on Pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return checkpoint, nil
}

func (c drainCheckpoint) optime() mdb.Optime {
	return mdb.Optime{
		Timestamp: primitive.Timestamp{T: c.TimestampSeconds, I: c.TimestampIncrement},
		Term:      c.Term,
	}
}

func (c drainCheckpoint) valid() bool {
	return c.TimestampSeconds != 0 && !c.WallTime.IsZero()
}

func optimeAtLeast(current, checkpoint mdb.Optime) bool {
	if current.Term != -1 && checkpoint.Term != -1 && current.Term != checkpoint.Term {
		return current.Term > checkpoint.Term
	}
	if current.Timestamp.T != checkpoint.Timestamp.T {
		return current.Timestamp.T > checkpoint.Timestamp.T
	}
	return current.Timestamp.I >= checkpoint.Timestamp.I
}
