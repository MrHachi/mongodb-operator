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
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/internal/controller/resources"
)

func (r *MongoDBReconciler) reconcileReady(ctx context.Context, mongodb *dbv1beta1.MongoDB) (ctrl.Result, error) {
	pods, err := r.listManagedReplicaPods(ctx, mongodb)
	if err != nil {
		return ctrl.Result{}, err
	}

	if len(pods) != int(mongodb.Spec.Replicas) {
		return r.reconcileProgressing(ctx, mongodb)
	}

	for i := range pods {
		if _, ok := pods[i].Annotations[resources.DrainingPodAnnotation]; ok {
			return r.reconcileProgressing(ctx, mongodb)
		}
		if _, ok := pods[i].Annotations[resources.ProvisioningPodAnnotation]; ok {
			return r.reconcileProgressing(ctx, mongodb)
		}
	}

	if err := r.transitionReady(ctx, mongodb); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.cleanupJettisonedPVCs(ctx, mongodb); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: time.Hour}, nil
}

func (r *MongoDBReconciler) cleanupJettisonedPVCs(ctx context.Context, mongodb *dbv1beta1.MongoDB) error {
	retentionPeriod := 24 * time.Hour
	if mongodb.Spec.Scaling.PVCRetentionPeriod != nil {
		retentionPeriod = mongodb.Spec.Scaling.PVCRetentionPeriod.Duration
	}
	cutoff := time.Now().Add(-retentionPeriod)
	log := logf.FromContext(ctx)

	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs,
		client.InNamespace(mongodb.Namespace),
		client.MatchingLabels(resources.Labels(mongodb)),
	); err != nil {
		return fmt.Errorf("list managed PVCs for cleanup: %w", err)
	}

	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		if pvc.Labels[resources.PVCStatusLabel] != resources.PVCStatusJettisoned || pvc.Labels["db.mrhachi.dev/role"] != "replica" {
			continue
		}

		jettisonedAt, ok := pvc.Annotations[resources.PVCJettisonedAtAnnotation]
		if !ok {
			log.Info("Could not expire jettisoned PVC without jettisoned-at timestamp", "pvc", pvc.Name)
			continue
		}

		jettisonedTime, err := time.Parse(time.RFC3339Nano, jettisonedAt)
		if err != nil {
			log.Info("Could not parse jettisoned PVC timestamp", "pvc", pvc.Name, "timestamp", jettisonedAt, "error", err)
			continue
		}

		if jettisonedTime.After(cutoff) {
			continue
		}

		if err := r.Delete(ctx, pvc, client.Preconditions{UID: &pvc.UID}); err != nil {
			return fmt.Errorf("delete expired jettisoned PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
		}
		log.Info("Deleted expired jettisoned PVC", "name", pvc.Name, "namespace", pvc.Namespace)
	}
	return nil
}
