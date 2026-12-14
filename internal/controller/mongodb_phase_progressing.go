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

	ctrl "sigs.k8s.io/controller-runtime"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/internal/controller/resources"
)

func (r *MongoDBReconciler) reconcileProgressing(ctx context.Context, mongodb *dbv1beta1.MongoDB) (ctrl.Result, error) {
	kubeResources := r.kubernetesResources()
	if err := r.transitionProgressing(ctx, mongodb, dbv1beta1.PhaseProgressing, dbv1beta1.ProgressReasonReconcilingMembers); err != nil {
		return ctrl.Result{}, err
	}

	if err := kubeResources.EnsureInstanceManagerRBAC(ctx, mongodb); err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure instance-manager RBAC: %w", err)
	}

	if err := kubeResources.EnsureInstanceManagerCredentialsSecret(ctx, mongodb); err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure instance-manager credentials: %w", err)
	}

	if err := kubeResources.EnsureHeadlessService(ctx, mongodb); err != nil {
		return ctrl.Result{}, fmt.Errorf("ensure headless service: %w", err)
	}

	pods, err := r.listManagedReplicaPods(ctx, mongodb)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("list managed replica pods: %w", err)
	}

	for i := range pods {
		// TODO: Handle the case where scale-out occurs during scale-in (and vice-versa)
		// If we're in the process of scale-out/in and a scaling event occurs, we'll want to prioritize
		// in-progress Pods as scaling candidates

		// A selected drain always takes precedence over a new count comparison. This
		// lets a later reconcile resume the same target after a controller restart.
		if _, ok := pods[i].Annotations[resources.DrainingPodAnnotation]; ok {
			return r.drainReplicaScaleIn(ctx, mongodb, &pods[i])
		}

		// A provisioning Pod marks an interrupted scale-out operation. Resume its
		// readiness and replica-set join before comparing Pod counts, since its
		// presence may already make observed replicas equal the desired count.
		if _, ok := pods[i].Annotations[resources.ProvisioningPodAnnotation]; ok {
			return r.provisionReplicaScaleOut(ctx, mongodb, &pods[i], pods)
		}
	}

	desired := int(mongodb.Spec.Replicas)
	observed := len(pods)
	switch {
	case desired < observed:
		return r.reconcileScaleIn(ctx, mongodb, pods)
	case desired > observed:
		return r.reconcileScaleOut(ctx, mongodb, pods)
	default:
		if err := r.transitionReady(ctx, mongodb); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}
}
