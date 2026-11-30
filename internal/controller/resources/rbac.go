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

package resources

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
)

func instanceManagerRBACName(mongodb *dbv1beta1.MongoDB, sfx ...string) string {
	var suffix string
	if len(sfx) > 0 {
		suffix = "/" + sfx[0]
	}

	sum := sha256.Sum256([]byte(mongodb.Namespace + "/" + mongodb.Name + suffix))
	return "mongodb-instance-manager-" + hex.EncodeToString(sum[:12])
}

func (e *KubernetesResources) EnsureInstanceManagerRBAC(ctx context.Context, mongodb *dbv1beta1.MongoDB) error {
	if e.kubeClient == nil {
		return fmt.Errorf("kubernetes client is not configured")
	}
	if e.config == nil ||
		e.config.InstanceManagerAuthRoleName == "" ||
		e.config.InstanceManagerLeaseRoleName == "" ||
		e.config.InstanceManagerMonitoringRoleName == "" {
		return fmt.Errorf("instance-manager ClusterRole names must be configured")
	}

	account := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      instanceManagerRBACName(mongodb),
			Namespace: mongodb.Namespace,
			Labels:    Labels(mongodb),
		},
	}
	if err := ctrl.SetControllerReference(mongodb, account, e.scheme); err != nil {
		return fmt.Errorf("set owner reference on instance-manager ServiceAccount: %w", err)
	}
	if err := ensureResource(ctx, e.client, account, func(existing, desired *corev1.ServiceAccount) error {
		return e.reconcileOwnedMetadata(existing, desired)
	}); err != nil {
		return fmt.Errorf("ensure instance-manager ServiceAccount: %w", err)
	}

	for _, roleName := range []string{
		e.config.InstanceManagerLeaseRoleName,
		e.config.InstanceManagerMonitoringRoleName,
	} {
		roleBinding := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      instanceManagerRBACName(mongodb, roleName),
				Namespace: mongodb.Namespace,
				Labels:    Labels(mongodb),
			},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: roleName},
			Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: account.Name, Namespace: account.Namespace}},
		}
		if err := ctrl.SetControllerReference(mongodb, roleBinding, e.scheme); err != nil {
			return fmt.Errorf("set owner reference on instance-manager RoleBinding: %w", err)
		}
		if err := ensureResource(ctx, e.client, roleBinding, func(existing, desired *rbacv1.RoleBinding) error {
			if existing.RoleRef != desired.RoleRef {
				return fmt.Errorf("instance-manager RoleBinding %q references unexpected role %q", account.Name, existing.RoleRef.Name)
			}
			existing.Subjects = desired.Subjects
			return e.reconcileOwnedMetadata(existing, desired)
		}); err != nil {
			return fmt.Errorf("ensure instance-manager RoleBinding: %w", err)
		}
	}

	bindings := e.kubeClient.RbacV1().ClusterRoleBindings()
	desired := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:   account.Name,
			Labels: Labels(mongodb),
		},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: e.config.InstanceManagerAuthRoleName},
		Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: account.Name, Namespace: account.Namespace}},
	}
	existing, err := bindings.Get(ctx, account.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if _, err := bindings.Create(ctx, desired, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create instance-manager ClusterRoleBinding: %w", err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("get instance-manager ClusterRoleBinding: %w", err)
	}
	if existing.RoleRef != desired.RoleRef {
		return fmt.Errorf("instance-manager ClusterRoleBinding %q references unexpected role %q", account.Name, existing.RoleRef.Name)
	}
	if !equality.Semantic.DeepEqual(existing.Subjects, desired.Subjects) {
		existing.Subjects = desired.Subjects
		if _, err := bindings.Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("update instance-manager ClusterRoleBinding subjects: %w", err)
		}
	}
	return nil
}

// DeleteInstanceManagerRBAC removes the cluster-scoped binding. Kubernetes
// garbage-collects the namespaced ServiceAccount and RoleBinding through
// their MongoDB owner references.
func (e *KubernetesResources) DeleteInstanceManagerRBAC(ctx context.Context, mongodb *dbv1beta1.MongoDB) error {
	if e.kubeClient == nil {
		return fmt.Errorf("kubernetes client is not configured")
	}
	if err := e.kubeClient.RbacV1().ClusterRoleBindings().Delete(ctx, instanceManagerRBACName(mongodb), metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete instance-manager ClusterRoleBinding: %w", err)
	}
	return nil
}
