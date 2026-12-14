//go:build e2e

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
package e2e

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	controllerconfig "github.com/MrHachi/mongodb-operator/internal/controller/config"
	"github.com/MrHachi/mongodb-operator/internal/controller/resources"
	"github.com/MrHachi/mongodb-operator/test/utils"
)

var _ = Describe("MongoDB Ready phase", func() {
	It("deletes expired PVCs after scaling in", func(ctx SpecContext) {
		kubeClient, mongodb := createReadyCluster(ctx, "ready-expiry", 3, time.Millisecond)
		original := listPVCsWithStatus(mongodb.Namespace, mongodb.Name, resources.PVCStatusInUse)
		Expect(original).To(HaveLen(3))

		phases := watchReadyCluster(ctx, kubeClient, mongodb)
		patchReplicaCount(mongodb.Namespace, mongodb.Name, 1)
		expectProgressingThenReady(ctx, phases)

		Eventually(ctx, func(g Gomega) {
			pods := listReplicaPods(mongodb.Namespace, mongodb.Name)
			g.Expect(pods).To(HaveLen(1))

			survivor := pods[0] + "-data"
			g.Expect(original).To(ContainElement(survivor))

			for _, name := range original {
				err := kubeClient.Get(ctx, client.ObjectKey{Namespace: mongodb.Namespace, Name: name}, &corev1.PersistentVolumeClaim{})
				if name == survivor {
					g.Expect(err).NotTo(HaveOccurred())
				} else {
					g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected PVC %s to be deleted, got %v", name, err)
				}
			}
		}, time.Minute, time.Second).Should(Succeed())
	})

	It("hands an interrupted scale-in to Progressing and returns to Ready", func(ctx SpecContext) {
		fixture := newMongoDBClusterFixture(ctx, "ready-drain")
		kubeClient := newLeadershipTestClient()
		Expect(corev1.AddToScheme(kubeClient.Scheme())).To(Succeed())

		mongodb := &dbv1beta1.MongoDB{}
		Expect(kubeClient.Get(ctx, fixture.key, mongodb)).To(Succeed())

		primary := fixture.primary(ctx)
		for _, name := range fixture.pods {
			if name == primary {
				continue
			}
			pod := &corev1.Pod{}
			Expect(kubeClient.Get(ctx, client.ObjectKey{Namespace: mongodb.Namespace, Name: name}, pod)).To(Succeed())
			before := pod.DeepCopy()
			if pod.Annotations == nil {
				pod.Annotations = make(map[string]string)
			}
			pod.Annotations[resources.DrainingPodAnnotation] = "selected"
			Expect(kubeClient.Patch(ctx, pod, client.MergeFrom(before))).To(Succeed())
			break
		}
		resumeReadyCluster(ctx, kubeClient, mongodb)
	})

	It("hands an interrupted scale-out to Progressing and returns to Ready", func(ctx SpecContext) {
		kubeClient, mongodb := createReadyCluster(ctx, "ready-provision", 1, 24*time.Hour)
		kubeResources := resources.NewKubernetesResources(kubeClient, kubeClient.Scheme(), nil, &controllerconfig.Config{
			ServiceAccountNamespace: namespace,
			ServiceAccountName:      serviceAccountName,
		})
		Expect(kubeResources.EnsurePVC(ctx, mongodb, "b")).To(Succeed())

		pod, err := kubeResources.EnsureReplicaPod(ctx, mongodb, "b")
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.Annotations).To(HaveKeyWithValue(resources.ProvisioningPodAnnotation, "true"))
		resumeReadyCluster(ctx, kubeClient, mongodb)
	})
})

func createReadyCluster(ctx context.Context, name string, replicas int32, retention time.Duration) (client.WithWatch, *dbv1beta1.MongoDB) {
	setupMongoDBTestNamespace(name)
	kubeClient := newLeadershipTestClient()
	Expect(corev1.AddToScheme(kubeClient.Scheme())).To(Succeed())
	mongodb := &dbv1beta1.MongoDB{
		ObjectMeta: metav1.ObjectMeta{Namespace: name, Name: name},
		Spec: dbv1beta1.MongoDBSpec{
			Replicas: replicas,
			Scaling:  dbv1beta1.MongoDBScalingSpec{PVCRetentionPeriod: &metav1.Duration{Duration: retention}},
		},
	}
	Expect(kubeClient.Create(ctx, mongodb)).To(Succeed())
	Expect(utils.WaitForMongoDBStatus(name, name, "Ready", "False", "NotProgressing", 10*time.Minute)).To(Succeed())
	Expect(kubeClient.Get(ctx, client.ObjectKeyFromObject(mongodb), mongodb)).To(Succeed())
	return kubeClient, mongodb
}

func resumeReadyCluster(ctx context.Context, kubeClient client.WithWatch, mongodb *dbv1beta1.MongoDB) {
	Expect(mongodb.Status.Phase).To(Equal(dbv1beta1.PhaseReady))
	phases := watchReadyCluster(ctx, kubeClient, mongodb)
	// Pod changes do not enqueue reconciliation. Update the CR without changing its replica count.
	before := mongodb.DeepCopy()
	mongodb.Spec.Scaling.PVCRetentionPeriod = &metav1.Duration{Duration: 25 * time.Hour}
	Expect(kubeClient.Patch(ctx, mongodb, client.MergeFrom(before))).To(Succeed())
	expectProgressingThenReady(ctx, phases)
}

func watchReadyCluster(ctx context.Context, kubeClient client.WithWatch, mongodb *dbv1beta1.MongoDB) <-chan watch.Event {
	stream, err := kubeClient.Watch(ctx, &dbv1beta1.MongoDBList{}, &client.ListOptions{
		Namespace:     mongodb.Namespace,
		FieldSelector: fields.OneTermEqualSelector("metadata.name", mongodb.Name),
		Raw:           &metav1.ListOptions{ResourceVersion: mongodb.ResourceVersion},
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(stream.Stop)
	return stream.ResultChan()
}

func expectProgressingThenReady(ctx context.Context, events <-chan watch.Event) {
	for _, phase := range []dbv1beta1.MongoDBPhase{dbv1beta1.PhaseProgressing, dbv1beta1.PhaseReady} {
		Eventually(ctx, func(g Gomega) {
			var event watch.Event
			g.Expect(events).To(Receive(&event))
			g.Expect(event.Type).To(Equal(watch.Modified))
			mongodb, ok := event.Object.(*dbv1beta1.MongoDB)
			g.Expect(ok).To(BeTrue())
			g.Expect(mongodb.Status.Phase).To(Equal(phase))
		}, 10*time.Minute, 100*time.Millisecond).Should(Succeed())
	}
}
