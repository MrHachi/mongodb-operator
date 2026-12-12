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
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/test/utils"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("Instance-manager leadership", func() {
	It("rejects a monitoring status update with a stale resourceVersion", func(ctx SpecContext) {
		const testNamespace = "imgr-leadership-s1-e2e"
		const clusterName = "imgr-leadership-s1"
		const podName = clusterName + "-r-a"

		setupMongoDBTestNamespace(testNamespace)
		Expect(utils.CreateMongoDBResourceWithReplicas(testNamespace, clusterName, 1)).To(Succeed())
		Expect(utils.WaitForMongoDBStatus(
			testNamespace, clusterName, "Ready", "False", "NotProgressing", 10*time.Minute,
		)).To(Succeed())

		By("enabling DEBUG in a test image of the instance manager")
		Expect(utils.EnableInstanceManagerDebugLogs(ctx, testNamespace, podName, instanceManagerImage)).To(Succeed())

		scheme := runtime.NewScheme()
		Expect(dbv1beta1.AddToScheme(scheme)).To(Succeed())
		config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{},
		).ClientConfig()
		Expect(err).NotTo(HaveOccurred())
		kubeClient, err := client.New(config, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())

		key := client.ObjectKey{Namespace: testNamespace, Name: clusterName}
		By("waiting for the debug-enabled instance manager to become leader")
		Eventually(ctx, func(g Gomega) {
			logs, err := leadershipWriteLogs(ctx, testNamespace, podName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(logs).To(ContainElement(HaveField("Message", "Became leader")))
		}, 2*time.Minute, time.Second).Should(Succeed())

		By("delaying outbound Kubernetes API packets from the replica Pod by one second")
		cleanup, err := utils.DelayPodAPITraffic(ctx, testNamespace, podName)
		if cleanup != nil {
			DeferCleanup(func(ctx SpecContext) error {
				return cleanup(ctx)
			}, NodeTimeout(15*time.Second))
		}
		Expect(err).NotTo(HaveOccurred())

		By("committing a competing condition update after the reporter reads the CR")
		Eventually(ctx, func(g Gomega) {
			mongodb := &dbv1beta1.MongoDB{}
			g.Expect(kubeClient.Get(ctx, key, mongodb)).To(Succeed())

			quorum := apiMeta.FindStatusCondition(mongodb.Status.Conditions, dbv1beta1.ConditionNoQuorum)
			g.Expect(quorum).NotTo(BeNil())

			// A modified message gives the healthy reporter a status update to attempt.
			quorum.Message = fmt.Sprintf("S1 fixture waiting for the reporter to refresh version %s.", mongodb.ResourceVersion)
			g.Expect(kubeClient.Status().Update(ctx, mongodb)).To(Succeed())
			version := mongodb.ResourceVersion
			epoch := mongodb.Status.Monitoring.Epoch

			var attempt leadershipWriteLog
			g.Eventually(ctx, func() (leadershipWriteLog, error) {
				logs, err := leadershipWriteLogs(ctx, testNamespace, podName)
				for _, entry := range logs {
					if entry.Message == "Updating MongoDB monitoring status" &&
						entry.ResourceVersion == version && entry.Epoch == epoch {
						attempt = entry
						break
					}
				}
				return attempt, err
			}, 12*time.Second, 100*time.Millisecond).Should(HaveField("Identity", Not(BeEmpty())))

			// Using the same version ensures this update wins the race against the
			// reporter or fails and lets Eventually try again with a fresh version.
			quorum = apiMeta.FindStatusCondition(mongodb.Status.Conditions, dbv1beta1.ConditionNoQuorum)
			g.Expect(quorum).NotTo(BeNil())
			quorum.Message = "S1 competing update committed."
			g.Expect(kubeClient.Status().Update(ctx, mongodb)).To(Succeed())
			g.Expect(mongodb.ResourceVersion).NotTo(Equal(version))

			g.Eventually(ctx, func() ([]leadershipWriteLog, error) {
				return leadershipWriteLogs(ctx, testNamespace, podName)
			}, 6*time.Second, 200*time.Millisecond).Should(ContainElement(And(
				HaveField("Message", "MongoDB monitoring status update conflicted"),
				HaveField("Identity", attempt.Identity),
				HaveField("Epoch", attempt.Epoch),
				HaveField("ResourceVersion", attempt.ResourceVersion),
			)))
		}, 3*time.Minute, 200*time.Millisecond).Should(Succeed())
	})

	It("elects a reporter and preserves epoch ordering during handoff", func(ctx SpecContext) {
		const namespace = "imgr-leadership-handoff-e2e"
		const clusterName = "imgr-leadership-handoff"
		key := client.ObjectKey{Namespace: namespace, Name: clusterName}

		setupMongoDBTestNamespace(namespace)
		Expect(utils.CreateMongoDBResourceWithReplicas(namespace, clusterName, 3)).To(Succeed())
		Expect(utils.WaitForMongoDBStatus(
			namespace, clusterName, "Ready", "False", "NotProgressing", 10*time.Minute,
		)).To(Succeed())

		By("enabling DEBUG level logging on all three reporter candidates")
		for _, suffix := range []string{"a", "b", "c"} {
			Expect(utils.EnableInstanceManagerDebugLogs(
				ctx, namespace, clusterName+"-r-"+suffix, instanceManagerImage,
			)).To(Succeed())
		}

		kubeClient := newLeadershipTestClient()

		By("observing the namespaced Lease, its elected reporter, and a committed monitoring write")
		first := waitForMonitoringLeader(ctx, kubeClient, key, "", 0)
		initialRemoval := removeQuorumCondition(ctx, kubeClient, key, first.epoch)
		events, err := kubeClient.Watch(ctx, &dbv1beta1.MongoDBList{}, &client.ListOptions{
			Namespace:     namespace,
			FieldSelector: fields.OneTermEqualSelector("metadata.name", clusterName),
			Raw:           &metav1.ListOptions{ResourceVersion: initialRemoval.ResourceVersion},
		})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(events.Stop)

		lastEpoch := initialRemoval.Status.Monitoring.Epoch
		initialWrite := waitForWatchedMongoDB(ctx, events, &lastEpoch, func(mongodb *dbv1beta1.MongoDB) bool {
			return mongodb.Status.Monitoring.Epoch == first.epoch && hasQuorumCondition(mongodb)
		})
		expectMonitoringWrite(ctx, namespace, first, initialWrite)

		By("deleting the elected reporter Pod and waiting for a different reporter at a higher epoch")
		_, err = utils.Run(exec.CommandContext(ctx, "kubectl", "delete", "pod", first.pod, "-n", namespace,
			"--wait=false"))
		Expect(err).NotTo(HaveOccurred())
		successor := waitForMonitoringLeader(ctx, kubeClient, key, first.identity, first.epoch)

		By("requiring the successor to restore a removed condition at its own epoch")
		removal := removeQuorumCondition(ctx, kubeClient, key, successor.epoch)
		waitForWatchedMongoDB(ctx, events, &lastEpoch, func(mongodb *dbv1beta1.MongoDB) bool {
			return mongodb.ResourceVersion == removal.ResourceVersion
		})
		restored := waitForWatchedMongoDB(ctx, events, &lastEpoch, func(mongodb *dbv1beta1.MongoDB) bool {
			return hasQuorumCondition(mongodb)
		})
		Expect(restored.Status.Monitoring.Epoch).To(Equal(successor.epoch))
		expectMonitoringWrite(ctx, namespace, successor, restored)
	})

	It("fences a stale reporter and releases its Lease", func(ctx SpecContext) {
		const namespace = "imgr-leadership-fence-e2e"
		const clusterName = "imgr-leadership-fence"
		key := client.ObjectKey{Namespace: namespace, Name: clusterName}
		leaseKey := client.ObjectKey{Namespace: namespace, Name: clusterName + "-instance-manager"}

		setupMongoDBTestNamespace(namespace)
		Expect(utils.CreateMongoDBResourceWithReplicas(namespace, clusterName, 1)).To(Succeed())
		Expect(utils.WaitForMongoDBStatus(
			namespace, clusterName, "Ready", "False", "NotProgressing", 10*time.Minute,
		)).To(Succeed())

		kubeClient := newLeadershipTestClient()
		reporter := waitForMonitoringLeader(ctx, kubeClient, key, "", 0)

		By("advancing the CR epoch and removing a condition while the reporter still holds the Lease")
		// Keep this single candidate fenced throughout the test, including any reacquisition attempts.
		fencedEpoch := reporter.epoch + 100
		Eventually(ctx, func(g Gomega) {
			lease := &coordinationv1.Lease{}
			g.Expect(kubeClient.Get(ctx, leaseKey, lease)).To(Succeed())
			g.Expect(lease.Spec.HolderIdentity).To(HaveValue(Equal(reporter.identity)))

			mongodb := &dbv1beta1.MongoDB{}
			g.Expect(kubeClient.Get(ctx, key, mongodb)).To(Succeed())
			g.Expect(mongodb.Status.Monitoring.Epoch).To(Equal(reporter.epoch))

			g.Expect(apiMeta.RemoveStatusCondition(&mongodb.Status.Conditions, dbv1beta1.ConditionNoQuorum)).To(BeTrue())

			mongodb.Status.Monitoring.Epoch = fencedEpoch
			g.Expect(kubeClient.Status().Update(ctx, mongodb)).To(Succeed())
		}, 30*time.Second, time.Second).Should(Succeed())

		By("observing the stale-epoch warning from that reporter")
		epochMismatch := fmt.Sprintf("monitoring epoch %d differs from MongoDB status epoch %d", reporter.epoch, fencedEpoch)
		Eventually(ctx, func() ([]leadershipWriteLog, error) {
			return leadershipWriteLogs(ctx, namespace, reporter.pod)
		}, time.Minute, time.Second).Should(ContainElement(And(
			HaveField("Level", "WARN"),
			HaveField("Message", "Monitoring stopped"),
			HaveField("Identity", reporter.identity),
			HaveField("Epoch", reporter.epoch),
			HaveField("Error", ContainSubstring(epochMismatch)),
			HaveField("Error", ContainSubstring("stale leadership epoch")),
		)))

		By("observing the Lease release and checking that the missing condition stays absent")
		Eventually(ctx, func(g Gomega) {
			lease := &coordinationv1.Lease{}
			g.Expect(kubeClient.Get(ctx, leaseKey, lease)).To(Succeed())
			g.Expect(lease.Spec.HolderIdentity).NotTo(HaveValue(Equal(reporter.identity)))
		}, time.Minute, time.Second).Should(Succeed())

		Consistently(ctx, func(g Gomega) {
			mongodb := &dbv1beta1.MongoDB{}
			g.Expect(kubeClient.Get(ctx, key, mongodb)).To(Succeed())
			g.Expect(mongodb.Status.Monitoring.Epoch).To(Equal(fencedEpoch))
			g.Expect(hasQuorumCondition(mongodb)).To(BeFalse(), "the fenced reporter restored NoQuorum")
		}, 10*time.Second, time.Second).Should(Succeed())
	})
})

func newLeadershipTestClient() client.WithWatch {
	scheme := runtime.NewScheme()
	Expect(dbv1beta1.AddToScheme(scheme)).To(Succeed())
	Expect(coordinationv1.AddToScheme(scheme)).To(Succeed())
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{},
	).ClientConfig()
	Expect(err).NotTo(HaveOccurred())
	kubeClient, err := client.NewWithWatch(config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())
	return kubeClient
}

type monitoringLeader struct {
	pod      string
	identity string
	epoch    int32
}

func waitForMonitoringLeader(
	ctx context.Context, kubeClient client.Client, key client.ObjectKey, previousIdentity string, previousEpoch int32,
) monitoringLeader {
	var leader monitoringLeader
	Eventually(ctx, func(g Gomega) {
		leaseKey := client.ObjectKey{Namespace: key.Namespace, Name: key.Name + "-instance-manager"}
		lease := &coordinationv1.Lease{}
		g.Expect(kubeClient.Get(ctx, leaseKey, lease)).To(Succeed())
		g.Expect(lease.Spec.HolderIdentity).NotTo(BeNil())
		identity := *lease.Spec.HolderIdentity
		g.Expect(identity).NotTo(BeEmpty())
		g.Expect(identity).NotTo(Equal(previousIdentity))
		g.Expect(lease.Spec.LeaseTransitions).NotTo(BeNil())

		mongodb := &dbv1beta1.MongoDB{}
		g.Expect(kubeClient.Get(ctx, key, mongodb)).To(Succeed())
		epoch := mongodb.Status.Monitoring.Epoch
		g.Expect(epoch).To(BeNumerically(">", previousEpoch))
		g.Expect(epoch).To(Equal(*lease.Spec.LeaseTransitions + 1))
		g.Expect(hasQuorumCondition(mongodb)).To(BeTrue())

		pod, _, found := strings.Cut(identity, ".")
		g.Expect(found).To(BeTrue(), "expected the Lease holder to be a member hostname")
		logs, err := leadershipWriteLogs(ctx, key.Namespace, pod)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(logs).To(ContainElement(leadershipWriteLog{Level: "INFO", Message: "Became leader", Identity: identity}))
		leader = monitoringLeader{pod: pod, identity: identity, epoch: epoch}
	}, 3*time.Minute, time.Second).Should(Succeed())
	return leader
}

func removeQuorumCondition(
	ctx context.Context, kubeClient client.Client, key client.ObjectKey, epoch int32,
) *dbv1beta1.MongoDB {
	var updated *dbv1beta1.MongoDB
	Eventually(ctx, func(g Gomega) {
		mongodb := &dbv1beta1.MongoDB{}
		g.Expect(kubeClient.Get(ctx, key, mongodb)).To(Succeed())
		g.Expect(mongodb.Status.Monitoring.Epoch).To(Equal(epoch))
		g.Expect(apiMeta.RemoveStatusCondition(&mongodb.Status.Conditions, dbv1beta1.ConditionNoQuorum)).To(BeTrue())
		g.Expect(kubeClient.Status().Update(ctx, mongodb)).To(Succeed())
		updated = mongodb
	}, 30*time.Second, time.Second).Should(Succeed())
	return updated
}

func hasQuorumCondition(mongodb *dbv1beta1.MongoDB) bool {
	return apiMeta.FindStatusCondition(mongodb.Status.Conditions, dbv1beta1.ConditionNoQuorum) != nil
}

// Keep consuming the same watch across the handoff so intermediate epochs are checked.
func waitForWatchedMongoDB(
	ctx context.Context, events watch.Interface, lastEpoch *int32, match func(*dbv1beta1.MongoDB) bool,
) *dbv1beta1.MongoDB {
	waitCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		select {
		case <-waitCtx.Done():
			Fail(fmt.Sprintf("timed out waiting for MongoDB watch event at or after epoch %d", *lastEpoch))
			return nil
		case event, open := <-events.ResultChan():
			Expect(open).To(BeTrue(), "MongoDB watch closed before the expected status update")
			Expect(event.Type).To(Equal(watch.Modified), "unexpected MongoDB watch event: %#v", event.Object)
			mongodb, ok := event.Object.(*dbv1beta1.MongoDB)
			Expect(ok).To(BeTrue(), "unexpected MongoDB watch object %T", event.Object)
			epoch := mongodb.Status.Monitoring.Epoch
			Expect(epoch).To(BeNumerically(">=", *lastEpoch), "epoch decreased at version %s", mongodb.ResourceVersion)
			*lastEpoch = epoch
			if match(mongodb) {
				return mongodb
			}
		}
	}
}

func expectMonitoringWrite(ctx context.Context, namespace string, leader monitoringLeader, mongodb *dbv1beta1.MongoDB) {
	Eventually(ctx, func() ([]leadershipWriteLog, error) {
		return leadershipWriteLogs(ctx, namespace, leader.pod)
	}, 30*time.Second, time.Second).Should(ContainElement(leadershipWriteLog{
		Level: "DEBUG", Message: "Updated MongoDB monitoring status", Identity: leader.identity,
		Epoch: leader.epoch, ResourceVersion: mongodb.ResourceVersion,
	}))
}

type leadershipWriteLog struct {
	Level           string `json:"level"`
	Message         string `json:"msg"`
	Identity        string `json:"identity"`
	Epoch           int32  `json:"epoch"`
	ResourceVersion string `json:"resource_version"`
	Error           string `json:"error"`
}

func leadershipWriteLogs(ctx context.Context, namespace, pod string) ([]leadershipWriteLog, error) {
	output, err := utils.Run(exec.CommandContext(ctx, "kubectl", "logs", "-n", namespace, pod,
		"-c", "instance-manager", "--tail=100"))
	if err != nil {
		return nil, err
	}
	var logs []leadershipWriteLog
	for line := range strings.SplitSeq(output, "\n") {
		var entry leadershipWriteLog
		if json.Unmarshal([]byte(line), &entry) == nil {
			logs = append(logs, entry)
		}
	}
	return logs, nil
}
