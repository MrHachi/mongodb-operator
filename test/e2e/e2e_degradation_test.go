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
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"time"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	"github.com/MrHachi/mongodb-operator/test/utils"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("MongoDB degradation reporting", func() {
	It("reports lost quorum and clears the condition when a voter becomes reachable", func(ctx SpecContext) {
		fixture := newDegradationFixture(ctx, "degradation-quorum")
		reporter := waitForMonitoringLeader(ctx, fixture.client, fixture.key, "", 0)
		peers := fixture.peersOf(reporter.pod)

		By("isolating the reporter's local MongoDB instance from the other two voters")
		healFirst := fixture.partition(ctx, reporter.pod, peers[0])
		healSecond := fixture.partition(ctx, reporter.pod, peers[1])
		fixture.waitForConditions(ctx, map[string]metav1.ConditionStatus{
			dbv1beta1.ConditionNoQuorum: metav1.ConditionTrue,
			dbv1beta1.ConditionDegraded: metav1.ConditionTrue,
		})

		By("restoring one vote while the other peer remains unreachable to the reporter")
		Expect(healFirst(ctx)).To(Succeed())
		fixture.waitForConditions(ctx, map[string]metav1.ConditionStatus{
			dbv1beta1.ConditionNoQuorum:           metav1.ConditionFalse,
			dbv1beta1.ConditionUnhealthyInstances: metav1.ConditionTrue,
			dbv1beta1.ConditionDegraded:           metav1.ConditionTrue,
		})

		By("restoring all peer connectivity")
		Expect(healSecond(ctx)).To(Succeed())
		fixture.waitForHealthy(ctx)
	})

	It("reports an unreachable secondary and clears the condition after reconnecting it", func(ctx SpecContext) {
		fixture := newDegradationFixture(ctx, "degradation-unhealthy")
		reporter := waitForMonitoringLeader(ctx, fixture.client, fixture.key, "", 0)
		primary := fixture.primary(ctx)
		var secondary string
		for _, pod := range fixture.pods {
			if pod != primary && pod != reporter.pod {
				secondary = pod
				break
			}
		}
		Expect(secondary).NotTo(BeEmpty())

		By("isolating a secondary while the reporter can still see a voting majority")
		heal := fixture.partition(ctx, secondary, fixture.peersOf(secondary)...)
		fixture.waitForConditions(ctx, map[string]metav1.ConditionStatus{
			dbv1beta1.ConditionUnhealthyInstances: metav1.ConditionTrue,
			dbv1beta1.ConditionNoQuorum:           metav1.ConditionFalse,
			dbv1beta1.ConditionDegraded:           metav1.ConditionTrue,
		})

		By("reconnecting the secondary")
		Expect(heal(ctx)).To(Succeed())
		fixture.waitForHealthy(ctx)
	})

	It("reports a missing primary and clears the condition after a new election", func(ctx SpecContext) {
		fixture := newDegradationFixture(ctx, "degradation-primary")
		primary := fixture.primary(ctx)
		secondaries := fixture.peersOf(primary)
		frozen := make(map[string]bool, len(secondaries))

		By("temporarily preventing elections while leaving all voting members reachable")
		for _, secondary := range secondaries {
			frozen[secondary] = true
			DeferCleanup(func(ctx SpecContext) error {
				if !frozen[secondary] {
					return nil
				}
				return fixture.runMongoCommand(ctx, secondary, "{replSetFreeze: 0}")
			}, NodeTimeout(30*time.Second))
			Expect(fixture.runMongoCommand(ctx, secondary, "{replSetFreeze: 180}")).To(Succeed())
		}
		// The secondaries are frozen, so a normal stepdown would wait for an electable secondary.
		Expect(fixture.runMongoCommand(ctx, primary, "{replSetStepDown: 180, force: true}")).To(Succeed())

		fixture.waitForConditions(ctx, map[string]metav1.ConditionStatus{
			dbv1beta1.ConditionNoPrimary:          metav1.ConditionTrue,
			dbv1beta1.ConditionNoQuorum:           metav1.ConditionFalse,
			dbv1beta1.ConditionUnhealthyInstances: metav1.ConditionFalse,
			dbv1beta1.ConditionDegraded:           metav1.ConditionTrue,
		})

		By("allowing the secondaries to stand for election again")
		for _, secondary := range secondaries {
			Expect(fixture.runMongoCommand(ctx, secondary, "{replSetFreeze: 0}")).To(Succeed())
			frozen[secondary] = false
		}
		fixture.waitForHealthy(ctx)
	})
})

type degradationFixture struct {
	client   client.Client
	key      client.ObjectKey
	pods     []string
	mongoURI string
}

func newDegradationFixture(ctx context.Context, clusterName string) degradationFixture {
	namespace := clusterName + "-e2e"
	setupMongoDBTestNamespace(namespace)
	Expect(utils.CreateMongoDBResourceWithReplicas(namespace, clusterName, 3)).To(Succeed())
	Expect(utils.WaitForMongoDBStatus(
		namespace, clusterName, "Ready", "False", "NotProgressing", 10*time.Minute,
	)).To(Succeed())

	secret := clusterName + "-admin-credentials"
	uri := url.URL{
		Scheme:   "mongodb",
		Host:     "127.0.0.1:27017",
		User:     url.UserPassword(secretValue(namespace, secret, "username"), secretValue(namespace, secret, "password")),
		RawQuery: "authSource=admin&directConnection=true",
	}
	fixture := degradationFixture{
		client:   newLeadershipTestClient(),
		key:      client.ObjectKey{Namespace: namespace, Name: clusterName},
		pods:     listReplicaPods(namespace, clusterName),
		mongoURI: uri.String(),
	}
	Expect(fixture.pods).To(HaveLen(3))
	fixture.waitForHealthy(ctx)
	return fixture
}

func (f degradationFixture) waitForHealthy(ctx context.Context) {
	f.waitForConditions(ctx, map[string]metav1.ConditionStatus{
		dbv1beta1.ConditionNoQuorum:           metav1.ConditionFalse,
		dbv1beta1.ConditionUnhealthyInstances: metav1.ConditionFalse,
		dbv1beta1.ConditionNoPrimary:          metav1.ConditionFalse,
		dbv1beta1.ConditionDegraded:           metav1.ConditionFalse,
	})
}

func (f degradationFixture) waitForConditions(ctx context.Context, expected map[string]metav1.ConditionStatus) {
	EventuallyWithOffset(1, ctx, func(g Gomega) {
		mongodb := &dbv1beta1.MongoDB{}
		g.Expect(f.client.Get(ctx, f.key, mongodb)).To(Succeed())
		for kind, status := range expected {
			condition := apiMeta.FindStatusCondition(mongodb.Status.Conditions, kind)
			g.Expect(condition).NotTo(BeNil(), "condition %s is missing", kind)
			g.Expect(condition.Status).To(Equal(status), "%s: %s (%s)", kind, condition.Reason, condition.Message)
		}
	}, 2*time.Minute, time.Second).Should(Succeed())
}

func (f degradationFixture) peersOf(pod string) []string {
	var peers []string
	for _, candidate := range f.pods {
		if candidate != pod {
			peers = append(peers, candidate)
		}
	}
	Expect(peers).To(HaveLen(2))
	return peers
}

func (f degradationFixture) partition(ctx context.Context, pod string, peers ...string) func(context.Context) error {
	heal, err := utils.PartitionMongoDBPeers(ctx, f.key.Namespace, pod, peers...)
	if heal != nil {
		DeferCleanup(func(ctx SpecContext) error { return heal(ctx) }, NodeTimeout(30*time.Second))
	}
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	return heal
}

func (f degradationFixture) primary(ctx context.Context) string {
	var primary string
	Eventually(ctx, func(g Gomega) {
		for _, pod := range f.pods {
			output, err := f.mongoShell(ctx, pod, "print(admin.hello().isWritablePrimary);")
			g.Expect(err).NotTo(HaveOccurred(), "inspect MongoDB on %s", pod)
			isPrimary, err := strconv.ParseBool(strings.TrimSpace(output))
			g.Expect(err).NotTo(HaveOccurred(), "parse primary status from %s", pod)
			if isPrimary {
				primary = pod
				break
			}
		}
		g.Expect(primary).NotTo(BeEmpty())
	}, time.Minute, time.Second).Should(Succeed())
	return primary
}

func (f degradationFixture) runMongoCommand(ctx context.Context, pod, command string) error {
	script := fmt.Sprintf("const result = admin.runCommand(%s);\n", command) +
		"if (result.ok !== 1) throw new Error(EJSON.stringify(result));"
	if _, err := f.mongoShell(ctx, pod, script); err != nil {
		return fmt.Errorf("run replica set command: %w", err)
	}
	return nil
}

func (f degradationFixture) mongoShell(ctx context.Context, pod, script string) (string, error) {
	uri, err := json.Marshal(f.mongoURI)
	if err != nil {
		return "", fmt.Errorf("encode MongoDB connection URI: %w", err)
	}
	commandCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(commandCtx, "kubectl", "exec", "-i", "-n", f.key.Namespace, pod,
		"-c", "mongodb", "--", "mongosh", "--quiet", "--nodb", "--file", "/dev/stdin")
	cmd.Stdin = strings.NewReader(fmt.Sprintf("const admin = new Mongo(%s).getDB('admin');\n%s\n", uri, script))
	output, err := utils.Run(cmd)
	if err != nil {
		return "", fmt.Errorf("run MongoDB command on %s: %w", pod, err)
	}
	return output, nil
}
