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

func setupMongoDBTestNamespace(testNamespace string) {
	By("creating a fresh namespace " + testNamespace)
	cleanup, err := utils.CreateMongoDBTestNamespace(testNamespace)
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	DeferCleanup(func() error {
		By("deleting namespace " + testNamespace)
		return cleanup()
	})
}

func createMongoDBResource(testNamespace, clusterName string) {
	Expect(utils.CreateMongoDBResourceWithReplicas(testNamespace, clusterName, 0)).To(Succeed())
}

func createMongoDBTestResource(testNamespace, clusterName string) {
	setupMongoDBTestNamespace(testNamespace)
	createMongoDBResource(testNamespace, clusterName)
}

type mongoDBClusterFixture struct {
	client   client.Client
	key      client.ObjectKey
	pods     []string
	mongoURI string
}

func newMongoDBClusterFixture(ctx context.Context, clusterName string) mongoDBClusterFixture {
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
	fixture := mongoDBClusterFixture{
		client:   newLeadershipTestClient(),
		key:      client.ObjectKey{Namespace: namespace, Name: clusterName},
		pods:     listReplicaPods(namespace, clusterName),
		mongoURI: uri.String(),
	}
	Expect(fixture.pods).To(HaveLen(3))
	fixture.waitForHealthy(ctx)
	return fixture
}

func (f mongoDBClusterFixture) waitForHealthy(ctx context.Context) {
	f.waitForConditions(ctx, map[string]metav1.ConditionStatus{
		dbv1beta1.ConditionNoQuorum:           metav1.ConditionFalse,
		dbv1beta1.ConditionUnhealthyInstances: metav1.ConditionFalse,
		dbv1beta1.ConditionNoPrimary:          metav1.ConditionFalse,
		dbv1beta1.ConditionDegraded:           metav1.ConditionFalse,
	})
}

func (f mongoDBClusterFixture) waitForConditions(ctx context.Context, expected map[string]metav1.ConditionStatus) {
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

func (f mongoDBClusterFixture) peersOf(pod string) []string {
	var peers []string
	for _, candidate := range f.pods {
		if candidate != pod {
			peers = append(peers, candidate)
		}
	}
	Expect(peers).To(HaveLen(2))
	return peers
}

func (f mongoDBClusterFixture) partition(ctx context.Context, pod string, peers ...string) func(context.Context) error {
	heal, err := utils.PartitionMongoDBPeers(ctx, f.key.Namespace, pod, peers...)
	if heal != nil {
		DeferCleanup(func(ctx SpecContext) error { return heal(ctx) }, NodeTimeout(30*time.Second))
	}
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	return heal
}

func (f mongoDBClusterFixture) primary(ctx context.Context) string {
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

func (f mongoDBClusterFixture) runMongoCommand(ctx context.Context, pod, command string) error {
	script := fmt.Sprintf("const result = admin.runCommand(%s);\n", command) +
		"if (result.ok !== 1) throw new Error(EJSON.stringify(result));"
	if _, err := f.mongoShell(ctx, pod, script); err != nil {
		return fmt.Errorf("run replica set command: %w", err)
	}
	return nil
}

func (f mongoDBClusterFixture) mongoShell(ctx context.Context, pod, script string) (string, error) {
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
