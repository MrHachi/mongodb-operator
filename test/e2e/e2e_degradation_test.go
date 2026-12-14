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
	"time"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ = Describe("MongoDB degradation reporting", func() {
	It("reports lost quorum and clears the condition when a voter becomes reachable", func(ctx SpecContext) {
		fixture := newMongoDBClusterFixture(ctx, "degradation-quorum")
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
		fixture := newMongoDBClusterFixture(ctx, "degradation-unhealthy")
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
		fixture := newMongoDBClusterFixture(ctx, "degradation-primary")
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
