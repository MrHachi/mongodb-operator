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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/MrHachi/mongodb-operator/test/utils"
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
