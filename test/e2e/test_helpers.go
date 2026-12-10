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
	"os/exec"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/MrHachi/mongodb-operator/test/utils"
)

func createMongoDBTestNamespace(testNamespace string) {
	By("removing any leftover namespace " + testNamespace)
	cmd := exec.Command("kubectl", "delete", "namespace", testNamespace,
		"--ignore-not-found=true", "--wait=true", "--timeout=2m")
	_, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred())

	By("creating namespace " + testNamespace)
	cmd = exec.Command("kubectl", "create", "namespace", testNamespace)
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() {
		By("deleting namespace " + testNamespace)
		cmd := exec.Command("kubectl", "delete", "namespace", testNamespace,
			"--wait=true", "--timeout=2m")
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())
	})
}

func createMongoDBResource(testNamespace, clusterName string) {
	Expect(utils.CreateMongoDBResourceWithReplicas(testNamespace, clusterName, 0)).To(Succeed())
}

func createMongoDBTestResource(testNamespace, clusterName string) {
	createMongoDBTestNamespace(testNamespace)
	createMongoDBResource(testNamespace, clusterName)
}
