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

package utils

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"text/template"
	"time"

	. "github.com/onsi/ginkgo/v2" // nolint:revive,staticcheck
	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	certmanagerVersion = "v1.21.0"
	certmanagerURLTmpl = "https://github.com/cert-manager/cert-manager/releases/download/%s/cert-manager.yaml"

	defaultKindBinary  = "kind"
	defaultKindCluster = "kind"
)

func warnError(err error) {
	_, _ = fmt.Fprintf(GinkgoWriter, "warning: %v\n", err)
}

// Run executes the provided command within this context
func Run(cmd *exec.Cmd) (string, error) {
	dir, _ := GetProjectDir()
	cmd.Dir = dir

	if err := os.Chdir(cmd.Dir); err != nil {
		_, _ = fmt.Fprintf(GinkgoWriter, "chdir dir: %q\n", err)
	}

	cmd.Env = append(os.Environ(), "GO111MODULE=on")
	command := strings.Join(cmd.Args, " ")
	output, err := cmd.CombinedOutput()
	if err != nil {
		return string(output), fmt.Errorf("%q failed with error %q: %w", command, string(output), err)
	}

	return string(output), nil
}

// UninstallCertManager uninstalls the cert manager
func UninstallCertManager() {
	url := fmt.Sprintf(certmanagerURLTmpl, certmanagerVersion)
	cmd := exec.Command("kubectl", "delete", "-f", url)
	if _, err := Run(cmd); err != nil {
		warnError(err)
	}

	// Delete leftover leases in kube-system (not cleaned by default)
	kubeSystemLeases := []string{
		"cert-manager-cainjector-leader-election",
		"cert-manager-controller",
	}
	for _, lease := range kubeSystemLeases {
		cmd = exec.Command("kubectl", "delete", "lease", lease,
			"-n", "kube-system", "--ignore-not-found", "--force", "--grace-period=0")
		if _, err := Run(cmd); err != nil {
			warnError(err)
		}
	}
}

// InstallCertManager installs the cert manager bundle.
func InstallCertManager() error {
	url := fmt.Sprintf(certmanagerURLTmpl, certmanagerVersion)
	cmd := exec.Command("kubectl", "apply", "-f", url)
	if _, err := Run(cmd); err != nil {
		return err
	}
	// Wait for cert-manager-webhook to be ready, which can take time if cert-manager
	// was re-installed after uninstalling on a cluster.
	cmd = exec.Command("kubectl", "wait", "deployment.apps/cert-manager-webhook",
		"--for", "condition=Available",
		"--namespace", "cert-manager",
		"--timeout", "5m",
	)

	_, err := Run(cmd)
	return err
}

// IsCertManagerCRDsInstalled checks if any Cert Manager CRDs are installed
// by verifying the existence of key CRDs related to Cert Manager.
func IsCertManagerCRDsInstalled() bool {
	// List of common Cert Manager CRDs
	certManagerCRDs := []string{
		"certificates.cert-manager.io",
		"issuers.cert-manager.io",
		"clusterissuers.cert-manager.io",
		"certificaterequests.cert-manager.io",
		"orders.acme.cert-manager.io",
		"challenges.acme.cert-manager.io",
	}

	// Execute the kubectl command to get all CRDs
	cmd := exec.Command("kubectl", "get", "crds")
	output, err := Run(cmd)
	if err != nil {
		return false
	}

	// Check if any of the Cert Manager CRDs are present
	crdList := GetNonEmptyLines(output)
	for _, crd := range certManagerCRDs {
		for _, line := range crdList {
			if strings.Contains(line, crd) {
				return true
			}
		}
	}

	return false
}

// LoadImageToKindClusterWithName loads a local docker image to the kind cluster
func LoadImageToKindClusterWithName(name string) error {
	cluster := defaultKindCluster
	if v, ok := os.LookupEnv("KIND_CLUSTER"); ok {
		cluster = v
	}
	kindOptions := []string{"load", "docker-image", name, "--name", cluster}
	kindBinary := defaultKindBinary
	if v, ok := os.LookupEnv("KIND"); ok {
		kindBinary = v
	}
	cmd := exec.Command(kindBinary, kindOptions...)
	_, err := Run(cmd)
	return err
}

// CreateMongoDBTestNamespace replaces any leftover namespace and returns its cleanup.
func CreateMongoDBTestNamespace(namespace string) (func() error, error) {
	cmd := exec.Command("kubectl", "delete", "namespace", namespace,
		"--ignore-not-found=true", "--wait=true", "--timeout=2m")
	if _, err := Run(cmd); err != nil {
		return nil, fmt.Errorf("delete leftover namespace %s: %w", namespace, err)
	}

	if _, err := Run(exec.Command("kubectl", "create", "namespace", namespace)); err != nil {
		return nil, fmt.Errorf("create test namespace %s: %w", namespace, err)
	}

	return func() error {
		cmd := exec.Command("kubectl", "delete", "namespace", namespace, "--wait=true", "--timeout=2m")
		if _, err := Run(cmd); err != nil {
			return fmt.Errorf("delete test namespace %s: %w", namespace, err)
		}
		return nil
	}, nil
}

// CreateMongoDBResourceWithReplicas applies the MongoDB fixture for the requested replica count.
func CreateMongoDBResourceWithReplicas(testNamespace, clusterName string, replicas int32) error {
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		return errors.New("locate MongoDB fixture source file")
	}
	manifestPath := filepath.Join(filepath.Dir(sourceFile), "..", "data", "mongodb-initializing.yaml")
	manifestTemplate, err := template.ParseFiles(manifestPath)
	if err != nil {
		return fmt.Errorf("parse MongoDB fixture: %w", err)
	}

	var manifest bytes.Buffer
	if err := manifestTemplate.Execute(&manifest, struct {
		Name, Namespace string
		Replicas        int32
	}{clusterName, testNamespace, replicas}); err != nil {
		return fmt.Errorf("render MongoDB fixture: %w", err)
	}

	cmd := exec.Command("kubectl", "apply", "-f", "-")
	cmd.Stdin = &manifest
	if _, err := Run(cmd); err != nil {
		return fmt.Errorf("apply MongoDB fixture %s/%s: %w", testNamespace, clusterName, err)
	}
	return nil
}

// WaitForMongoDBStatus waits for the phase and Progressing condition to match.
func WaitForMongoDBStatus(testNamespace, clusterName, phase, progressingStatus, progressingReason string,
	timeout time.Duration,
) error {
	expected := strings.Join([]string{phase, progressingStatus, progressingReason}, "/")
	var lastStatus string
	var lastReadErr error
	readStatus := func(ctx context.Context) (bool, error) {
		const statusPath = `jsonpath={.status.phase}{"/"}{.status.conditions[?(@.type=='Progressing')].status}` +
			`{"/"}{.status.conditions[?(@.type=='Progressing')].reason}`
		lastStatus, lastReadErr = Run(exec.CommandContext(ctx, "kubectl", "get", "mongodb", clusterName,
			"-n", testNamespace, "-o", statusPath))
		return lastReadErr == nil && lastStatus == expected, nil
	}
	err := wait.PollUntilContextTimeout(context.Background(), time.Second, timeout, true, readStatus)
	if err != nil {
		return fmt.Errorf("wait for MongoDB %s/%s status %q (last output %q): %w",
			testNamespace, clusterName, expected, lastStatus, errors.Join(err, lastReadErr))
	}
	return nil
}

func kindPodNetworkNamespace(ctx context.Context, namespace, pod string) (nodeName, sandboxPID string, err error) {
	node, err := Run(exec.CommandContext(ctx, "kubectl", "get", "pod", pod, "-n", namespace,
		"-o", "jsonpath={.spec.nodeName}"))
	if err != nil {
		return "", "", fmt.Errorf("get node for pod %s/%s: %w", namespace, pod, err)
	}
	node = strings.TrimSpace(node)
	if node == "" {
		return "", "", fmt.Errorf("pod %s/%s has no assigned node", namespace, pod)
	}

	sandbox, err := Run(exec.CommandContext(ctx, "docker", "exec", node, "crictl", "pods",
		"--namespace", namespace, "--name", "^"+pod+"$", "--state", "Ready", "-q"))
	if err != nil {
		return "", "", fmt.Errorf("list ready sandboxes for pod %s/%s: %w", namespace, pod, err)
	}
	if count := len(strings.Fields(sandbox)); count != 1 {
		return "", "", fmt.Errorf("expected one ready sandbox for pod %s/%s, got %d", namespace, pod, count)
	}
	sandbox = strings.TrimSpace(sandbox)

	pid, err := Run(exec.CommandContext(ctx, "docker", "exec", node, "crictl", "inspectp",
		"-o", "go-template", "--template", "{{.info.pid}}", sandbox))
	if err != nil {
		return "", "", fmt.Errorf("inspect pod sandbox %s: %w", sandbox, err)
	}
	pid = strings.TrimSpace(pid)
	if value, err := strconv.Atoi(pid); err != nil || value < 1 {
		return "", "", fmt.Errorf("pod sandbox %s returned invalid PID %q", sandbox, pid)
	}
	return node, pid, nil
}

// DelayPodAPITraffic adds one second of outbound Kubernetes API latency to a Kind Pod.
// The caller must run any non-nil cleanup, even if setup returns an error.
func DelayPodAPITraffic(ctx context.Context, namespace, pod string) (func(context.Context) error, error) {
	node, pid, err := kindPodNetworkNamespace(ctx, namespace, pod)
	if err != nil {
		return nil, err
	}

	apiIP, err := Run(exec.CommandContext(ctx, "kubectl", "get", "service", "kubernetes", "-n", "default",
		"-o", "jsonpath={.spec.clusterIP}"))
	if err != nil {
		return nil, fmt.Errorf("get Kubernetes API Service IP: %w", err)
	}
	apiIP = strings.TrimSpace(apiIP)
	if net.ParseIP(apiIP).To4() == nil {
		return nil, fmt.Errorf("expected an IPv4 Kubernetes API Service address, got %q", apiIP)
	}

	tc := func(ctx context.Context, args ...string) error {
		_, err := Run(exec.CommandContext(ctx, "docker",
			append([]string{"exec", node, "nsenter", "-t", pid, "-n", "--", "tc"}, args...)...))
		return err
	}
	if err := tc(ctx, "qdisc", "add", "dev", "eth0", "root", "handle", "1:", "prio", "bands", "3", "priomap",
		"0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0"); err != nil {
		return nil, fmt.Errorf("add root traffic queue: %w", err)
	}
	cleanup := func(ctx context.Context) error {
		if err := tc(ctx, "qdisc", "del", "dev", "eth0", "root", "handle", "1:"); err != nil {
			return fmt.Errorf("remove pod API traffic delay: %w", err)
		}
		return nil
	}
	if err := tc(ctx, "qdisc", "add", "dev", "eth0", "parent", "1:3",
		"handle", "30:", "netem", "delay", "1s"); err != nil {
		return cleanup, fmt.Errorf("add one-second traffic delay: %w", err)
	}
	if err := tc(ctx, "filter", "add", "dev", "eth0", "parent", "1:", "protocol", "ip", "prio", "1", "u32",
		"match", "ip", "dst", apiIP+"/32", "flowid", "1:3"); err != nil {
		return cleanup, fmt.Errorf("route Kubernetes API traffic through the delay: %w", err)
	}
	return cleanup, nil
}

// PartitionMongoDBPeers drops MongoDB traffic in both directions between a Kind Pod
// and the named peer Pods in its namespace. Run any non-nil cleanup, even after a setup error.
func PartitionMongoDBPeers(
	ctx context.Context, namespace, pod string, peers ...string,
) (func(context.Context) error, error) {
	if len(peers) == 0 {
		return nil, errors.New("at least one MongoDB peer Pod is required")
	}

	var rules [][]string
	for _, peer := range peers {
		if peer == pod {
			return nil, fmt.Errorf("cannot partition pod %s/%s from itself", namespace, pod)
		}
		output, err := Run(exec.CommandContext(ctx, "kubectl", "get", "pod", peer, "-n", namespace,
			"-o", "jsonpath={.status.podIP}"))
		if err != nil {
			return nil, fmt.Errorf("get MongoDB peer pod %s/%s IP: %w", namespace, peer, err)
		}
		ip := net.ParseIP(strings.TrimSpace(output)).To4()
		if ip == nil {
			return nil, fmt.Errorf("MongoDB peer pod %s/%s has no IPv4 address: %q", namespace, peer, output)
		}

		rules = append(rules,
			[]string{"INPUT", "-s", ip.String() + "/32", "-p", "tcp", "-m", "multiport", "--ports", "27017", "-j", "DROP"},
			[]string{"OUTPUT", "-d", ip.String() + "/32", "-p", "tcp", "-m", "multiport", "--ports", "27017", "-j", "DROP"},
		)
	}

	node, pid, err := kindPodNetworkNamespace(ctx, namespace, pod)
	if err != nil {
		return nil, err
	}

	iptables := func(ctx context.Context, args ...string) error {
		_, err := Run(exec.CommandContext(ctx, "docker",
			append([]string{"exec", node, "nsenter", "-t", pid, "-n", "--", "iptables", "-w", "5"}, args...)...))
		return err
	}

	installed := 0
	cleanup := func(ctx context.Context) error {
		var cleanupErr error
		for i := installed - 1; i >= 0; i-- {
			rule := rules[i]
			if rule == nil {
				continue
			}
			if err := iptables(ctx, append([]string{"-D"}, rule...)...); err != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("remove MongoDB peer partition rule: %w", err))
				continue
			}
			rules[i] = nil
		}
		return cleanupErr
	}

	for _, rule := range rules {
		args := append([]string{"-I", rule[0], "1"}, rule[1:]...)
		if err := iptables(ctx, args...); err != nil {
			return cleanup, fmt.Errorf("install MongoDB peer partition rule: %w", err)
		}
		installed++
	}
	return cleanup, nil
}

// EnableInstanceManagerDebugLogs switches the Pod to a DEBUG-enabled instance-manager image.
func EnableInstanceManagerDebugLogs(ctx context.Context, namespace, pod, baseImage string) error {
	const debugImage = "ghcr.io/mrhachi/mongodb-instance-manager:e2e-debug"

	build := exec.CommandContext(ctx, "docker", "build", "-t", debugImage, "-f", "-", ".")
	build.Stdin = strings.NewReader(fmt.Sprintf("FROM %s\nENV LOG_LEVEL=DEBUG\n", baseImage))
	if _, err := Run(build); err != nil {
		return fmt.Errorf("build DEBUG instance-manager image: %w", err)
	}
	if err := LoadImageToKindClusterWithName(debugImage); err != nil {
		return fmt.Errorf("load DEBUG instance-manager image: %w", err)
	}

	containerID := func(ctx context.Context) (string, error) {
		id, err := Run(exec.CommandContext(ctx, "kubectl", "get", "pod", pod, "-n", namespace,
			"-o", "jsonpath={.status.containerStatuses[?(@.name=='instance-manager')].containerID}"))
		return strings.TrimSpace(id), err
	}
	previousID, err := containerID(ctx)
	if err != nil {
		return fmt.Errorf("read instance-manager container ID: %w", err)
	}
	if previousID == "" {
		return fmt.Errorf("pod %s/%s has no instance-manager container ID", namespace, pod)
	}

	if _, err := Run(exec.CommandContext(ctx, "kubectl", "set", "image", "-n", namespace,
		"pod/"+pod, "instance-manager="+debugImage)); err != nil {
		return fmt.Errorf("set DEBUG instance-manager image: %w", err)
	}

	var lastReadErr error
	err = wait.PollUntilContextTimeout(ctx, time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		id, err := containerID(ctx)
		lastReadErr = err
		return err == nil && id != "" && id != previousID, nil
	})
	if err != nil {
		return fmt.Errorf("wait for DEBUG instance-manager container in pod %s/%s: %w",
			namespace, pod, errors.Join(err, lastReadErr))
	}
	return nil
}

// GetNonEmptyLines converts given command output string into individual objects
// according to line breakers, and ignores the empty elements in it.
func GetNonEmptyLines(output string) []string {
	var res []string
	elements := strings.SplitSeq(output, "\n")
	for element := range elements {
		if element != "" {
			res = append(res, element)
		}
	}

	return res
}

// GetProjectDir will return the directory where the project is
func GetProjectDir() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return wd, fmt.Errorf("failed to get current working directory: %w", err)
	}
	wd = strings.ReplaceAll(wd, "/test/e2e", "")
	return wd, nil
}

// UncommentCode searches for target in the file and remove the comment prefix
// of the target content. The target content may span multiple lines.
func UncommentCode(filename, target, prefix string) error {
	// false positive
	// nolint:gosec
	content, err := os.ReadFile(filename)
	if err != nil {
		return fmt.Errorf("failed to read file %q: %w", filename, err)
	}
	strContent := string(content)

	idx := strings.Index(strContent, target)
	if idx < 0 {
		return fmt.Errorf("unable to find the code %q to be uncommented", target)
	}

	out := new(bytes.Buffer)
	_, err = out.Write(content[:idx])
	if err != nil {
		return fmt.Errorf("failed to write to output: %w", err)
	}

	scanner := bufio.NewScanner(bytes.NewBufferString(target))
	if !scanner.Scan() {
		return nil
	}
	for {
		if _, err = out.WriteString(strings.TrimPrefix(scanner.Text(), prefix)); err != nil {
			return fmt.Errorf("failed to write to output: %w", err)
		}
		// Avoid writing a newline in case the previous line was the last in target.
		if !scanner.Scan() {
			break
		}
		if _, err = out.WriteString("\n"); err != nil {
			return fmt.Errorf("failed to write to output: %w", err)
		}
	}

	if _, err = out.Write(content[idx+len(target):]); err != nil {
		return fmt.Errorf("failed to write to output: %w", err)
	}

	// false positive
	// nolint:gosec
	if err = os.WriteFile(filename, out.Bytes(), 0644); err != nil {
		return fmt.Errorf("failed to write file %q: %w", filename, err)
	}

	return nil
}
