/*
Copyright 2026 The Kubernetes Authors.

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

// Package nativeplacement runs the LeaderWorkerSet controllers and webhooks
// against kube-apiserver, kube-controller-manager and kube-scheduler binaries
// that implement the PodGroup topologySpread constraints of KEP-6545. Only the
// StatefulSet, garbage collector and PodGroup protection controllers run. There is no kubelet: the
// suite marks bound pods as running and removes terminating ones.
//
// The suite is skipped unless LWS_NATIVE_PLACEMENT_ASSETS names a directory
// with etcd, kube-apiserver, kube-controller-manager and kube-scheduler.
package nativeplacement

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
	"sigs.k8s.io/lws/pkg/controllers"
	"sigs.k8s.io/lws/pkg/features"
	"sigs.k8s.io/lws/pkg/schedulerprovider"
	"sigs.k8s.io/lws/pkg/webhooks"
)

const (
	assetsEnv = "LWS_NATIVE_PLACEMENT_ASSETS"
	rackKey   = "topology.kubernetes.io/rack"

	racks        = 4
	nodesPerRack = 2

	kubeFeatureGates = "GenericWorkload=true,TopologyAwareWorkloadScheduling=true,CompositePodGroup=true,PodGroupTopologySpread=true"

	timeout  = 60 * time.Second
	interval = 250 * time.Millisecond
)

var (
	k8sClient client.Client
	testEnv   *envtest.Environment
	ctx       context.Context
	cancel    context.CancelFunc
)

func TestNativePlacement(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Native Exclusive Placement Suite")
}

var _ = ginkgo.BeforeSuite(func() {
	assets := os.Getenv(assetsEnv)
	if assets == "" {
		ginkgo.Skip(assetsEnv + " is not set")
	}
	logf.SetLogger(zap.New(zap.WriteTo(ginkgo.GinkgoWriter), zap.UseDevMode(true)))
	ctx, cancel = context.WithCancel(context.Background())

	root := filepath.Join("..", "..", "..")
	testEnv = &envtest.Environment{
		ControlPlane: envtest.ControlPlane{
			APIServer: &envtest.APIServer{Args: []string{
				"--feature-gates=" + kubeFeatureGates,
				"--runtime-config=scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true",
			}},
		},
		CRDDirectoryPaths:     []string{filepath.Join(root, "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		BinaryAssetsDirectory: assets,
		WebhookInstallOptions: envtest.WebhookInstallOptions{Paths: []string{
			filepath.Join(root, "config", "webhook", "kustomization.yaml"),
			filepath.Join(root, "config", "webhook", "kustomizeconfig.yaml"),
			filepath.Join(root, "config", "webhook", "manifests.yaml"),
			filepath.Join(root, "config", "webhook", "service.yaml"),
		}},
	}
	cfg, err := testEnv.Start()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Expect(leaderworkerset.AddToScheme(scheme.Scheme)).To(gomega.Succeed())
	gomega.Expect(schedulingv1beta1.AddToScheme(scheme.Scheme)).To(gomega.Succeed())
	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Expect(utilfeature.DefaultMutableFeatureGate.SetFromMap(map[string]bool{
		string(features.WorkloadAwareScheduling):  true,
		string(features.NativeExclusivePlacement): true,
	})).To(gomega.Succeed())

	webhookOptions := &testEnv.WebhookInstallOptions
	mgrOpts := ctrl.Options{
		Scheme: scheme.Scheme,
		WebhookServer: webhook.NewServer(webhook.Options{
			Host:    webhookOptions.LocalServingHost,
			Port:    webhookOptions.LocalServingPort,
			CertDir: webhookOptions.LocalServingCertDir,
		}),
		Metrics: metricsserver.Options{BindAddress: "0"},
	}
	gomega.Expect(controllers.ConfigureCacheOptions(&mgrOpts.Cache)).To(gomega.Succeed())
	mgr, err := ctrl.NewManager(cfg, mgrOpts)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	provider := schedulerprovider.NewKubernetesProvider(mgr.GetClient())
	gomega.Expect(controllers.SetupIndexes(mgr.GetFieldIndexer())).To(gomega.Succeed())
	gomega.Expect(schedulerprovider.SetupKubernetesIndexes(mgr.GetFieldIndexer())).To(gomega.Succeed())
	gomega.Expect(controllers.NewLeaderWorkerSetReconciler(mgr.GetClient(), mgr.GetScheme(), mgr.GetEventRecorder("leaderworkerset"), provider).SetupWithManager(mgr)).To(gomega.Succeed())
	gomega.Expect(controllers.NewPodReconciler(mgr.GetClient(), mgr.GetScheme(), mgr.GetEventRecorder("pod"), provider).SetupWithManager(mgr)).To(gomega.Succeed())
	gomega.Expect(webhooks.SetupLeaderWorkerSetWebhook(mgr, webhooks.LeaderWorkerSetWebhook{SchedulerProvider: schedulerprovider.Kubernetes})).To(gomega.Succeed())
	gomega.Expect(webhooks.NewPodWebhook(provider).Setup(mgr)).To(gomega.Succeed())

	go func() {
		defer ginkgo.GinkgoRecover()
		gomega.Expect(mgr.Start(ctx)).To(gomega.Succeed())
	}()
	addr := fmt.Sprintf("%s:%d", webhookOptions.LocalServingHost, webhookOptions.LocalServingPort)
	gomega.Eventually(func() error {
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", addr, &tls.Config{InsecureSkipVerify: true})
		if err != nil {
			return err
		}
		return conn.Close()
	}, timeout, interval).Should(gomega.Succeed())

	admin, err := testEnv.AddUser(envtest.User{Name: "admin", Groups: []string{"system:masters"}}, nil)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	kubeconfig, err := admin.KubeConfig()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	dir := ginkgo.GinkgoT().TempDir()
	kubeconfigPath := filepath.Join(dir, "kubeconfig")
	gomega.Expect(os.WriteFile(kubeconfigPath, kubeconfig, 0o600)).To(gomega.Succeed())

	logDir := os.Getenv("ARTIFACTS")
	if logDir == "" {
		logDir = dir
	}
	startBinary(filepath.Join(assets, "kube-controller-manager"), logDir,
		"--kubeconfig="+kubeconfigPath,
		"--controllers=statefulset-controller,garbage-collector-controller,podgroup-protection-controller",
		"--leader-elect=false",
		"--use-service-account-credentials=false",
		"--secure-port=0",
		"--feature-gates="+kubeFeatureGates,
	)
	startBinary(filepath.Join(assets, "kube-scheduler"), logDir,
		"--kubeconfig="+kubeconfigPath,
		"--leader-elect=false",
		"--secure-port=0",
		"--feature-gates="+kubeFeatureGates,
		"--v=4",
	)

	for rack := range racks {
		for i := range nodesPerRack {
			createNode(fmt.Sprintf("rack-%d-node-%d", rack, i), fmt.Sprintf("rack-%d", rack))
		}
	}
	go runPods(ctx)
})

var _ = ginkgo.AfterSuite(func() {
	if testEnv == nil {
		return
	}
	cancel()
	gomega.Expect(testEnv.Stop()).To(gomega.Succeed())
})

// startBinary runs a control plane binary until the suite context is canceled.
func startBinary(path, logDir string, args ...string) {
	logFile, err := os.Create(filepath.Join(logDir, filepath.Base(path)+".log"))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	gomega.Expect(cmd.Start()).To(gomega.Succeed())
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
	}()
}

func createNode(name, rack string) {
	capacity := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("8"),
		corev1.ResourceMemory: resource.MustParse("32Gi"),
		corev1.ResourcePods:   resource.MustParse("110"),
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{rackKey: rack, corev1.LabelHostname: name},
		},
	}
	gomega.Expect(k8sClient.Create(ctx, node)).To(gomega.Succeed())
	// The API server taints a new node as not ready, and no node lifecycle
	// controller runs to remove the taint.
	node.Spec.Taints = nil
	gomega.Expect(k8sClient.Update(ctx, node)).To(gomega.Succeed())
	node.Status = corev1.NodeStatus{
		Capacity:    capacity,
		Allocatable: capacity,
		Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
	}
	gomega.Expect(k8sClient.Status().Update(ctx, node)).To(gomega.Succeed())
}

// runPods stands in for the kubelet: a bound pod becomes running and ready.
func runPods(ctx context.Context) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		pods := &corev1.PodList{}
		if err := k8sClient.List(ctx, pods); err != nil {
			continue
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			if pod.Spec.NodeName == "" {
				continue
			}
			if !pod.DeletionTimestamp.IsZero() {
				// Nothing runs, so a terminating pod is removed right away.
				_ = k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))
				continue
			}
			if pod.Status.Phase == corev1.PodRunning {
				continue
			}
			original := pod.DeepCopy()
			pod.Status.Phase = corev1.PodRunning
			pod.Status.Conditions = append(pod.Status.Conditions,
				corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
			)
			_ = k8sClient.Status().Patch(ctx, pod, client.MergeFrom(original))
		}
	}
}
