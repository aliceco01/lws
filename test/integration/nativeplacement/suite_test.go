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
// StatefulSet, garbage collector and PodGroup protection controllers run. There
// is no kubelet: the suite marks bound pods as running and removes terminating
// ones.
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
	"sync"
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
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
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

	baseKubeGates = "GenericWorkload=true,TopologyAwareWorkloadScheduling=true,CompositePodGroup=true"
	spreadOn      = baseKubeGates + ",PodGroupTopologySpread=true"
	spreadOff     = baseKubeGates + ",PodGroupTopologySpread=false"

	timeout  = 60 * time.Second
	interval = 250 * time.Millisecond
)

// tc is the cluster most specs share: every component has the
// PodGroupTopologySpread feature gate enabled.
var tc *cluster

func TestNativePlacement(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Native Exclusive Placement Suite")
}

var _ = ginkgo.BeforeSuite(func() {
	if os.Getenv(assetsEnv) == "" {
		ginkgo.Skip(assetsEnv + " is not set")
	}
	logf.SetLogger(zap.New(zap.WriteTo(ginkgo.GinkgoWriter), zap.UseDevMode(true)))
	gomega.Expect(leaderworkerset.AddToScheme(scheme.Scheme)).To(gomega.Succeed())
	gomega.Expect(schedulingv1beta1.AddToScheme(scheme.Scheme)).To(gomega.Succeed())
	gomega.Expect(utilfeature.DefaultMutableFeatureGate.SetFromMap(map[string]bool{
		string(features.WorkloadAwareScheduling):  true,
		string(features.NativeExclusivePlacement): true,
	})).To(gomega.Succeed())
	tc = startCluster("shared", spreadOn, spreadOn)
})

var _ = ginkgo.AfterSuite(func() {
	if tc != nil {
		tc.stop()
	}
})

// cluster is a control plane with the LeaderWorkerSet manager and racks of
// nodes.
type cluster struct {
	name       string
	ctx        context.Context
	cancel     context.CancelFunc
	env        *envtest.Environment
	client     client.WithWatch
	assets     string
	kubeconfig string
	logDir     string

	schedulerMu   sync.Mutex
	schedulerStop func()
	schedulerRuns int
}

// startCluster starts a cluster whose kube-apiserver and kube-scheduler run
// with the given feature gates.
func startCluster(name, apiServerGates, schedulerGates string) *cluster {
	c := &cluster{name: name, assets: os.Getenv(assetsEnv)}
	c.ctx, c.cancel = context.WithCancel(context.Background())

	root := filepath.Join("..", "..", "..")
	c.env = &envtest.Environment{
		ControlPlane: envtest.ControlPlane{
			APIServer: &envtest.APIServer{Args: []string{
				"--feature-gates=" + apiServerGates,
				"--runtime-config=scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true",
			}},
		},
		CRDDirectoryPaths:     []string{filepath.Join(root, "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		BinaryAssetsDirectory: c.assets,
		WebhookInstallOptions: envtest.WebhookInstallOptions{Paths: []string{
			filepath.Join(root, "config", "webhook", "kustomization.yaml"),
			filepath.Join(root, "config", "webhook", "kustomizeconfig.yaml"),
			filepath.Join(root, "config", "webhook", "manifests.yaml"),
			filepath.Join(root, "config", "webhook", "service.yaml"),
		}},
	}
	cfg, err := c.env.Start()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	c.client, err = client.NewWithWatch(cfg, client.Options{Scheme: scheme.Scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	webhookOptions := &c.env.WebhookInstallOptions
	mgrOpts := ctrl.Options{
		Scheme: scheme.Scheme,
		WebhookServer: webhook.NewServer(webhook.Options{
			Host:    webhookOptions.LocalServingHost,
			Port:    webhookOptions.LocalServingPort,
			CertDir: webhookOptions.LocalServingCertDir,
		}),
		Metrics: metricsserver.Options{BindAddress: "0"},
		// Each cluster of the suite has a manager with the same controllers.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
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
		gomega.Expect(mgr.Start(c.ctx)).To(gomega.Succeed())
	}()
	addr := fmt.Sprintf("%s:%d", webhookOptions.LocalServingHost, webhookOptions.LocalServingPort)
	gomega.Eventually(func() error {
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", addr, &tls.Config{InsecureSkipVerify: true})
		if err != nil {
			return err
		}
		return conn.Close()
	}, timeout, interval).Should(gomega.Succeed())

	admin, err := c.env.AddUser(envtest.User{Name: "admin", Groups: []string{"system:masters"}}, nil)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	kubeconfig, err := admin.KubeConfig()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	dir, err := os.MkdirTemp("", "native-placement-"+name+"-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	c.kubeconfig = filepath.Join(dir, "kubeconfig")
	gomega.Expect(os.WriteFile(c.kubeconfig, kubeconfig, 0o600)).To(gomega.Succeed())
	c.logDir = dir
	if artifacts := os.Getenv("ARTIFACTS"); artifacts != "" {
		c.logDir = artifacts
	}

	c.startBinary(c.ctx, "kube-controller-manager", name+"-kube-controller-manager.log",
		"--kubeconfig="+c.kubeconfig,
		"--controllers=statefulset-controller,garbage-collector-controller,podgroup-protection-controller",
		"--leader-elect=false",
		"--use-service-account-credentials=false",
		"--secure-port=0",
		"--feature-gates="+apiServerGates,
	)
	c.startScheduler(schedulerGates)

	for rack := range racks {
		c.addRack(rack)
	}
	go c.runPods()
	return c
}

func (c *cluster) stop() {
	c.stopScheduler()
	c.cancel()
	gomega.Expect(c.env.Stop()).To(gomega.Succeed())
}

// startBinary runs a control plane binary until ctx is canceled and returns a
// channel that is closed when it has exited.
func (c *cluster) startBinary(ctx context.Context, binary, logName string, args ...string) <-chan struct{} {
	logFile, err := os.Create(filepath.Join(c.logDir, logName))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cmd := exec.CommandContext(ctx, filepath.Join(c.assets, binary), args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	gomega.Expect(cmd.Start()).To(gomega.Succeed())
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
		close(done)
	}()
	return done
}

// startScheduler replaces the running kube-scheduler, if any, with one that
// has the given feature gates.
func (c *cluster) startScheduler(gates string) {
	c.stopScheduler()
	c.schedulerMu.Lock()
	defer c.schedulerMu.Unlock()
	ctx, cancel := context.WithCancel(c.ctx)
	c.schedulerRuns++
	done := c.startBinary(ctx, "kube-scheduler", fmt.Sprintf("%s-kube-scheduler-%d.log", c.name, c.schedulerRuns),
		"--kubeconfig="+c.kubeconfig,
		"--leader-elect=false",
		"--secure-port=0",
		"--feature-gates="+gates,
		"--v=4",
	)
	c.schedulerStop = func() {
		cancel()
		<-done
	}
}

func (c *cluster) stopScheduler() {
	c.schedulerMu.Lock()
	defer c.schedulerMu.Unlock()
	if c.schedulerStop != nil {
		c.schedulerStop()
		c.schedulerStop = nil
	}
}

func rackName(rack int) string { return fmt.Sprintf("rack-%d", rack) }

func nodeName(rack, node int) string { return fmt.Sprintf("rack-%d-node-%d", rack, node) }

// addRack creates the nodes of a rack.
func (c *cluster) addRack(rack int) {
	capacity := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("8"),
		corev1.ResourceMemory: resource.MustParse("32Gi"),
		corev1.ResourcePods:   resource.MustParse("110"),
	}
	for i := range nodesPerRack {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nodeName(rack, i),
				Labels: map[string]string{rackKey: rackName(rack), corev1.LabelHostname: nodeName(rack, i)},
			},
		}
		gomega.Expect(c.client.Create(c.ctx, node)).To(gomega.Succeed())
		// The API server taints a new node as not ready, and no node
		// lifecycle controller runs to remove the taint.
		node.Spec.Taints = nil
		gomega.Expect(c.client.Update(c.ctx, node)).To(gomega.Succeed())
		node.Status = corev1.NodeStatus{
			Capacity:    capacity,
			Allocatable: capacity,
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		}
		gomega.Expect(c.client.Status().Update(c.ctx, node)).To(gomega.Succeed())
	}
}

func (c *cluster) removeRack(rack int) {
	for i := range nodesPerRack {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName(rack, i)}}
		gomega.Expect(client.IgnoreNotFound(c.client.Delete(c.ctx, node))).To(gomega.Succeed())
	}
}

// setRackSchedulable cordons or uncordons the nodes of a rack. Pods that run
// there stay.
func (c *cluster) setRackSchedulable(rack int, schedulable bool) {
	for i := range nodesPerRack {
		gomega.Eventually(func(g gomega.Gomega) {
			node := &corev1.Node{}
			g.Expect(c.client.Get(c.ctx, client.ObjectKey{Name: nodeName(rack, i)}, node)).To(gomega.Succeed())
			node.Spec.Unschedulable = !schedulable
			g.Expect(c.client.Update(c.ctx, node)).To(gomega.Succeed())
		}, timeout, interval).Should(gomega.Succeed())
	}
}

// runPods stands in for the kubelet: a bound pod becomes running and ready,
// and a terminating one is removed.
func (c *cluster) runPods() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
		}
		pods := &corev1.PodList{}
		if err := c.client.List(c.ctx, pods); err != nil {
			continue
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			if pod.Spec.NodeName == "" {
				continue
			}
			if !pod.DeletionTimestamp.IsZero() {
				_ = c.client.Delete(c.ctx, pod, client.GracePeriodSeconds(0))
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
			_ = c.client.Status().Patch(c.ctx, pod, client.MergeFrom(original))
		}
	}
}
