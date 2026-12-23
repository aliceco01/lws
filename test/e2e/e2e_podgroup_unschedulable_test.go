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

package e2e

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	storagev1 "k8s.io/api/storage/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
	"sigs.k8s.io/lws/client-go/clientset/versioned/scheme"
	"sigs.k8s.io/lws/pkg/schedulerprovider"
	podutils "sigs.k8s.io/lws/pkg/utils/pod"
	testing "sigs.k8s.io/lws/test/testutils"
	"sigs.k8s.io/lws/test/wrappers"
)

const selectedNodeAnnotation = "volume.kubernetes.io/selected-node"

func init() {
	// The held claim needs a StorageClass, which the suite does not register.
	utilruntime.Must(storagev1.AddToScheme(scheme.Scheme))
}

var _ = ginkgo.Describe("PodGroup scheduling results", ginkgo.Label("WorkloadAwareScheduling"), func() {
	var ns *corev1.Namespace
	var lws *leaderworkerset.LeaderWorkerSet
	var resourceName corev1.ResourceName
	var stopTimeline context.CancelFunc

	// setCapacity makes the node offer units of a resource only this spec uses.
	setCapacity := func(units string) {
		gomega.Eventually(func(g gomega.Gomega) {
			nodes := &corev1.NodeList{}
			g.Expect(k8sClient.List(ctx, nodes)).To(gomega.Succeed())
			g.Expect(nodes.Items).To(gomega.HaveLen(1), "these specs need a single-node cluster")
			node := &nodes.Items[0]
			original := node.DeepCopy()
			if units == "" {
				delete(node.Status.Capacity, resourceName)
				delete(node.Status.Allocatable, resourceName)
			} else {
				node.Status.Capacity[resourceName] = resource.MustParse(units)
				node.Status.Allocatable[resourceName] = resource.MustParse(units)
			}
			g.Expect(k8sClient.Status().Patch(ctx, node, client.MergeFrom(original))).To(gomega.Succeed())
		}, timeout, interval).Should(gomega.Succeed())
	}
	requestOneUnit := func(spec *corev1.PodSpec) {
		one := corev1.ResourceList{resourceName: resource.MustParse("1")}
		spec.Containers[0].Resources = corev1.ResourceRequirements{Requests: one, Limits: one}
	}
	getPod := func(g gomega.Gomega, name string) *corev1.Pod {
		pod := &corev1.Pod{}
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: name}, pod)).To(gomega.Succeed())
		return pod
	}
	podScheduled := func(pod *corev1.Pod) *corev1.PodCondition {
		_, condition := podutils.GetPodCondition(&pod.Status, corev1.PodScheduled)
		return condition
	}
	initiallyScheduled := func(g gomega.Gomega, pod *corev1.Pod) *metav1.Condition {
		g.Expect(pod.Spec.SchedulingGroup).NotTo(gomega.BeNil())
		group := &schedulingv1beta1.PodGroup{}
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: *pod.Spec.SchedulingGroup.PodGroupName}, group)).To(gomega.Succeed())
		return apimeta.FindStatusCondition(group.Status.Conditions, schedulingv1beta1.PodGroupInitiallyScheduled)
	}
	expectProgressingReason := func(g gomega.Gomega, reason string) {
		current := &leaderworkerset.LeaderWorkerSet{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(lws), current)).To(gomega.Succeed())
		progressing := apimeta.FindStatusCondition(current.Status.Conditions, string(leaderworkerset.LeaderWorkerSetProgressing))
		g.Expect(progressing).NotTo(gomega.BeNil())
		g.Expect(progressing.Status).To(gomega.Equal(metav1.ConditionTrue))
		g.Expect(progressing.Reason).To(gomega.Equal(reason), progressing.Message)
	}

	ginkgo.BeforeEach(func() {
		if schedulerProvider != schedulerprovider.Kubernetes {
			ginkgo.Skip("these specs require SCHEDULER_PROVIDER=kubernetes")
		}
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "was-count-"}}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
		resourceName = corev1.ResourceName("example.com/" + ns.Name)
		var timelineCtx context.Context
		timelineCtx, stopTimeline = context.WithCancel(ctx)
		recordTimeline(timelineCtx, ns.Name)
		ginkgo.DeferCleanup(setCapacity, "")
	})
	ginkgo.AfterEach(func() {
		if stopTimeline != nil {
			stopTimeline()
			gomega.Expect(testing.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		}
	})

	ginkgo.It("counts a replica whose worker gang cannot be placed while its leader runs", func() {
		setCapacity("1")
		lws = wrappers.BuildLeaderWorkerSet(ns.Name).Replica(1).Size(3).Obj()
		requestOneUnit(&lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Spec)
		lws.Spec.Scheduling = &leaderworkerset.LeaderWorkerSetScheduling{
			Replica: &leaderworkerset.LeaderWorkerSetReplicaScheduling{
				Leader: &leaderworkerset.LeaderWorkerSetLeaderScheduling{
					SchedulingPolicy: &schedulingv1alpha3.WorkloadPodGroupSchedulingPolicy{Basic: &schedulingv1alpha3.WorkloadPodGroupBasicSchedulingPolicy{}},
				},
				Worker: &leaderworkerset.LeaderWorkerSetWorkerScheduling{
					SchedulingPolicy: &schedulingv1alpha3.WorkloadPodGroupSchedulingPolicy{Gang: &schedulingv1alpha3.WorkloadPodGroupGangSchedulingPolicy{}},
				},
			},
		}
		testing.MustCreateLws(ctx, k8sClient, lws)

		assertCounted := func(g gomega.Gomega) {
			leader := getPod(g, lws.Name+"-0")
			g.Expect(leader.Status.Phase).To(gomega.Equal(corev1.PodRunning))
			g.Expect(podutils.PodUnschedulable(*leader)).To(gomega.BeFalse())
			workers := initiallyScheduled(g, getPod(g, lws.Name+"-0-1"))
			g.Expect(workers).NotTo(gomega.BeNil())
			g.Expect(workers.Status).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(workers.Reason).To(gomega.Equal(schedulingv1beta1.PodGroupReasonUnschedulable))
			expectProgressingReason(g, "GroupUnschedulable")
		}
		gomega.Eventually(assertCounted, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(assertCounted, 5*time.Second, interval).Should(gomega.Succeed())

		ginkgo.By("adding room for the whole worker gang")
		setCapacity("2")
		testing.ExpectLeaderWorkerSetAvailable(ctx, k8sClient, lws, "All replicas are ready")
	})

	// createHeldGang creates a replica gang of two that fails to schedule
	// first, then makes room for it. The leader has a claim whose provisioner
	// does not exist, and kube-scheduler waits for the claim after it assumed
	// the pod, which keeps the leader assumed and not bound.
	createHeldGang := func() (*corev1.PersistentVolumeClaim, metav1.Time) {
		class := &storagev1.StorageClass{
			ObjectMeta:        metav1.ObjectMeta{Name: ns.Name},
			Provisioner:       "example.com/never-provisions",
			VolumeBindingMode: ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
		}
		gomega.Expect(k8sClient.Create(ctx, class)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(ctx, class) })
		claim := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "held"},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: ptr.To(class.Name),
				AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Mi")}},
			},
		}
		gomega.Expect(k8sClient.Create(ctx, claim)).To(gomega.Succeed())

		setCapacity("1")
		lws = wrappers.BuildLeaderWorkerSet(ns.Name).Replica(1).Size(2).Obj()
		lws.Spec.Scheduling = &leaderworkerset.LeaderWorkerSetScheduling{}
		requestOneUnit(&lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Spec)
		requestOneUnit(&lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Spec)
		lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Spec.Volumes = []corev1.Volume{{
			Name:         "held",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim.Name}},
		}}
		testing.MustCreateLws(ctx, k8sClient, lws)

		ginkgo.By("waiting for the first attempt to fail and the replica to be counted")
		var markedAt metav1.Time
		gomega.Eventually(func(g gomega.Gomega) {
			leader := getPod(g, lws.Name+"-0")
			g.Expect(podutils.PodUnschedulable(*leader)).To(gomega.BeTrue())
			markedAt = podScheduled(leader).LastTransitionTime
			group := initiallyScheduled(g, leader)
			g.Expect(group).NotTo(gomega.BeNil())
			g.Expect(group.Status).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(group.Reason).To(gomega.Equal(schedulingv1beta1.PodGroupReasonUnschedulable))
			expectProgressingReason(g, "GroupUnschedulable")
		}, timeout, interval).Should(gomega.Succeed())

		ginkgo.By("making room for the gang, which is admitted while its leader waits for the claim")
		setCapacity("2")
		return claim, markedAt
	}
	// assertHeld checks that the gang is admitted and its leader is not bound
	// and still has the condition of its first failed attempt.
	assertHeld := func(g gomega.Gomega, markedAt metav1.Time) {
		leader := getPod(g, lws.Name+"-0")
		g.Expect(leader.Spec.NodeName).To(gomega.BeEmpty())
		g.Expect(podutils.PodUnschedulable(*leader)).To(gomega.BeTrue())
		g.Expect(podScheduled(leader).LastTransitionTime.Equal(&markedAt)).To(gomega.BeTrue())
		group := initiallyScheduled(g, leader)
		g.Expect(group).NotTo(gomega.BeNil())
		g.Expect(group.Status).To(gomega.Equal(metav1.ConditionTrue))
		g.Expect(getPod(g, lws.Name+"-0-1").Spec.NodeName).NotTo(gomega.BeEmpty())
	}

	ginkgo.It("stops counting a leader that failed once and is then admitted, before it is bound", func() {
		claim, markedAt := createHeldGang()
		assertNotCounted := func(g gomega.Gomega) {
			assertHeld(g, markedAt)
			expectProgressingReason(g, "GroupsProgressing")
		}
		gomega.Eventually(assertNotCounted, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(assertNotCounted, 10*time.Second, interval).Should(gomega.Succeed())

		ginkgo.By("providing the volume, so that the leader is bound")
		volume := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name},
			Spec: corev1.PersistentVolumeSpec{
				StorageClassName:              *claim.Spec.StorageClassName,
				AccessModes:                   claim.Spec.AccessModes,
				Capacity:                      claim.Spec.Resources.Requests,
				ClaimRef:                      &corev1.ObjectReference{Namespace: claim.Namespace, Name: claim.Name},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				PersistentVolumeSource:        corev1.PersistentVolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/tmp"}},
			},
		}
		gomega.Expect(k8sClient.Create(ctx, volume)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(ctx, volume) })
		testing.ExpectLeaderWorkerSetAvailable(ctx, k8sClient, lws, "All replicas are ready")
	})

	// This records a known limit: PodGroupInitiallyScheduled stays True when a
	// Binding fails, so the conditions look the same as while binding.
	ginkgo.It("known limit: does not count a leader whose binding failed and that cannot be placed again", func() {
		claim, markedAt := createHeldGang()
		gomega.Eventually(func(g gomega.Gomega) { assertHeld(g, markedAt) }, timeout, interval).Should(gomega.Succeed())

		ginkgo.By("taking away the room of the leader, then failing its binding as a provisioner does")
		setCapacity("1")
		time.Sleep(3 * time.Second) // kube-scheduler has to see the node first.
		gomega.Eventually(func(g gomega.Gomega) {
			current := &corev1.PersistentVolumeClaim{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(claim), current)).To(gomega.Succeed())
			g.Expect(current.Annotations).To(gomega.HaveKey(selectedNodeAnnotation))
			original := current.DeepCopy()
			delete(current.Annotations, selectedNodeAnnotation)
			g.Expect(k8sClient.Patch(ctx, current, client.MergeFrom(original))).To(gomega.Succeed())
		}, timeout, interval).Should(gomega.Succeed())

		ginkgo.By("waiting for the binding error, then for the retry to be unschedulable")
		gomega.Eventually(func(g gomega.Gomega) {
			// The pod shows this error only until its next attempt.
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(ctx, events, client.InNamespace(ns.Name))).To(gomega.Succeed())
			var notes []string
			for _, event := range events.Items {
				if event.InvolvedObject.Name == lws.Name+"-0" && event.Reason == "FailedScheduling" {
					notes = append(notes, event.Message)
				}
			}
			g.Expect(notes).To(gomega.ContainElement(gomega.ContainSubstring("provisioning failed")))
		}, timeout, interval).Should(gomega.Succeed())
		assertRetryFailed := func(g gomega.Gomega) {
			condition := podScheduled(getPod(g, lws.Name+"-0"))
			g.Expect(condition.Reason).To(gomega.Equal(corev1.PodReasonUnschedulable))
			g.Expect(condition.Message).To(gomega.ContainSubstring("Insufficient"))
			assertHeld(g, markedAt)
			expectProgressingReason(g, "GroupsProgressing")
		}
		gomega.Eventually(assertRetryFailed, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(assertRetryFailed, 5*time.Second, interval).Should(gomega.Succeed())
	})

	ginkgo.It("does not count a gang below minCount that kube-scheduler has not tried", func() {
		ginkgo.By("letting only two of the three members be created")
		quota := &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "two-pods"},
			Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{corev1.ResourcePods: resource.MustParse("2")}},
		}
		gomega.Expect(k8sClient.Create(ctx, quota)).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(quota), quota)).To(gomega.Succeed())
			g.Expect(quota.Status.Hard).To(gomega.HaveKey(corev1.ResourcePods))
		}, timeout, interval).Should(gomega.Succeed())
		lws = wrappers.BuildLeaderWorkerSet(ns.Name).Replica(1).Size(3).Obj()
		lws.Spec.Scheduling = &leaderworkerset.LeaderWorkerSetScheduling{}
		testing.MustCreateLws(ctx, k8sClient, lws)

		assertWaiting := func(g gomega.Gomega) {
			leader := getPod(g, lws.Name+"-0")
			g.Expect(leader.Spec.SchedulingGates).To(gomega.BeEmpty())
			g.Expect(leader.Spec.NodeName).To(gomega.BeEmpty())
			g.Expect(getPod(g, lws.Name+"-0-1").Spec.NodeName).To(gomega.BeEmpty())
			g.Expect(initiallyScheduled(g, leader)).To(gomega.BeNil())
			expectProgressingReason(g, "GroupsProgressing")
		}
		gomega.Eventually(assertWaiting, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(assertWaiting, 10*time.Second, interval).Should(gomega.Succeed())

		ginkgo.By("letting the last member be created")
		gomega.Expect(k8sClient.Delete(ctx, quota)).To(gomega.Succeed())
		testing.ExpectLeaderWorkerSetAvailable(ctx, k8sClient, lws, "All replicas are ready")
	})
})

// recordTimeline prints every change of the scheduling state of the pods and
// PodGroups in namespace, and of the Progressing reason of its LeaderWorkerSets,
// in the order the API server reports them.
func recordTimeline(ctx context.Context, namespace string) {
	watcher, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme.Scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	at := func(t metav1.Time) string { return t.UTC().Format("15:04:05") }
	describe := func(object client.Object) string {
		switch object := object.(type) {
		case *corev1.Pod:
			state := fmt.Sprintf("Pod node=%q gates=%d phase=%s", object.Spec.NodeName, len(object.Spec.SchedulingGates), object.Status.Phase)
			if _, c := podutils.GetPodCondition(&object.Status, corev1.PodScheduled); c != nil {
				state += fmt.Sprintf(" PodScheduled=%s/%s ltt=%s msg=%q", c.Status, c.Reason, at(c.LastTransitionTime), c.Message)
			}
			return state
		case *schedulingv1beta1.PodGroup:
			state := "PodGroup"
			for _, c := range object.Status.Conditions {
				state += fmt.Sprintf(" %s=%s/%s ltt=%s msg=%q", c.Type, c.Status, c.Reason, at(c.LastTransitionTime), c.Message)
			}
			return state
		case *leaderworkerset.LeaderWorkerSet:
			state := "LWS"
			for _, c := range object.Status.Conditions {
				if c.Type == string(leaderworkerset.LeaderWorkerSetProgressing) || c.Type == string(leaderworkerset.LeaderWorkerSetAvailable) {
					state += fmt.Sprintf(" %s=%s/%s msg=%q", c.Type, c.Status, c.Reason, c.Message)
				}
			}
			return state
		}
		return ""
	}
	for _, list := range []client.ObjectList{&corev1.PodList{}, &schedulingv1beta1.PodGroupList{}, &leaderworkerset.LeaderWorkerSetList{}} {
		stream, err := watcher.Watch(ctx, list, client.InNamespace(namespace))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		go func() {
			defer stream.Stop()
			last := map[string]string{}
			for {
				select {
				case <-ctx.Done():
					return
				case event, ok := <-stream.ResultChan():
					if !ok {
						return
					}
					object, isObject := event.Object.(client.Object)
					if !isObject {
						continue
					}
					state := describe(object)
					key := string(object.GetUID())
					if state == "" || last[key] == state {
						continue
					}
					last[key] = state
					fmt.Fprintf(ginkgo.GinkgoWriter, "TIMELINE %s %s %s %s\n", time.Now().UTC().Format("15:04:05.000"), event.Type, object.GetName(), strings.ReplaceAll(state, "\n", " "))
				}
			}
		}()
	}
}
