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

package nativeplacement

import (
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

const (
	oldImage = "registry.k8s.io/pause:old"
	newImage = "registry.k8s.io/pause:new"
)

func rollingLWS(namespace, name string, replicas, maxSurge, maxUnavailable int) *leaderworkerset.LeaderWorkerSet {
	lws := exclusiveGangLWS(namespace, name, replicas)
	lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Spec.Containers[0].Image = oldImage
	if lws.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
		lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Spec.Containers[0].Image = oldImage
	}
	if lws.Spec.RolloutStrategy.RollingUpdateConfiguration == nil {
		lws.Spec.RolloutStrategy.RollingUpdateConfiguration = &leaderworkerset.RollingUpdateConfiguration{}
	}
	lws.Spec.RolloutStrategy.RollingUpdateConfiguration.MaxSurge = intstr.FromInt32(int32(maxSurge))
	lws.Spec.RolloutStrategy.RollingUpdateConfiguration.MaxUnavailable = intstr.FromInt32(int32(maxUnavailable))
	return lws
}

// These specs follow every pod change of a rollout, see placementRecorder, so
// they check exclusive placement in each intermediate state and not only at
// the end.
var _ = ginkgo.Describe("exclusive placement during a rollout", func() {
	var (
		ns       string
		recorder *placementRecorder
	)

	ginkgo.BeforeEach(func() {
		ns = newNamespace(tc)
		recorder = recordPlacements(tc, ns)
	})

	start := func(lws *leaderworkerset.LeaderWorkerSet) {
		gomega.Expect(tc.client.Create(tc.ctx, lws)).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, int(*lws.Spec.Replicas))
		}, timeout, interval).Should(gomega.Succeed())
	}

	ginkgo.It("replaces one group at a time when every rack is taken", func() {
		lws := rollingLWS(ns, "in-place", racks, 0, 1)
		start(lws)
		updateImage(tc, lws, newImage)

		gomega.Eventually(func(g gomega.Gomega) {
			expectRolledOut(g, tc, lws, newImage, racks)
		}, 4*timeout, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
		_, _, revisions := recorder.snapshot()
		gomega.Expect(revisions).To(gomega.Equal(2), "groups of both revisions ran at the same time")
	})

	ginkgo.It("surges into a spare rack", func() {
		lws := rollingLWS(ns, "surge", racks-1, 1, 0)
		start(lws)
		updateImage(tc, lws, newImage)

		gomega.Eventually(func(g gomega.Gomega) {
			expectRolledOut(g, tc, lws, newImage, racks-1)
		}, 4*timeout, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
		_, groups, revisions := recorder.snapshot()
		gomega.Expect(groups).To(gomega.Equal(racks), "the surge group ran next to every other group")
		gomega.Expect(revisions).To(gomega.Equal(2))
	})

	ginkgo.It("holds a surge without a spare rack and resumes when a rack is added", func() {
		lws := rollingLWS(ns, "stalled", racks, 1, 0)
		start(lws)
		updateImage(tc, lws, newImage)

		ginkgo.By("the surge group has no rack, and maxUnavailable 0 keeps every old group")
		var surgePodGroups []unstructured.Unstructured
		gomega.Eventually(func(g gomega.Gomega) {
			surgePodGroups = listPodGroups(g, tc, ns)
			g.Expect(surgePodGroups).To(gomega.HaveLen(racks + 1))
		}, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			with, without := boundWithImage(g, tc, ns, newImage)
			g.Expect(with).To(gomega.BeZero())
			g.Expect(without).To(gomega.Equal(racks * groupSize))
			expectExclusiveRacks(g, tc, lws, racks)
		}, 15*time.Second, interval).Should(gomega.Succeed())

		ginkgo.By("the PodGroups of both revisions select each other")
		revisions := map[string]bool{}
		for _, podGroup := range surgePodGroups {
			revisions[podGroup.GetLabels()[leaderworkerset.RevisionKey]] = true
			spread, _, _ := unstructured.NestedSlice(podGroup.Object, "spec", "schedulingConstraints", "topologySpread")
			gomega.Expect(spread).To(gomega.Equal(wantedTopologySpread(lws.Name)))
			matchLabels, _, _ := unstructured.NestedStringMap(spread[0].(map[string]any), "groupSelector", "matchLabels")
			selector := labels.SelectorFromSet(matchLabels)
			for _, other := range surgePodGroups {
				gomega.Expect(selector.Matches(labels.Set(other.GetLabels()))).To(gomega.BeTrue(), "%s selects %s", podGroup.GetName(), other.GetName())
			}
		}
		gomega.Expect(revisions).To(gomega.HaveLen(2))

		ginkgo.By("a new rack lets the rollout finish")
		tc.addRack(racks)
		ginkgo.DeferCleanup(tc.removeRack, racks)
		gomega.Eventually(func(g gomega.Gomega) {
			expectRolledOut(g, tc, lws, newImage, racks)
		}, 5*timeout, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
	})

	ginkgo.It("replaces a group whose leader pod was deleted", func() {
		lws := rollingLWS(ns, "restart", racks, 0, 1)
		start(lws)
		leader := &corev1.Pod{}
		gomega.Expect(tc.client.Get(tc.ctx, client.ObjectKey{Namespace: ns, Name: lws.Name + "-1"}, leader)).To(gomega.Succeed())
		oldGroup := podGroupOf(leader)
		gomega.Expect(tc.client.Delete(tc.ctx, leader)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			replacement := &corev1.Pod{}
			g.Expect(tc.client.Get(tc.ctx, client.ObjectKeyFromObject(leader), replacement)).To(gomega.Succeed())
			g.Expect(replacement.UID).NotTo(gomega.Equal(leader.UID))
			g.Expect(replacement.Spec.NodeName).NotTo(gomega.BeEmpty())
			expectRolledOut(g, tc, lws, oldImage, racks)
			g.Expect(podGroupOf(replacement)).NotTo(gomega.Equal(oldGroup), "the new group has a PodGroup of its own")
		}, 3*timeout, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
	})

	ginkgo.It("keeps the rack of a group whose PodGroup was deleted", func() {
		lws := rollingLWS(ns, "deleted", racks-1, 0, 1)
		start(lws)

		ginkgo.By("leaving no free rack")
		groups, _ := racksByGroup(gomega.Default, tc, ns, lws.Name)
		used := map[string]bool{}
		for _, groupRacks := range groups {
			for rack := range groupRacks {
				used[rack] = true
			}
		}
		for rack := range racks {
			if !used[rackName(rack)] {
				tc.setRackSchedulable(rack, false)
				ginkgo.DeferCleanup(tc.setRackSchedulable, rack, true)
			}
		}

		ginkgo.By("deleting the PodGroup of a running group")
		podGroups := &schedulingv1beta1.PodGroupList{}
		gomega.Expect(tc.client.List(tc.ctx, podGroups, client.InNamespace(ns))).To(gomega.Succeed())
		gomega.Expect(podGroups.Items).To(gomega.HaveLen(racks - 1))
		deleted := &podGroups.Items[0]
		gomega.Expect(tc.client.Delete(tc.ctx, deleted)).To(gomega.Succeed())

		ginkgo.By("adding a group, which must not get the rack of that group")
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(tc.client.Get(tc.ctx, client.ObjectKeyFromObject(lws), lws)).To(gomega.Succeed())
			lws.Spec.Replicas = ptr.To[int32](racks)
			g.Expect(tc.client.Update(tc.ctx, lws)).To(gomega.Succeed())
		}, timeout, interval).Should(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			pods := &corev1.PodList{}
			g.Expect(tc.client.List(tc.ctx, pods, client.InNamespace(ns))).To(gomega.Succeed())
			g.Expect(pods.Items).To(gomega.HaveLen(racks * groupSize))
		}, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			_, bound := racksByGroup(g, tc, ns, lws.Name)
			g.Expect(bound).To(gomega.Equal((racks - 1) * groupSize))
		}, 15*time.Second, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()

		state := &schedulingv1beta1.PodGroup{}
		err := tc.client.Get(tc.ctx, client.ObjectKeyFromObject(deleted), state)
		ginkgo.AddReportEntry("deleted PodGroup while its pods run", fmt.Sprintf("get error: %v, deletionTimestamp: %v, finalizers: %v, uid kept: %t",
			err, state.DeletionTimestamp, state.Finalizers, state.UID == deleted.UID))

		ginkgo.By("freeing a rack")
		for rack := range racks {
			if !used[rackName(rack)] {
				tc.setRackSchedulable(rack, true)
			}
		}
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks)
		}, 2*timeout, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
	})
})
