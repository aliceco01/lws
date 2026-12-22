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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"sigs.k8s.io/controller-runtime/pkg/client"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
	"sigs.k8s.io/lws/pkg/features"
)

// observe reports the placement of a set after it had time to settle. These
// specs establish what happens in configurations where the components
// disagree on the feature.
func observe(c *cluster, recorder *placementRecorder, namespace, set, what string) (bound int, violations []string) {
	groups, bound := racksByGroup(gomega.Default, c, namespace, set)
	violations, _, _ = recorder.snapshot()
	withSpread := 0
	podGroups := listPodGroups(gomega.Default, c, namespace)
	for _, podGroup := range podGroups {
		if spread, _, _ := unstructured.NestedSlice(podGroup.Object, "spec", "schedulingConstraints", "topologySpread"); len(spread) > 0 {
			withSpread++
		}
	}
	gated := 0
	pods := &corev1.PodList{}
	gomega.Expect(c.client.List(c.ctx, pods, client.InNamespace(namespace))).To(gomega.Succeed())
	for _, pod := range pods.Items {
		if len(pod.Spec.SchedulingGates) > 0 {
			gated++
		}
	}
	ginkgo.AddReportEntry(what, fmt.Sprintf("pods %d, bound %d, gated %d, PodGroups %d of which %d with topologySpread, groups by rack %v, violations %v",
		len(pods.Items), bound, gated, len(podGroups), withSpread, groups, violations))
	return bound, violations
}

var _ = ginkgo.Describe("components that disagree on PodGroupTopologySpread", func() {
	ginkgo.Context("kube-apiserver and kube-scheduler without the feature gate", ginkgo.Ordered, func() {
		var c *cluster
		ginkgo.BeforeAll(func() {
			c = startCluster("gate-off", spreadOff, spreadOff)
			ginkgo.DeferCleanup(c.stop)
		})

		ginkgo.It("does not release a group whose constraint the API server dropped", func() {
			ns := newNamespace(c)
			recorder := recordPlacements(c, ns)
			lws := exclusiveGangLWS(ns, "dropped", racks+1)
			gomega.Expect(c.client.Create(c.ctx, lws)).To(gomega.Succeed())

			gomega.Eventually(func(g gomega.Gomega) {
				pods := &corev1.PodList{}
				g.Expect(c.client.List(c.ctx, pods, client.InNamespace(ns))).To(gomega.Succeed())
				g.Expect(pods.Items).To(gomega.HaveLen(racks + 1))
			}, timeout, interval).Should(gomega.Succeed())
			gomega.Consistently(func(g gomega.Gomega) {
				_, bound := racksByGroup(g, c, ns, lws.Name)
				g.Expect(bound).To(gomega.BeZero())
				pods := &corev1.PodList{}
				g.Expect(c.client.List(c.ctx, pods, client.InNamespace(ns))).To(gomega.Succeed())
				for _, pod := range pods.Items {
					g.Expect(pod.Spec.SchedulingGates).NotTo(gomega.BeEmpty(), "leader %s stays gated", pod.Name)
				}
			}, 15*time.Second, interval).Should(gomega.Succeed())
			observe(c, recorder, ns, lws.Name, "API server and scheduler gate off")
			gomega.Expect(c.client.Get(c.ctx, client.ObjectKeyFromObject(lws), lws)).To(gomega.Succeed())
			ginkgo.AddReportEntry("conditions", fmt.Sprintf("%v", lws.Status.Conditions))
		})
	})

	ginkgo.Context("kube-scheduler without the feature gate", ginkgo.Ordered, func() {
		var c *cluster
		ginkgo.BeforeAll(func() {
			c = startCluster("scheduler-off", spreadOn, spreadOff)
			ginkgo.DeferCleanup(c.stop)
		})

		ginkgo.It("binds every group without exclusive placement", func() {
			ns := newNamespace(c)
			recorder := recordPlacements(c, ns)
			lws := exclusiveGangLWS(ns, "ignored", racks+1)
			gomega.Expect(c.client.Create(c.ctx, lws)).To(gomega.Succeed())
			gomega.Eventually(func(g gomega.Gomega) {
				g.Expect(listPodGroups(g, c, ns)).To(gomega.HaveLen(racks + 1))
			}, timeout, interval).Should(gomega.Succeed())
			// Every group is bound, also the one that has no rack of its own,
			// and nothing tells LeaderWorkerSet.
			gomega.Eventually(func(g gomega.Gomega) {
				_, bound := racksByGroup(g, c, ns, lws.Name)
				g.Expect(bound).To(gomega.Equal((racks + 1) * groupSize))
			}, timeout, interval).Should(gomega.Succeed())
			_, violations := observe(c, recorder, ns, lws.Name, "API server gate on, scheduler gate off")
			gomega.Expect(violations).NotTo(gomega.BeEmpty())
			for _, podGroup := range listPodGroups(gomega.Default, c, ns) {
				spread, _, _ := unstructured.NestedSlice(podGroup.Object, "spec", "schedulingConstraints", "topologySpread")
				gomega.Expect(spread).To(gomega.Equal(wantedTopologySpread(lws.Name)))
			}
		})
	})
})

var _ = ginkgo.Describe("changes around a running LeaderWorkerSet", func() {
	var (
		ns       string
		recorder *placementRecorder
	)

	ginkgo.BeforeEach(func() {
		ns = newNamespace(tc)
		recorder = recordPlacements(tc, ns)
	})

	ginkgo.It("stalls on groups that were placed before the placement policy until a rack is added", func() {
		lws := exclusiveGangLWS(ns, "before", racks-1)
		lws.Spec.PlacementPolicy = nil
		gomega.Expect(tc.client.Create(tc.ctx, lws)).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			_, bound := racksByGroup(g, tc, ns, lws.Name)
			g.Expect(bound).To(gomega.Equal((racks - 1) * groupSize))
		}, timeout, interval).Should(gomega.Succeed())
		observe(tc, recorder, ns, lws.Name, "before the placement policy")

		var updateErr error
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(tc.client.Get(tc.ctx, client.ObjectKeyFromObject(lws), lws)).To(gomega.Succeed())
			lws.Spec.PlacementPolicy = &leaderworkerset.PlacementPolicy{Type: leaderworkerset.PlacementExclusiveTopology, Topology: rackKey}
			updateErr = tc.client.Update(tc.ctx, lws)
			g.Expect(client.IgnoreNotFound(updateErr)).To(gomega.Or(gomega.Succeed(), gomega.Not(gomega.MatchError(gomega.ContainSubstring("the object has been modified")))))
		}, timeout, interval).Should(gomega.Succeed())
		ginkgo.AddReportEntry("adding placementPolicy to a running LeaderWorkerSet", fmt.Sprintf("update error: %v", updateErr))
		gomega.Expect(updateErr).NotTo(gomega.HaveOccurred())

		// The policy is a new revision. The first replaced group has the
		// constraint, and the groups it must avoid are the old ones, which
		// the scheduler placed without it.
		gomega.Eventually(func(g gomega.Gomega) {
			_, bound := racksByGroup(g, tc, ns, lws.Name)
			g.Expect(bound).To(gomega.Equal((racks - 2) * groupSize))
		}, timeout, interval).Should(gomega.Succeed())
		freeRacks := func(g gomega.Gomega) int {
			groups, _ := racksByGroup(g, tc, ns, lws.Name)
			used := map[string]bool{}
			for _, groupRacks := range groups {
				for rack := range groupRacks {
					used[rack] = true
				}
			}
			return racks - len(used)
		}
		free := freeRacks(gomega.Default)
		bound, _ := observe(tc, recorder, ns, lws.Name, "after adding the placement policy")
		ginkgo.AddReportEntry("racks without a pod of an old group", fmt.Sprintf("%d", free))
		if free > 0 {
			ginkgo.Skip("the old groups left a rack free, so this run cannot show the stall")
		}
		gomega.Consistently(func(g gomega.Gomega) {
			_, now := racksByGroup(g, tc, ns, lws.Name)
			g.Expect(now).To(gomega.Equal(bound))
		}, 20*time.Second, interval).Should(gomega.Succeed())
		gomega.Expect(tc.client.Get(tc.ctx, client.ObjectKeyFromObject(lws), lws)).To(gomega.Succeed())
		ginkgo.AddReportEntry("conditions while stalled", fmt.Sprintf("%v", lws.Status.Conditions))

		ginkgo.By("a new rack lets the rollout finish")
		tc.addRack(racks)
		ginkgo.DeferCleanup(tc.removeRack, racks)
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks-1)
			for _, podGroup := range listPodGroups(g, tc, ns) {
				spread, _, _ := unstructured.NestedSlice(podGroup.Object, "spec", "schedulingConstraints", "topologySpread")
				g.Expect(spread).To(gomega.Equal(wantedTopologySpread(lws.Name)))
			}
		}, 4*timeout, interval).Should(gomega.Succeed())
	})

	ginkgo.It("loses exclusive placement in a rollout under a scheduler that lost the feature gate", func() {
		lws := rollingLWS(ns, "downgrade", racks-1, 1, 0)
		gomega.Expect(tc.client.Create(tc.ctx, lws)).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks-1)
		}, timeout, interval).Should(gomega.Succeed())

		tc.startScheduler(spreadOff)
		ginkgo.DeferCleanup(tc.startScheduler, spreadOn)
		updateImage(tc, lws, newImage)
		// The rollout finishes, the PodGroups still carry the constraint, and
		// the groups are not exclusive any more.
		gomega.Eventually(func(g gomega.Gomega) {
			with, without := boundWithImage(g, tc, ns, newImage)
			g.Expect(with).To(gomega.Equal((racks - 1) * groupSize))
			g.Expect(without).To(gomega.BeZero())
		}, 3*timeout, interval).Should(gomega.Succeed())
		_, violations := observe(tc, recorder, ns, lws.Name, "after a rollout under a scheduler without the gate")
		gomega.Expect(violations).NotTo(gomega.BeEmpty())
		for _, podGroup := range listPodGroups(gomega.Default, tc, ns) {
			spread, _, _ := unstructured.NestedSlice(podGroup.Object, "spec", "schedulingConstraints", "topologySpread")
			gomega.Expect(spread).To(gomega.Equal(wantedTopologySpread(lws.Name)))
		}
		gomega.Expect(tc.client.Get(tc.ctx, client.ObjectKeyFromObject(lws), lws)).To(gomega.Succeed())
		ginkgo.AddReportEntry("conditions", fmt.Sprintf("%v", lws.Status.Conditions))
	})

	ginkgo.It("replaces a group that cannot start after NativeExclusivePlacement was disabled in LWS", func() {
		lws := rollingLWS(ns, "lws-off", racks-1, 0, 1)
		gomega.Expect(tc.client.Create(tc.ctx, lws)).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks-1)
		}, timeout, interval).Should(gomega.Succeed())

		setLWSGate := func(enabled bool) {
			gomega.Expect(utilfeature.DefaultMutableFeatureGate.SetFromMap(map[string]bool{string(features.NativeExclusivePlacement): enabled})).To(gomega.Succeed())
		}
		setLWSGate(false)
		ginkgo.DeferCleanup(setLWSGate, true)
		var updateErr error
		for range 20 {
			if updateErr = tc.client.Get(tc.ctx, client.ObjectKeyFromObject(lws), lws); updateErr != nil {
				break
			}
			lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Spec.Containers[0].Image = newImage
			if lws.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
				lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Spec.Containers[0].Image = newImage
			}
			if updateErr = tc.client.Update(tc.ctx, lws); updateErr == nil {
				break
			}
			time.Sleep(interval)
		}
		ginkgo.AddReportEntry("template update with the LWS gate off", fmt.Sprintf("update error: %v", updateErr))
		// Validation rejects the object it accepted with the gate on.
		gomega.Expect(updateErr).To(gomega.MatchError(gomega.ContainSubstring("cannot be combined with exclusive topology")))

		// Without any update the leader template now carries the exclusive
		// topology annotation, so the leader StatefulSet replaces a group. Its
		// PodGroup is a gang without the constraint, and the workers are held
		// back until the leader is scheduled, so the gang never forms.
		gomega.Eventually(func(g gomega.Gomega) {
			_, bound := racksByGroup(g, tc, ns, lws.Name)
			g.Expect(bound).To(gomega.Equal((racks - 2) * groupSize))
		}, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			_, bound := racksByGroup(g, tc, ns, lws.Name)
			g.Expect(bound).To(gomega.Equal((racks - 2) * groupSize))
		}, 30*time.Second, interval).Should(gomega.Succeed())
		observe(tc, recorder, ns, lws.Name, "after the LWS gate was disabled")
		gomega.Expect(tc.client.Get(tc.ctx, client.ObjectKeyFromObject(lws), lws)).To(gomega.Succeed())
		ginkgo.AddReportEntry("conditions", fmt.Sprintf("%v", lws.Status.Conditions))
	})
})
