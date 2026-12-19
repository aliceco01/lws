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
	"os"
	"strconv"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
	"sigs.k8s.io/lws/pkg/schedulerprovider"
	"sigs.k8s.io/lws/test/wrappers"
)

const groupSize = 3

func exclusiveGangLWS(namespace, name string, replicas int) *leaderworkerset.LeaderWorkerSet {
	lws := wrappers.BuildLeaderWorkerSet(namespace).Name(name).Replica(replicas).Size(groupSize).Obj()
	lws.Spec.Scheduling = &leaderworkerset.LeaderWorkerSetScheduling{}
	lws.Spec.PlacementPolicy = &leaderworkerset.PlacementPolicy{
		Type:     leaderworkerset.PlacementExclusiveTopology,
		Topology: rackKey,
	}
	requests := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
	templates := []*corev1.PodTemplateSpec{&lws.Spec.LeaderWorkerTemplate.WorkerTemplate}
	if lws.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
		templates = append(templates, lws.Spec.LeaderWorkerTemplate.LeaderTemplate)
	}
	for _, template := range templates {
		for i := range template.Spec.Containers {
			template.Spec.Containers[i].Resources.Requests = requests
		}
	}
	return lws
}

// racksByGroup returns, for each group index of lws, the racks of its bound
// pods and the number of them.
func racksByGroup(g gomega.Gomega, lws *leaderworkerset.LeaderWorkerSet) (map[string]map[string]int, int) {
	pods := &corev1.PodList{}
	g.Expect(k8sClient.List(ctx, pods, client.InNamespace(lws.Namespace), client.MatchingLabels{leaderworkerset.SetNameLabelKey: lws.Name})).To(gomega.Succeed())
	groups := map[string]map[string]int{}
	bound := 0
	for _, pod := range pods.Items {
		if pod.Spec.NodeName == "" {
			continue
		}
		node := &corev1.Node{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, node)).To(gomega.Succeed())
		group := pod.Labels[leaderworkerset.GroupIndexLabelKey]
		if groups[group] == nil {
			groups[group] = map[string]int{}
		}
		groups[group][node.Labels[rackKey]]++
		bound++
	}
	return groups, bound
}

// expectExclusiveRacks expects wantGroups complete groups, each in one rack
// that no other group of lws uses.
func expectExclusiveRacks(g gomega.Gomega, lws *leaderworkerset.LeaderWorkerSet, wantGroups int) {
	groups, bound := racksByGroup(g, lws)
	g.Expect(bound).To(gomega.Equal(wantGroups * groupSize))
	g.Expect(groups).To(gomega.HaveLen(wantGroups))
	used := map[string]string{}
	for group, racks := range groups {
		g.Expect(racks).To(gomega.HaveLen(1), "group %s spans racks %v", group, racks)
		for rack, pods := range racks {
			g.Expect(pods).To(gomega.Equal(groupSize), "group %s", group)
			g.Expect(used).NotTo(gomega.HaveKey(rack), "groups %s and %s share %s", group, used[rack], rack)
			used[rack] = group
		}
	}
}

var _ = ginkgo.Describe("exclusive placement enforced by kube-scheduler", func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "native-placement-"}}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
	})

	ginkgo.AfterEach(func() {
		gomega.Expect(k8sClient.DeleteAllOf(ctx, &leaderworkerset.LeaderWorkerSet{}, client.InNamespace(ns.Name))).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			pods := &corev1.PodList{}
			g.Expect(k8sClient.List(ctx, pods, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(pods.Items).To(gomega.BeEmpty())
		}, timeout, interval).Should(gomega.Succeed())
	})

	ginkgo.It("places each gang in a rack of its own without pod affinity", func() {
		lws := exclusiveGangLWS(ns.Name, "gang", 3)
		gomega.Expect(k8sClient.Create(ctx, lws)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, lws, 3)
		}, timeout, interval).Should(gomega.Succeed())

		pods := &corev1.PodList{}
		gomega.Expect(k8sClient.List(ctx, pods, client.InNamespace(ns.Name))).To(gomega.Succeed())
		for _, pod := range pods.Items {
			gomega.Expect(pod.Annotations).NotTo(gomega.HaveKey(leaderworkerset.ExclusiveKeyAnnotationKey))
			gomega.Expect(pod.Spec.Affinity).To(gomega.BeNil())
			gomega.Expect(pod.Spec.NodeSelector).NotTo(gomega.HaveKey(rackKey))
		}

		podGroups := &unstructured.UnstructuredList{}
		podGroups.SetGroupVersionKind(schedulingv1beta1.SchemeGroupVersion.WithKind("PodGroupList"))
		gomega.Expect(k8sClient.List(ctx, podGroups, client.InNamespace(ns.Name))).To(gomega.Succeed())
		gomega.Expect(podGroups.Items).To(gomega.HaveLen(3))
		for _, podGroup := range podGroups.Items {
			spread, _, err := unstructured.NestedSlice(podGroup.Object, "spec", "schedulingConstraints", "topologySpread")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(spread).To(gomega.Equal([]any{map[string]any{
				"type":               "PeerGroups",
				"key":                rackKey,
				"maxGroupsPerDomain": int64(1),
				"groupSelector": map[string]any{"matchLabels": map[string]any{
					leaderworkerset.SetNameLabelKey:           lws.Name,
					schedulerprovider.SchedulingLevelLabelKey: string(schedulerprovider.SchedulingModeReplica),
				}},
			}}))
		}
	})

	ginkgo.It("lets another LeaderWorkerSet share the racks", func() {
		first := exclusiveGangLWS(ns.Name, "first", 3)
		second := exclusiveGangLWS(ns.Name, "second", 3)
		gomega.Expect(k8sClient.Create(ctx, first)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, second)).To(gomega.Succeed())

		// Six groups on four racks only fit when the two sets share racks.
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, first, 3)
			expectExclusiveRacks(g, second, 3)
		}, timeout, interval).Should(gomega.Succeed())
	})

	ginkgo.It("keeps the whole group pending when no rack is free", func() {
		lws := exclusiveGangLWS(ns.Name, "full", racks+1)
		gomega.Expect(k8sClient.Create(ctx, lws)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, lws, racks)
			pods := &corev1.PodList{}
			g.Expect(k8sClient.List(ctx, pods, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(pods.Items).To(gomega.HaveLen((racks + 1) * groupSize))
		}, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			expectExclusiveRacks(g, lws, racks)
		}, 10*time.Second, interval).Should(gomega.Succeed())

	})
	ginkgo.It("keeps the placement through a rolling update", func() {
		lws := exclusiveGangLWS(ns.Name, "rollout", 3)
		gomega.Expect(k8sClient.Create(ctx, lws)).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, lws, 3)
		}, timeout, interval).Should(gomega.Succeed())

		const image = "registry.k8s.io/pause:rollout"
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(lws), lws)).To(gomega.Succeed())
			lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Spec.Containers[0].Image = image
			if lws.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
				lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Spec.Containers[0].Image = image
			}
			g.Expect(k8sClient.Update(ctx, lws)).To(gomega.Succeed())
		}, timeout, interval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			pods := &corev1.PodList{}
			g.Expect(k8sClient.List(ctx, pods, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(pods.Items).To(gomega.HaveLen(3 * groupSize))
			for _, pod := range pods.Items {
				g.Expect(pod.Spec.Containers[0].Image).To(gomega.Equal(image), "pod %s", pod.Name)
			}
			expectExclusiveRacks(g, lws, 3)
			podGroups := &schedulingv1beta1.PodGroupList{}
			g.Expect(k8sClient.List(ctx, podGroups, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(podGroups.Items).To(gomega.HaveLen(3))
		}, 3*timeout, interval).Should(gomega.Succeed())
	})

	// Set LWS_NATIVE_PLACEMENT_SCALE to the number of groups to time how long
	// the groups of one LeaderWorkerSet take to be bound with each
	// implementation of exclusive placement. The native one schedules gangs,
	// the pod affinity one cannot.
	ginkgo.It("reports the time to place the groups of a large LeaderWorkerSet", func() {
		replicas, _ := strconv.Atoi(os.Getenv("LWS_NATIVE_PLACEMENT_SCALE"))
		if replicas == 0 {
			ginkgo.Skip("LWS_NATIVE_PLACEMENT_SCALE is not set")
		}
		for rack := racks; rack < replicas+replicas/5; rack++ {
			for i := range nodesPerRack {
				name := fmt.Sprintf("rack-%d-node-%d", rack, i)
				createNode(name, fmt.Sprintf("rack-%d", rack))
				ginkgo.DeferCleanup(func() {
					gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(gomega.Succeed())
				})
			}
		}

		measure := func(name string, native bool) time.Duration {
			lws := exclusiveGangLWS(ns.Name, name, replicas)
			if !native {
				lws.Spec.Scheduling = nil
			}
			start := time.Now()
			gomega.Expect(k8sClient.Create(ctx, lws)).To(gomega.Succeed())
			gomega.Eventually(func(g gomega.Gomega) {
				expectExclusiveRacks(g, lws, replicas)
			}, 10*timeout, 100*time.Millisecond).Should(gomega.Succeed())
			elapsed := time.Since(start)
			gomega.Expect(k8sClient.Delete(ctx, lws)).To(gomega.Succeed())
			gomega.Eventually(func(g gomega.Gomega) {
				pods := &corev1.PodList{}
				g.Expect(k8sClient.List(ctx, pods, client.InNamespace(ns.Name))).To(gomega.Succeed())
				g.Expect(pods.Items).To(gomega.BeEmpty())
			}, 10*timeout, interval).Should(gomega.Succeed())
			return elapsed
		}
		for run := range 3 {
			native := measure(fmt.Sprintf("native-%d", run), true)
			affinity := measure(fmt.Sprintf("affinity-%d", run), false)
			ginkgo.AddReportEntry(fmt.Sprintf("run %d, %d groups of %d pods", run, replicas, groupSize),
				fmt.Sprintf("topologySpread with gang %s, pod affinity without gang %s", native.Round(10*time.Millisecond), affinity.Round(10*time.Millisecond)))
		}
	})
})
