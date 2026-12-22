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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	sliceLabel   = "example.com/slice"
	setLabel     = "example.com/disaggregated-set"
	servingLabel = "example.com/disaggregated"

	prefillPods = 1
	decodePods  = 2
	slicePods   = prefillPods + decodePods
)

// createSlices creates the objects a DisaggregatedSet placement policy would
// map to: for each slice a CompositePodGroup that is a gang of its prefill and
// decode PodGroups and has a PeerGroups limit of 1 on the rack. PeerGroups
// places the slice in one rack, which is the co-location of ExclusiveSlice, and
// the selector decides which slices may not share it: those of the same set
// (ExclusiveSlice) or those of every set (ExclusiveTopology).
// DisaggregatedSet does not build this hierarchy yet, so the spec creates it.
func createSlices(c *cluster, namespace, set string, slices int, selector map[string]any) {
	for i := range slices {
		slice := fmt.Sprintf("%s-%d", set, i)
		root := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": schedulingv1beta1.SchemeGroupVersion.String(),
			"kind":       "CompositePodGroup",
			"metadata": map[string]any{
				"name":      slice,
				"namespace": namespace,
				"labels":    map[string]any{setLabel: set, servingLabel: "true"},
			},
			"spec": map[string]any{
				"workloadRef":      map[string]any{"workloadName": set, "templateName": "slice"},
				"schedulingPolicy": map[string]any{"gang": map[string]any{"minGroupCount": int64(2)}},
				"schedulingConstraints": map[string]any{"topologySpread": []any{map[string]any{
					"type":               "PeerGroups",
					"key":                rackKey,
					"maxGroupsPerDomain": int64(1),
					"groupSelector":      map[string]any{"matchLabels": selector},
				}}},
			},
		}}
		gomega.Expect(c.client.Create(c.ctx, root)).To(gomega.Succeed())
		spread, _, _ := unstructured.NestedSlice(root.Object, "spec", "schedulingConstraints", "topologySpread")
		gomega.Expect(spread).To(gomega.HaveLen(1), "the API server kept the PeerGroups constraint")
		ginkgo.DeferCleanup(func() {
			gomega.Expect(client.IgnoreNotFound(c.client.Delete(c.ctx, root))).To(gomega.Succeed())
		})

		for role, size := range map[string]int{"prefill": prefillPods, "decode": decodePods} {
			group := slice + "-" + role
			podGroup := &schedulingv1beta1.PodGroup{
				ObjectMeta: metav1.ObjectMeta{Name: group, Namespace: namespace},
				Spec: schedulingv1beta1.PodGroupSpec{
					ParentCompositePodGroupName: ptr.To(slice),
					WorkloadRef:                 &schedulingv1beta1.WorkloadReference{WorkloadName: set, TemplateName: role},
					SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
						Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: int32(size)},
					},
				},
			}
			gomega.Expect(c.client.Create(c.ctx, podGroup)).To(gomega.Succeed())
			for p := range size {
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("%s-%d", group, p),
						Namespace: namespace,
						Labels:    map[string]string{sliceLabel: slice, setLabel: set},
					},
					Spec: corev1.PodSpec{
						SchedulingGroup: &corev1.PodSchedulingGroup{PodGroupName: ptr.To(group)},
						Containers: []corev1.Container{{
							Name:      "main",
							Image:     oldImage,
							Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
						}},
					},
				}
				gomega.Expect(c.client.Create(c.ctx, pod)).To(gomega.Succeed())
			}
		}
	}
	ginkgo.DeferCleanup(func() {
		gomega.Expect(client.IgnoreNotFound(c.client.DeleteAllOf(c.ctx, &schedulingv1beta1.PodGroup{}, client.InNamespace(namespace)))).To(gomega.Succeed())
	})
}

// racksBySlice returns the racks of the bound pods of each slice.
func racksBySlice(g gomega.Gomega, c *cluster, namespace string) map[string]map[string]int {
	pods := &corev1.PodList{}
	g.Expect(c.client.List(c.ctx, pods, client.InNamespace(namespace))).To(gomega.Succeed())
	slices := map[string]map[string]int{}
	for _, pod := range pods.Items {
		if pod.Spec.NodeName == "" {
			continue
		}
		slice := pod.Labels[sliceLabel]
		if slices[slice] == nil {
			slices[slice] = map[string]int{}
		}
		slices[slice][rackOfNode(pod.Spec.NodeName)]++
	}
	return slices
}

// expectSlices expects wantSlices complete slices, each in one rack, and no
// rack with two slices for which sameScope holds.
func expectSlices(g gomega.Gomega, c *cluster, namespace string, wantSlices int, sameScope func(a, b string) bool) {
	slices := racksBySlice(g, c, namespace)
	g.Expect(slices).To(gomega.HaveLen(wantSlices), "slices %v", slices)
	byRack := map[string][]string{}
	for slice, sliceRacks := range slices {
		g.Expect(sliceRacks).To(gomega.HaveLen(1), "slice %s spans racks %v", slice, sliceRacks)
		for rack, pods := range sliceRacks {
			g.Expect(pods).To(gomega.Equal(slicePods), "slice %s", slice)
			for _, other := range byRack[rack] {
				g.Expect(sameScope(slice, other)).To(gomega.BeFalse(), "slices %s and %s share %s", slice, other, rack)
			}
			byRack[rack] = append(byRack[rack], slice)
		}
	}
}

// The slice of a DisaggregatedSet is a prefill group and a decode group that
// hand the KV cache to each other, so the placement unit has two levels.
var _ = ginkgo.Describe("slices of prefill and decode groups", func() {
	var ns string

	ginkgo.BeforeEach(func() {
		ns = newNamespace(tc)
	})

	sameSet := func(a, b string) bool { return a[:len(a)-2] == b[:len(b)-2] }
	anySet := func(a, b string) bool { return true }

	ginkgo.It("keeps a slice in one rack and the slices of a set in racks of their own", func() {
		createSlices(tc, ns, "first", 3, map[string]any{setLabel: "first"})
		createSlices(tc, ns, "other", 3, map[string]any{setLabel: "other"})

		// Six slices on four racks only fit when the two sets share racks.
		gomega.Eventually(func(g gomega.Gomega) {
			expectSlices(g, tc, ns, 6, sameSet)
		}, timeout, interval).Should(gomega.Succeed())
	})

	ginkgo.It("gives a rack to one slice across sets", func() {
		createSlices(tc, ns, "first", 3, map[string]any{servingLabel: "true"})
		createSlices(tc, ns, "other", 3, map[string]any{servingLabel: "true"})

		gomega.Eventually(func(g gomega.Gomega) {
			expectSlices(g, tc, ns, racks, anySet)
		}, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			expectSlices(g, tc, ns, racks, anySet)
		}, 10*time.Second, interval).Should(gomega.Succeed())
	})

	ginkgo.It("starts a slice only when a rack can hold both roles", func() {
		// One node per rack stays schedulable and holds two pods, so no rack
		// fits the three pods of a slice.
		for rack := range racks {
			gomega.Eventually(func(g gomega.Gomega) {
				node := &corev1.Node{}
				g.Expect(tc.client.Get(tc.ctx, client.ObjectKey{Name: nodeName(rack, 1)}, node)).To(gomega.Succeed())
				node.Spec.Unschedulable = true
				g.Expect(tc.client.Update(tc.ctx, node)).To(gomega.Succeed())
			}, timeout, interval).Should(gomega.Succeed())
		}
		ginkgo.DeferCleanup(func() {
			for rack := range racks {
				tc.setRackSchedulable(rack, true)
			}
		})
		filler := func(rack int) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("filler-%d", rack), Namespace: ns, Labels: map[string]string{sliceLabel: "filler"}},
				Spec: corev1.PodSpec{
					NodeName: nodeName(rack, 0),
					Containers: []corev1.Container{{
						Name:      "main",
						Image:     oldImage,
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")}},
					}},
				},
			}
		}
		for rack := range racks {
			gomega.Expect(tc.client.Create(tc.ctx, filler(rack))).To(gomega.Succeed())
		}

		createSlices(tc, ns, "first", 1, map[string]any{setLabel: "first"})
		gomega.Consistently(func(g gomega.Gomega) {
			slices := racksBySlice(g, tc, ns)
			g.Expect(slices).NotTo(gomega.HaveKey("first-0"), "no role of the slice starts alone")
		}, 15*time.Second, interval).Should(gomega.Succeed())

		ginkgo.By("a rack gets room for the whole slice")
		tc.setRackSchedulable(2, true)
		gomega.Eventually(func(g gomega.Gomega) {
			slices := racksBySlice(g, tc, ns)
			g.Expect(slices["first-0"]).To(gomega.Equal(map[string]int{rackName(2): slicePods}))
		}, timeout, interval).Should(gomega.Succeed())
	})
})
