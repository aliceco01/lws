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

// createCompositeHierarchy creates the objects of the mapping that KEP-6545
// describes for a LeaderWorkerSet: a root CompositePodGroup that is a gang of
// all replicas with a ChildGroups limit of 1 on the rack, and under it a gang
// PodGroup with its pods for each replica. LeaderWorkerSet does not build this
// hierarchy yet, so the spec creates it.
func createCompositeHierarchy(c *cluster, namespace, set string, replicas int) {
	root := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": schedulingv1beta1.SchemeGroupVersion.String(),
		"kind":       "CompositePodGroup",
		"metadata":   map[string]any{"name": set, "namespace": namespace},
		"spec": map[string]any{
			"workloadRef":      map[string]any{"workloadName": set, "templateName": "lws"},
			"schedulingPolicy": map[string]any{"gang": map[string]any{"minGroupCount": int64(replicas)}},
			"schedulingConstraints": map[string]any{"topologySpread": []any{map[string]any{
				"type":               "ChildGroups",
				"key":                rackKey,
				"maxGroupsPerDomain": int64(1),
			}}},
		},
	}}
	gomega.Expect(c.client.Create(c.ctx, root)).To(gomega.Succeed())
	spread, _, _ := unstructured.NestedSlice(root.Object, "spec", "schedulingConstraints", "topologySpread")
	gomega.Expect(spread).To(gomega.HaveLen(1), "the API server kept the ChildGroups constraint")

	for replica := range replicas {
		group := fmt.Sprintf("%s-%d", set, replica)
		podGroup := &schedulingv1beta1.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: group, Namespace: namespace},
			Spec: schedulingv1beta1.PodGroupSpec{
				ParentCompositePodGroupName: ptr.To(set),
				WorkloadRef:                 &schedulingv1beta1.WorkloadReference{WorkloadName: set, TemplateName: "replica"},
				SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
					Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: groupSize},
				},
			},
		}
		gomega.Expect(c.client.Create(c.ctx, podGroup)).To(gomega.Succeed())
		for i := range groupSize {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					// No LeaderWorkerSet labels: its pod webhook must not
					// take these pods for its own.
					Name:      fmt.Sprintf("%s-%d", group, i),
					Namespace: namespace,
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
	ginkgo.DeferCleanup(func() {
		gomega.Expect(client.IgnoreNotFound(c.client.DeleteAllOf(c.ctx, &schedulingv1beta1.PodGroup{}, client.InNamespace(namespace)))).To(gomega.Succeed())
		gomega.Expect(client.IgnoreNotFound(c.client.Delete(c.ctx, root))).To(gomega.Succeed())
	})
}

// Four replicas need four racks and three can take pods. The two mappings of
// exclusive placement admit the LeaderWorkerSet differently.
var _ = ginkgo.Describe("four replicas on three racks", func() {
	var ns string

	ginkgo.BeforeEach(func() {
		ns = newNamespace(tc)
		tc.setRackSchedulable(racks-1, false)
		ginkgo.DeferCleanup(tc.setRackSchedulable, racks-1, true)
	})

	ginkgo.It("starts three replicas with a gang and a PeerGroups limit per replica", func() {
		recorder := recordPlacements(tc, ns)
		lws := exclusiveGangLWS(ns, "peers", racks)
		gomega.Expect(tc.client.Create(tc.ctx, lws)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks-1)
		}, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks-1)
		}, 10*time.Second, interval).Should(gomega.Succeed())

		ginkgo.By("the fourth replica starts when its rack arrives")
		tc.setRackSchedulable(racks-1, true)
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks)
		}, timeout, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
	})

	ginkgo.It("starts no replica with a gang and a ChildGroups limit on a root CompositePodGroup", func() {
		recorder := recordPlacements(tc, ns)
		createCompositeHierarchy(tc, ns, "children", racks)

		gomega.Consistently(func(g gomega.Gomega) {
			_, bound := racksByGroup(g, tc, ns, "")
			g.Expect(bound).To(gomega.BeZero())
		}, 15*time.Second, interval).Should(gomega.Succeed())

		ginkgo.By("all four replicas start when the fourth rack arrives")
		tc.setRackSchedulable(racks-1, true)
		gomega.Eventually(func(g gomega.Gomega) {
			groups, bound := racksByGroup(g, tc, ns, "")
			g.Expect(bound).To(gomega.Equal(racks * groupSize))
			g.Expect(groups).To(gomega.HaveLen(racks))
		}, timeout, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
	})
})
