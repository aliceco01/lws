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
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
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

// newNamespace creates a namespace whose LeaderWorkerSets and pods are removed
// when the spec ends.
func newNamespace(c *cluster) string {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "native-placement-"}}
	gomega.Expect(c.client.Create(c.ctx, ns)).To(gomega.Succeed())
	ginkgo.DeferCleanup(func() {
		gomega.Expect(c.client.DeleteAllOf(c.ctx, &leaderworkerset.LeaderWorkerSet{}, client.InNamespace(ns.Name))).To(gomega.Succeed())
		gomega.Expect(c.client.DeleteAllOf(c.ctx, &corev1.Pod{}, client.InNamespace(ns.Name))).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			pods := &corev1.PodList{}
			g.Expect(c.client.List(c.ctx, pods, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(pods.Items).To(gomega.BeEmpty())
		}, 2*timeout, interval).Should(gomega.Succeed())
	})
	return ns.Name
}

func rackOfNode(node string) string {
	if i := strings.Index(node, "-node-"); i > 0 {
		return node[:i]
	}
	return node
}

// podGroupOf returns the PodGroup of a pod, or its group index for a pod that
// is not scheduled as part of one.
func podGroupOf(pod *corev1.Pod) string {
	if group := pod.Spec.SchedulingGroup; group != nil && group.PodGroupName != nil {
		return *group.PodGroupName
	}
	return pod.Labels[leaderworkerset.GroupIndexLabelKey]
}

// racksByGroup returns, for each group of the set, the racks of its bound pods
// and the number of them. Without a set it covers the namespace.
func racksByGroup(g gomega.Gomega, c *cluster, namespace, set string) (map[string]map[string]int, int) {
	pods := &corev1.PodList{}
	opts := []client.ListOption{client.InNamespace(namespace)}
	if set != "" {
		opts = append(opts, client.MatchingLabels{leaderworkerset.SetNameLabelKey: set})
	}
	g.Expect(c.client.List(c.ctx, pods, opts...)).To(gomega.Succeed())
	groups := map[string]map[string]int{}
	bound := 0
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Spec.NodeName == "" {
			continue
		}
		group := podGroupOf(pod)
		if groups[group] == nil {
			groups[group] = map[string]int{}
		}
		groups[group][rackOfNode(pod.Spec.NodeName)]++
		bound++
	}
	return groups, bound
}

// expectExclusiveRacks expects wantGroups complete groups, each in one rack
// that no other group of the set uses.
func expectExclusiveRacks(g gomega.Gomega, c *cluster, lws *leaderworkerset.LeaderWorkerSet, wantGroups int) {
	groups, bound := racksByGroup(g, c, lws.Namespace, lws.Name)
	g.Expect(bound).To(gomega.Equal(wantGroups*groupSize), "bound pods, groups %v", groups)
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

func updateImage(c *cluster, lws *leaderworkerset.LeaderWorkerSet, image string) {
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(c.client.Get(c.ctx, client.ObjectKeyFromObject(lws), lws)).To(gomega.Succeed())
		lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Spec.Containers[0].Image = image
		if lws.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
			lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Spec.Containers[0].Image = image
		}
		g.Expect(c.client.Update(c.ctx, lws)).To(gomega.Succeed())
	}, timeout, interval).Should(gomega.Succeed())
}

// boundWithImage returns the number of bound pods of the namespace that run
// the image and the number that run another one.
func boundWithImage(g gomega.Gomega, c *cluster, namespace, image string) (int, int) {
	pods := &corev1.PodList{}
	g.Expect(c.client.List(c.ctx, pods, client.InNamespace(namespace))).To(gomega.Succeed())
	with, without := 0, 0
	for _, pod := range pods.Items {
		switch {
		case pod.Spec.NodeName == "":
		case pod.Spec.Containers[0].Image == image:
			with++
		default:
			without++
		}
	}
	return with, without
}

// expectRolledOut expects every pod of the set to run the image in replicas
// exclusive groups, and the PodGroups of replaced groups to be gone.
func expectRolledOut(g gomega.Gomega, c *cluster, lws *leaderworkerset.LeaderWorkerSet, image string, replicas int) {
	pods := &corev1.PodList{}
	g.Expect(c.client.List(c.ctx, pods, client.InNamespace(lws.Namespace))).To(gomega.Succeed())
	g.Expect(pods.Items).To(gomega.HaveLen(replicas * groupSize))
	for _, pod := range pods.Items {
		g.Expect(pod.Spec.Containers[0].Image).To(gomega.Equal(image), "pod %s", pod.Name)
	}
	expectExclusiveRacks(g, c, lws, replicas)
	podGroups := &schedulingv1beta1.PodGroupList{}
	g.Expect(c.client.List(c.ctx, podGroups, client.InNamespace(lws.Namespace))).To(gomega.Succeed())
	g.Expect(podGroups.Items).To(gomega.HaveLen(replicas))
}

func listPodGroups(g gomega.Gomega, c *cluster, namespace string) []unstructured.Unstructured {
	podGroups := &unstructured.UnstructuredList{}
	podGroups.SetGroupVersionKind(schedulingv1beta1.SchemeGroupVersion.WithKind("PodGroupList"))
	g.Expect(c.client.List(c.ctx, podGroups, client.InNamespace(namespace))).To(gomega.Succeed())
	return podGroups.Items
}

func wantedTopologySpread(set string) []any {
	return []any{map[string]any{
		"type":               "PeerGroups",
		"key":                rackKey,
		"maxGroupsPerDomain": int64(1),
		"groupSelector": map[string]any{"matchLabels": map[string]any{
			leaderworkerset.SetNameLabelKey:           set,
			schedulerprovider.SchedulingLevelLabelKey: string(schedulerprovider.SchedulingModeReplica),
		}},
	}}
}

// placementRecorder follows every change of the pods of a namespace and
// records each state in which exclusive placement does not hold: a group with
// pods in two racks, or two groups of one set with pods in the same rack. A
// pod counts from the moment it is bound until it is deleted, so terminating
// pods count. It watches, so no state between two polls is missed.
type placementRecorder struct {
	mu           sync.Mutex
	pods         map[types.UID]placedPod
	violations   map[string]time.Time
	maxGroups    int
	maxRevisions int
}

type placedPod struct {
	name, set, group, revision, rack string
}

func recordPlacements(c *cluster, namespace string) *placementRecorder {
	r := &placementRecorder{pods: map[types.UID]placedPod{}, violations: map[string]time.Time{}}
	w, err := c.client.Watch(c.ctx, &corev1.PodList{}, client.InNamespace(namespace))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(w.Stop)
	go func() {
		for event := range w.ResultChan() {
			if pod, ok := event.Object.(*corev1.Pod); ok {
				r.observe(event.Type, pod)
			}
		}
	}()
	return r
}

func (r *placementRecorder) observe(eventType watch.EventType, pod *corev1.Pod) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if eventType == watch.Deleted || pod.Spec.NodeName == "" {
		delete(r.pods, pod.UID)
	} else {
		r.pods[pod.UID] = placedPod{
			name:     pod.Name,
			set:      pod.Labels[leaderworkerset.SetNameLabelKey],
			group:    podGroupOf(pod),
			revision: pod.Labels[leaderworkerset.RevisionKey],
			rack:     rackOfNode(pod.Spec.NodeName),
		}
	}
	groupRacks := map[string]map[string]bool{}
	rackGroups := map[string]map[string]bool{}
	revisions := map[string]bool{}
	for _, placed := range r.pods {
		group := placed.set + "/" + placed.group
		rack := placed.set + "/" + placed.rack
		if groupRacks[group] == nil {
			groupRacks[group] = map[string]bool{}
		}
		groupRacks[group][placed.rack] = true
		if rackGroups[rack] == nil {
			rackGroups[rack] = map[string]bool{}
		}
		rackGroups[rack][placed.group] = true
		revisions[placed.revision] = true
	}
	r.maxGroups = max(r.maxGroups, len(groupRacks))
	r.maxRevisions = max(r.maxRevisions, len(revisions))
	for group, racks := range groupRacks {
		if len(racks) > 1 {
			r.violation(fmt.Sprintf("group %s has pods in racks %v", group, keys(racks)))
		}
	}
	for rack, groups := range rackGroups {
		if len(groups) > 1 {
			r.violation(fmt.Sprintf("rack %s has pods of groups %v", rack, keys(groups)))
		}
	}
}

func (r *placementRecorder) violation(message string) {
	if _, seen := r.violations[message]; !seen {
		r.violations[message] = time.Now()
	}
}

func (r *placementRecorder) snapshot() (violations []string, maxGroups, maxRevisions int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return keys(r.violations), r.maxGroups, r.maxRevisions
}

func (r *placementRecorder) expectNoViolations() {
	violations, _, _ := r.snapshot()
	gomega.ExpectWithOffset(1, violations).To(gomega.BeEmpty(), "states that broke exclusive placement")
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

var _ = ginkgo.Describe("exclusive placement enforced by kube-scheduler", func() {
	var ns string

	ginkgo.BeforeEach(func() {
		ns = newNamespace(tc)
	})

	ginkgo.It("places each gang in a rack of its own without pod affinity", func() {
		recorder := recordPlacements(tc, ns)
		lws := exclusiveGangLWS(ns, "gang", 3)
		gomega.Expect(tc.client.Create(tc.ctx, lws)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, 3)
		}, timeout, interval).Should(gomega.Succeed())

		pods := &corev1.PodList{}
		gomega.Expect(tc.client.List(tc.ctx, pods, client.InNamespace(ns))).To(gomega.Succeed())
		for _, pod := range pods.Items {
			gomega.Expect(pod.Annotations).NotTo(gomega.HaveKey(leaderworkerset.ExclusiveKeyAnnotationKey))
			gomega.Expect(pod.Spec.Affinity).To(gomega.BeNil())
			gomega.Expect(pod.Spec.NodeSelector).NotTo(gomega.HaveKey(rackKey))
		}
		podGroups := listPodGroups(gomega.Default, tc, ns)
		gomega.Expect(podGroups).To(gomega.HaveLen(3))
		for _, podGroup := range podGroups {
			spread, _, err := unstructured.NestedSlice(podGroup.Object, "spec", "schedulingConstraints", "topologySpread")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(spread).To(gomega.Equal(wantedTopologySpread(lws.Name)))
		}
		recorder.expectNoViolations()
	})

	ginkgo.It("lets another LeaderWorkerSet share the racks", func() {
		recorder := recordPlacements(tc, ns)
		first := exclusiveGangLWS(ns, "first", 3)
		second := exclusiveGangLWS(ns, "second", 3)
		gomega.Expect(tc.client.Create(tc.ctx, first)).To(gomega.Succeed())
		gomega.Expect(tc.client.Create(tc.ctx, second)).To(gomega.Succeed())

		// Six groups on four racks only fit when the two sets share racks.
		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, first, 3)
			expectExclusiveRacks(g, tc, second, 3)
		}, timeout, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
	})

	ginkgo.It("keeps the whole group pending when no rack is free", func() {
		recorder := recordPlacements(tc, ns)
		lws := exclusiveGangLWS(ns, "full", racks+1)
		gomega.Expect(tc.client.Create(tc.ctx, lws)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks)
			pods := &corev1.PodList{}
			g.Expect(tc.client.List(tc.ctx, pods, client.InNamespace(ns))).To(gomega.Succeed())
			g.Expect(pods.Items).To(gomega.HaveLen((racks + 1) * groupSize))
		}, timeout, interval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			expectExclusiveRacks(g, tc, lws, racks)
		}, 10*time.Second, interval).Should(gomega.Succeed())
		recorder.expectNoViolations()
	})
})
