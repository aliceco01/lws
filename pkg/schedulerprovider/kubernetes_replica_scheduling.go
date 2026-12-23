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

package schedulerprovider

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
	podutils "sigs.k8s.io/lws/pkg/utils/pod"
)

// ReplicaScheduling is what kube-scheduler reported for the PodGroups of one
// replica. The zero value reports nothing, and callers keep their pod-based
// checks.
type ReplicaScheduling struct {
	podGroups map[string]podGroupScheduling
}

// podGroupScheduling is what kube-scheduler reported for one PodGroup.
type podGroupScheduling struct {
	// unschedulable means kube-scheduler tried to place the PodGroup for the
	// first time and failed, so none of its members is placed.
	unschedulable bool
	// scheduledSince is when PodGroupInitiallyScheduled turned True, if that
	// means that kube-scheduler had assumed every member of the PodGroup. It is
	// nil otherwise.
	scheduledSince *metav1.Time
}

// ReplicaScheduling reads through the cached client what kube-scheduler
// reported for the PodGroups of the replica of leaderPod: the replica
// PodGroup in replica mode, and the leader and worker PodGroups in role mode.
// Each incarnation of a group gets new PodGroups, so their
// PodGroupInitiallyScheduled condition describes the current members.
//
// The whole-LWS PodGroup spans replicas and stays initially scheduled after
// its first placement, so it reports nothing about a replica. Neither do
// PodGroups that leaderPod does not reference, for example when it was admitted
// with another scheduling level.
func (p *KubernetesProvider) ReplicaScheduling(ctx context.Context, lws *leaderworkerset.LeaderWorkerSet, leaderPod *corev1.Pod) (ReplicaScheduling, error) {
	ref := leaderPod.Spec.SchedulingGroup
	if ref == nil || ref.PodGroupName == nil || lws.Spec.Scheduling == nil {
		return ReplicaScheduling{}, nil
	}
	if mode, err := SchedulingModeFor(lws); err == nil && mode == SchedulingModeLWS {
		return ReplicaScheduling{}, nil
	}
	// A leader pod that leaderPodGroups rejects has no PodGroups of its own
	// to read.
	groups, err := leaderPodGroups(ctx, lws, leaderPod)
	if err != nil || len(groups) == 0 {
		return ReplicaScheduling{}, nil
	}
	// The names are derived as the pod webhook derives them. The leader pod's
	// own reference confirms the derivation before the worker PodGroup is
	// trusted.
	leaderGroup := false
	for _, group := range groups {
		if group.templateName != workerWorkloadTemplateName && group.name == *ref.PodGroupName {
			leaderGroup = true
		}
	}
	if !leaderGroup {
		return ReplicaScheduling{}, nil
	}
	size := groupSize(ctx, lws, leaderPod)
	scheduling := ReplicaScheduling{podGroups: make(map[string]podGroupScheduling, len(groups))}
	for _, group := range groups {
		podGroup := &schedulingv1beta1.PodGroup{}
		if err := p.client.Get(ctx, types.NamespacedName{Namespace: lws.Namespace, Name: group.name}, podGroup); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return ReplicaScheduling{}, fmt.Errorf("get PodGroup %s/%s: %w", lws.Namespace, group.name, err)
		}
		scheduling.podGroups[group.name] = replicaPodGroupScheduling(podGroup, leafMembership(group.templateName, size))
	}
	return scheduling, nil
}

// replicaPodGroupScheduling reads a per-replica PodGroup, which has members
// pods. kube-scheduler sets PodGroupInitiallyScheduled to False with reason
// Unschedulable when it cannot place the PodGroup, and to True right after it
// assumes the members of an admitted one, before their Bindings are written.
// True never reverts.
func replicaPodGroupScheduling(podGroup *schedulingv1beta1.PodGroup, members int32) podGroupScheduling {
	var scheduling podGroupScheduling
	initially := apimeta.FindStatusCondition(podGroup.Status.Conditions, schedulingv1beta1.PodGroupInitiallyScheduled)
	if initially != nil && initially.Status == metav1.ConditionFalse && initially.Reason == schedulingv1beta1.PodGroupReasonUnschedulable {
		scheduling.unschedulable = true
	}
	if initially != nil && initially.Status == metav1.ConditionTrue && requiresEveryMember(podGroup, members) {
		scheduling.scheduledSince = &initially.LastTransitionTime
	}
	return scheduling
}

// requiresEveryMember reports whether podGroup, which has members pods, counts
// as scheduled only when all of them are assumed or bound. kube-scheduler
// admits a gang once minCount members are assumed and a basic PodGroup once
// one is. LWS requires every member in role mode, but in replica mode a gang
// minCount can be lower than the group size.
func requiresEveryMember(podGroup *schedulingv1beta1.PodGroup, members int32) bool {
	required := int32(1)
	if gang := podGroup.Spec.SchedulingPolicy.Gang; gang != nil {
		required = gang.MinCount
	}
	return members >= 1 && required == members
}

// Unschedulable reports whether kube-scheduler could not place a PodGroup of
// the replica, which covers a worker gang in role mode whose leader is placed.
// A PodGroup that kube-scheduler has not tried to place is not unschedulable.
func (s ReplicaScheduling) Unschedulable() bool {
	for _, group := range s.podGroups {
		if group.unschedulable {
			return true
		}
	}
	return false
}

// PodGroupUnschedulable reports whether kube-scheduler could not place the
// PodGroup of pod, a member of the replica.
func (s ReplicaScheduling) PodGroupUnschedulable(pod *corev1.Pod) bool {
	group, ok := s.podGroupOf(pod)
	return ok && group.unschedulable
}

// StaleUnschedulable reports whether pod, a member of the replica, is in the
// assume-to-bind window: kube-scheduler assumed every member of its PodGroup
// at a time that is not before the pod's PodScheduled=False condition.
// kube-scheduler does not clear that condition when it assumes the pod, only
// the Binding replaces it. A member marked later, such as a replacement that
// cannot be placed, is not covered.
//
// If every Binding then fails, kube-scheduler forgets the members and retries
// while PodGroupInitiallyScheduled stays True and the pod keeps its
// PodScheduled=False, so a member that cannot be placed again is still treated
// as being bound.
func (s ReplicaScheduling) StaleUnschedulable(pod *corev1.Pod) bool {
	group, ok := s.podGroupOf(pod)
	if !ok || group.scheduledSince == nil || !podutils.PodUnschedulable(*pod) {
		return false
	}
	_, scheduled := podutils.GetPodCondition(&pod.Status, corev1.PodScheduled)
	// Both times come from kube-scheduler, which marks the pod and the
	// PodGroup, so they share a clock.
	return !scheduled.LastTransitionTime.After(group.scheduledSince.Time)
}

func (s ReplicaScheduling) podGroupOf(pod *corev1.Pod) (podGroupScheduling, bool) {
	if pod.Spec.SchedulingGroup == nil || pod.Spec.SchedulingGroup.PodGroupName == nil {
		return podGroupScheduling{}, false
	}
	group, ok := s.podGroups[*pod.Spec.SchedulingGroup.PodGroupName]
	return group, ok
}
