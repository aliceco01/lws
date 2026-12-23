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
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

var (
	// testAdmittedAt is when kube-scheduler last changed PodGroupInitiallyScheduled
	// on the PodGroups of these tests.
	testAdmittedAt       = metav1.NewTime(time.Date(2026, time.December, 1, 10, 0, 0, 0, time.UTC))
	testBeforeAdmission  = metav1.NewTime(testAdmittedAt.Add(-time.Minute))
	testAfterAdmission   = metav1.NewTime(testAdmittedAt.Add(time.Minute))
	testRoleSchedulingFn = func(lws *leaderworkerset.LeaderWorkerSet) {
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
	}
	testWholeLWSSchedulingFn = func(lws *leaderworkerset.LeaderWorkerSet) {
		lws.Spec.Scheduling = &leaderworkerset.LeaderWorkerSetScheduling{
			SchedulingPolicy: &schedulingv1alpha3.WorkloadCompositePodGroupSchedulingPolicy{Gang: &schedulingv1alpha3.WorkloadCompositePodGroupGangSchedulingPolicy{}},
		}
	}
)

// webhookAdmittedGroup gives leader, the leader pod of a group of lws, and one
// of its workers the PodGroup references that the pod webhook gives them.
func webhookAdmittedGroup(t *testing.T, lws *leaderworkerset.LeaderWorkerSet, leader *corev1.Pod) (*corev1.Pod, *corev1.Pod) {
	t.Helper()
	webhook := NewKubernetesProvider(nil)
	if leader.Annotations == nil {
		leader.Annotations = map[string]string{
			WorkloadSchedulingAnnotationKey: WorkloadSchedulingValue(lws),
			WorkloadNameAnnotationKey:       KubernetesWorkloadName(lws),
		}
	}
	leader.Annotations[leaderworkerset.SizeAnnotationKey] = strconv.Itoa(int(*lws.Spec.LeaderWorkerTemplate.Size))
	require.NoError(t, webhook.InjectPodGroupMetadata(leader))
	worker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      leader.Name + "-1",
			Namespace: lws.Namespace,
			Labels: map[string]string{
				leaderworkerset.SetNameLabelKey:     lws.Name,
				leaderworkerset.GroupIndexLabelKey:  leader.Labels[leaderworkerset.GroupIndexLabelKey],
				leaderworkerset.WorkerIndexLabelKey: "1",
				leaderworkerset.RevisionKey:         leader.Labels[leaderworkerset.RevisionKey],
			},
			// The worker StatefulSet template carries the workload name of the leader pod.
			Annotations: map[string]string{
				WorkloadSchedulingAnnotationKey: leader.Annotations[WorkloadSchedulingAnnotationKey],
				WorkloadNameAnnotationKey:       leader.Annotations[WorkloadNameAnnotationKey],
			},
		},
	}
	require.NoError(t, webhook.InjectPodGroupMetadata(worker))
	return leader, worker
}

// testPodGroup returns a PodGroup with a gang policy, or a basic one when
// minCount is nil.
func testPodGroup(namespace, name string, minCount *int32, conditions ...metav1.Condition) *schedulingv1beta1.PodGroup {
	group := &schedulingv1beta1.PodGroup{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
	if minCount == nil {
		group.Spec.SchedulingPolicy.Basic = &schedulingv1beta1.BasicSchedulingPolicy{}
	} else {
		group.Spec.SchedulingPolicy.Gang = &schedulingv1beta1.GangSchedulingPolicy{MinCount: *minCount}
	}
	group.Status.Conditions = conditions
	return group
}

func testInitiallyScheduled(status metav1.ConditionStatus, reason string) metav1.Condition {
	return metav1.Condition{Type: schedulingv1beta1.PodGroupInitiallyScheduled, Status: status, Reason: reason, LastTransitionTime: testAdmittedAt}
}

func testMarkUnschedulable(pod *corev1.Pod, at metav1.Time) {
	pod.Status.Phase = corev1.PodPending
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, LastTransitionTime: at}}
}

func testPodGroupName(pod *corev1.Pod) string {
	return *pod.Spec.SchedulingGroup.PodGroupName
}

func TestKubernetesProviderReplicaScheduling(t *testing.T) {
	admitted := testInitiallyScheduled(metav1.ConditionTrue, "Scheduled")
	unschedulable := testInitiallyScheduled(metav1.ConditionFalse, schedulingv1beta1.PodGroupReasonUnschedulable)

	tests := []struct {
		name       string
		lws        func(*leaderworkerset.LeaderWorkerSet)
		hashLeader bool
		// podGroups returns the PodGroups that exist, given the pods as the
		// webhook admitted them.
		podGroups func(namespace string, leader, worker *corev1.Pod) []client.Object
		// pods changes the pods after the PodGroups were built from them.
		pods func(leader, worker *corev1.Pod)

		wantUnschedulable               bool
		wantLeaderPodGroupUnschedulable bool
		wantWorkerPodGroupUnschedulable bool
		wantLeaderStale                 bool
		wantWorkerStale                 bool
	}{
		{
			name: "a replica PodGroup that requires every member vouches for members marked unschedulable before its admission",
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](3), admitted)}
			},
			pods: func(leader, worker *corev1.Pod) {
				testMarkUnschedulable(leader, testBeforeAdmission)
				testMarkUnschedulable(worker, testBeforeAdmission)
			},
			wantLeaderStale: true,
			wantWorkerStale: true,
		},
		{
			name: "a member marked unschedulable after the admission is not vouched for",
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](3), admitted)}
			},
			pods: func(leader, worker *corev1.Pod) {
				testMarkUnschedulable(leader, testAfterAdmission)
				testMarkUnschedulable(worker, testBeforeAdmission)
			},
			wantWorkerStale: true,
		},
		{
			name: "a replica PodGroup admitted with minCount below the group size vouches for no member",
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](2), admitted)}
			},
			pods: func(leader, worker *corev1.Pod) {
				testMarkUnschedulable(leader, testBeforeAdmission)
				testMarkUnschedulable(worker, testBeforeAdmission)
			},
		},
		{
			name: "a replica PodGroup the scheduler cannot place makes the replica unschedulable",
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](3), unschedulable)}
			},
			wantUnschedulable:               true,
			wantLeaderPodGroupUnschedulable: true,
			wantWorkerPodGroupUnschedulable: true,
		},
		{
			name: "role mode: a worker gang the scheduler cannot place makes the replica unschedulable",
			lws:  testRoleSchedulingFn,
			podGroups: func(namespace string, leader, worker *corev1.Pod) []client.Object {
				return []client.Object{
					testPodGroup(namespace, testPodGroupName(leader), nil, admitted),
					testPodGroup(namespace, testPodGroupName(worker), ptr.To[int32](2), unschedulable),
				}
			},
			pods: func(leader, worker *corev1.Pod) {
				testMarkUnschedulable(leader, testBeforeAdmission)
				testMarkUnschedulable(worker, testBeforeAdmission)
			},
			wantUnschedulable:               true,
			wantWorkerPodGroupUnschedulable: true,
			// A basic PodGroup is admitted with one member, which is all the
			// leader PodGroup has.
			wantLeaderStale: true,
		},
		{
			name: "whole-LWS mode: the PodGroup spans replicas and gives no signal once it formed",
			lws:  testWholeLWSSchedulingFn,
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](6), admitted)}
			},
			pods: func(leader, worker *corev1.Pod) {
				testMarkUnschedulable(leader, testBeforeAdmission)
				testMarkUnschedulable(worker, testBeforeAdmission)
			},
		},
		{
			name: "whole-LWS mode: the PodGroup spans replicas and gives no signal before it formed",
			lws:  testWholeLWSSchedulingFn,
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](6), unschedulable)}
			},
		},
		{
			name: "no PodGroup gives no signal",
			pods: func(leader, worker *corev1.Pod) {
				testMarkUnschedulable(leader, testBeforeAdmission)
				testMarkUnschedulable(worker, testBeforeAdmission)
			},
		},
		{
			name: "a PodGroup without a scheduling result gives no signal",
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](3))}
			},
			pods: func(leader, worker *corev1.Pod) {
				testMarkUnschedulable(leader, testBeforeAdmission)
				testMarkUnschedulable(worker, testBeforeAdmission)
			},
		},
		{
			name: "a PodGroup that failed with a scheduler error is not reported as unschedulable",
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](3),
					testInitiallyScheduled(metav1.ConditionFalse, schedulingv1beta1.PodGroupReasonSchedulerError))}
			},
		},
		{
			name: "a leader that references another PodGroup gives no signal",
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](3), unschedulable)}
			},
			pods: func(leader, _ *corev1.Pod) {
				leader.Spec.SchedulingGroup.PodGroupName = ptr.To("admitted-with-another-scheduling-level")
			},
		},
		{
			name:       "a Hash leader is vouched for by its replica PodGroup",
			hashLeader: true,
			podGroups: func(namespace string, leader, _ *corev1.Pod) []client.Object {
				return []client.Object{testPodGroup(namespace, testPodGroupName(leader), ptr.To[int32](3), admitted)}
			},
			pods: func(leader, worker *corev1.Pod) {
				testMarkUnschedulable(leader, testBeforeAdmission)
				testMarkUnschedulable(worker, testBeforeAdmission)
			},
			wantLeaderStale: true,
			wantWorkerStale: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			lws := testScheduledLWS()
			if tc.hashLeader {
				lws = testHashScheduledLWS()
			}
			if tc.lws != nil {
				tc.lws(lws)
			}
			base := ordinalLeaderPod(lws, "0")
			if tc.hashLeader {
				base = hashLeaderPod(lws, hashGroupKey)
			}
			leader, worker := webhookAdmittedGroup(t, lws, base)
			var objects []client.Object
			if tc.podGroups != nil {
				objects = tc.podGroups(lws.Namespace, leader, worker)
			}
			if tc.pods != nil {
				tc.pods(leader, worker)
			}
			provider := NewKubernetesProvider(newKubernetesFakeClientBuilder().WithObjects(objects...).Build())

			scheduling, err := provider.ReplicaScheduling(ctx, lws, leader)
			require.NoError(t, err)
			assert.Equal(t, tc.wantUnschedulable, scheduling.Unschedulable(), "Unschedulable()")
			assert.Equal(t, tc.wantLeaderPodGroupUnschedulable, scheduling.PodGroupUnschedulable(leader), "PodGroupUnschedulable(leader)")
			assert.Equal(t, tc.wantWorkerPodGroupUnschedulable, scheduling.PodGroupUnschedulable(worker), "PodGroupUnschedulable(worker)")
			assert.Equal(t, tc.wantLeaderStale, scheduling.StaleUnschedulable(leader), "StaleUnschedulable(leader)")
			assert.Equal(t, tc.wantWorkerStale, scheduling.StaleUnschedulable(worker), "StaleUnschedulable(worker)")
		})
	}
}

func TestKubernetesProviderReplicaSchedulingReturnsReadErrors(t *testing.T) {
	ctx := context.Background()
	lws := testScheduledLWS()
	leader, _ := webhookAdmittedGroup(t, lws, ordinalLeaderPod(lws, "0"))
	readErr := errors.New("cache read failed")
	provider := NewKubernetesProvider(newKubernetesFakeClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return readErr
		},
	}).Build())

	_, err := provider.ReplicaScheduling(ctx, lws, leader)
	require.ErrorIs(t, err, readErr)
}

func TestReplicaSchedulingZeroValueGivesNoSignal(t *testing.T) {
	lws := testScheduledLWS()
	leader, _ := webhookAdmittedGroup(t, lws, ordinalLeaderPod(lws, "0"))
	testMarkUnschedulable(leader, testBeforeAdmission)

	var scheduling ReplicaScheduling
	assert.False(t, scheduling.Unschedulable())
	assert.False(t, scheduling.PodGroupUnschedulable(leader))
	assert.False(t, scheduling.StaleUnschedulable(leader))
}

// A recreated group gets PodGroups of its own, so the PodGroups of the group
// it replaced, which kube-scheduler admitted, say nothing about its members.
func TestKubernetesProviderReplicaSchedulingIgnoresTheReplacedGroup(t *testing.T) {
	admitted := testInitiallyScheduled(metav1.ConditionTrue, "Scheduled")
	tests := []struct {
		name             string
		lws              func() *leaderworkerset.LeaderWorkerSet
		replaced, leader func(*leaderworkerset.LeaderWorkerSet) *corev1.Pod
	}{
		{
			name: "Ordinal: the pod webhook draws a new group incarnation",
			lws:  testScheduledLWS,
			replaced: func(lws *leaderworkerset.LeaderWorkerSet) *corev1.Pod {
				return ordinalLeaderPod(lws, "0")
			},
			leader: func(lws *leaderworkerset.LeaderWorkerSet) *corev1.Pod {
				return ordinalLeaderPod(lws, "0")
			},
		},
		{
			name: "Hash: the new leader pod gets a new group key",
			lws:  testHashScheduledLWS,
			replaced: func(lws *leaderworkerset.LeaderWorkerSet) *corev1.Pod {
				return hashLeaderPod(lws, hashGroupKey)
			},
			leader: func(lws *leaderworkerset.LeaderWorkerSet) *corev1.Pod {
				return hashLeaderPod(lws, "0123456789abcdef0123456789abcdef01234567")
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lws := tc.lws()
			replaced, _ := webhookAdmittedGroup(t, lws, tc.replaced(lws))
			leader, worker := webhookAdmittedGroup(t, lws, tc.leader(lws))
			require.NotEqual(t, testPodGroupName(replaced), testPodGroupName(leader))
			testMarkUnschedulable(leader, testBeforeAdmission)
			testMarkUnschedulable(worker, testBeforeAdmission)
			provider := NewKubernetesProvider(newKubernetesFakeClientBuilder().WithObjects(
				testPodGroup(lws.Namespace, testPodGroupName(replaced), ptr.To[int32](3), admitted),
			).Build())

			scheduling, err := provider.ReplicaScheduling(context.Background(), lws, leader)
			require.NoError(t, err)
			assert.False(t, scheduling.StaleUnschedulable(leader), "StaleUnschedulable(leader)")
			assert.False(t, scheduling.StaleUnschedulable(worker), "StaleUnschedulable(worker)")
		})
	}
}
