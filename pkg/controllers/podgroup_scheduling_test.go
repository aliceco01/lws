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

package controllers

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
	"sigs.k8s.io/lws/pkg/schedulerprovider"
	"sigs.k8s.io/lws/test/wrappers"
)

var (
	// podGroupAdmittedAt is when kube-scheduler last changed
	// PodGroupInitiallyScheduled on the PodGroups of these tests.
	podGroupAdmittedAt     = metav1.NewTime(time.Date(2026, time.December, 1, 10, 0, 0, 0, time.UTC))
	beforePodGroupAdmitted = metav1.NewTime(podGroupAdmittedAt.Add(-time.Minute))
	afterPodGroupAdmitted  = metav1.NewTime(podGroupAdmittedAt.Add(time.Minute))
)

const podGroupTestRevision = "revision-a"

func podGroupTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		corev1.AddToScheme,
		appsv1.AddToScheme,
		leaderworkerset.AddToScheme,
		schedulingv1beta1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return scheme
}

// podGroupScheduledLWS returns a LeaderWorkerSet of one replica of size whose
// pods kube-scheduler places through PodGroups at the level of mode.
func podGroupScheduledLWS(mode schedulerprovider.SchedulingMode, identity leaderworkerset.GroupIdentityType, size int) *leaderworkerset.LeaderWorkerSet {
	lws := wrappers.BuildLeaderWorkerSet("default").Replica(1).Size(size).RestartPolicy(leaderworkerset.RecreateGroupAfterStart).Obj()
	lws.UID = types.UID("lws-uid")
	lws.Generation = 1
	if identity != "" {
		lws.Spec.GroupIdentity = identity
	}
	switch mode {
	case schedulerprovider.SchedulingModeLWS:
		lws.Spec.Scheduling = &leaderworkerset.LeaderWorkerSetScheduling{
			SchedulingPolicy: &schedulingv1alpha3.WorkloadCompositePodGroupSchedulingPolicy{Gang: &schedulingv1alpha3.WorkloadCompositePodGroupGangSchedulingPolicy{}},
		}
	case schedulerprovider.SchedulingModeReplica:
		lws.Spec.Scheduling = &leaderworkerset.LeaderWorkerSetScheduling{}
	case schedulerprovider.SchedulingModeRole:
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
	return lws
}

// webhookAdmittedLeader returns the leader pod of group groupIndex of lws with
// the annotations of the leader template and the PodGroup reference that the
// pod webhook gives it.
func webhookAdmittedLeader(t *testing.T, lws *leaderworkerset.LeaderWorkerSet, groupIndex string) *corev1.Pod {
	t.Helper()
	leader := wrappers.MakePodWithLabels(lws.Name, groupIndex, "0", lws.Namespace, int(*lws.Spec.LeaderWorkerTemplate.Size))
	leader.UID = types.UID("leader-" + groupIndex)
	leader.Labels[leaderworkerset.RevisionKey] = podGroupTestRevision
	leader.Annotations[schedulerprovider.WorkloadSchedulingAnnotationKey] = schedulerprovider.WorkloadSchedulingValue(lws)
	leader.Annotations[schedulerprovider.WorkloadNameAnnotationKey] = schedulerprovider.KubernetesWorkloadName(lws)
	if lws.Spec.GroupIdentity == leaderworkerset.GroupIdentityHash {
		leader.Annotations[leaderworkerset.GroupIdentityAnnotationKey] = string(leaderworkerset.GroupIdentityHash)
	}
	if err := schedulerprovider.NewKubernetesProvider(nil).InjectPodGroupMetadata(leader); err != nil {
		t.Fatal(err)
	}
	return leader
}

// webhookAdmittedWorker returns the first worker of the group of leader with
// the PodGroup reference that the pod webhook gives it.
func webhookAdmittedWorker(t *testing.T, leader *corev1.Pod) *corev1.Pod {
	t.Helper()
	worker := wrappers.MakePodWithLabels(leader.Labels[leaderworkerset.SetNameLabelKey], leader.Labels[leaderworkerset.GroupIndexLabelKey], "1",
		leader.Namespace, 0)
	worker.UID = types.UID(string(leader.UID) + "-worker-1")
	worker.Labels[leaderworkerset.RevisionKey] = leader.Labels[leaderworkerset.RevisionKey]
	worker.Annotations = map[string]string{
		// The worker StatefulSet template carries the workload name of the leader pod.
		schedulerprovider.WorkloadSchedulingAnnotationKey: leader.Annotations[schedulerprovider.WorkloadSchedulingAnnotationKey],
		schedulerprovider.WorkloadNameAnnotationKey:       leader.Annotations[schedulerprovider.WorkloadNameAnnotationKey],
	}
	worker.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(leader, corev1.SchemeGroupVersion.WithKind("Pod"))}
	if err := schedulerprovider.NewKubernetesProvider(nil).InjectPodGroupMetadata(worker); err != nil {
		t.Fatal(err)
	}
	return worker
}

// scheduledPodGroup returns the PodGroup of pod with a gang policy, or a basic
// one when minCount is nil.
func scheduledPodGroup(pod *corev1.Pod, minCount *int32, conditions ...metav1.Condition) *schedulingv1beta1.PodGroup {
	group := &schedulingv1beta1.PodGroup{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: *pod.Spec.SchedulingGroup.PodGroupName}}
	if minCount == nil {
		group.Spec.SchedulingPolicy.Basic = &schedulingv1beta1.BasicSchedulingPolicy{}
	} else {
		group.Spec.SchedulingPolicy.Gang = &schedulingv1beta1.GangSchedulingPolicy{MinCount: *minCount}
	}
	group.Status.Conditions = conditions
	return group
}

func podGroupInitiallyScheduled(status metav1.ConditionStatus, reason string, at metav1.Time) metav1.Condition {
	return metav1.Condition{Type: schedulingv1beta1.PodGroupInitiallyScheduled, Status: status, Reason: reason, LastTransitionTime: at}
}

var (
	podGroupAdmitted      = podGroupInitiallyScheduled(metav1.ConditionTrue, "Scheduled", podGroupAdmittedAt)
	podGroupUnschedulable = podGroupInitiallyScheduled(metav1.ConditionFalse, schedulingv1beta1.PodGroupReasonUnschedulable, podGroupAdmittedAt)
)

// markUnschedulableSince makes pod Pending with the PodScheduled=False condition
// that kube-scheduler writes when it fails to place the pod.
func markUnschedulableSince(at metav1.Time) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Status.Phase = corev1.PodPending
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, LastTransitionTime: at}}
	}
}

func markRunning(pod *corev1.Pod) {
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
	}
}

func markFailed(pod *corev1.Pod) {
	pod.Status.Phase = corev1.PodFailed
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}
}

func markPending(pod *corev1.Pod) {
	pod.Status.Phase = corev1.PodPending
	pod.Status.Conditions = nil
}

// markGated makes pod Pending with the condition a scheduling gate gives it.
func markGated(pod *corev1.Pod) {
	pod.Status.Phase = corev1.PodPending
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonSchedulingGated}}
}

// failPodGroupReads makes every PodGroup read of the client fail.
func failPodGroupReads(builder *fake.ClientBuilder) *fake.ClientBuilder {
	return builder.WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*schedulingv1beta1.PodGroup); ok {
				return errors.New("cache is not synced")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

type podGroupStatusCase struct {
	name string
	mode schedulerprovider.SchedulingMode
	// leader changes the leader pod of the replica.
	leader func(*corev1.Pod)
	// podGroups returns the PodGroups of the replica, given its leader and one
	// of its workers.
	podGroups func(leader, worker *corev1.Pod) []client.Object
	// podGroupReadFails makes every PodGroup read fail.
	podGroupReadFails bool
	// podGroupsOfReplacedGroup builds the PodGroups for the group that the
	// leader replaced, instead of for the leader.
	podGroupsOfReplacedGroup bool
	wantReason               string
	wantMessage              string
}

func podGroupStatusCases() []podGroupStatusCase {
	return []podGroupStatusCase{
		{
			name:   "role mode: a worker gang the scheduler cannot place counts its replica",
			mode:   schedulerprovider.SchedulingModeRole,
			leader: markRunning,
			podGroups: func(leader, worker *corev1.Pod) []client.Object {
				return []client.Object{
					scheduledPodGroup(leader, nil, podGroupAdmitted),
					scheduledPodGroup(worker, ptr.To[int32](2), podGroupUnschedulable),
				}
			},
			wantReason:  GroupUnschedulable,
			wantMessage: "1 replica(s) cannot be scheduled",
		},
		{
			name:   "role mode: a terminal leader is being replaced, so its worker gang does not count",
			mode:   schedulerprovider.SchedulingModeRole,
			leader: markFailed,
			podGroups: func(leader, worker *corev1.Pod) []client.Object {
				return []client.Object{
					scheduledPodGroup(leader, nil, podGroupAdmitted),
					scheduledPodGroup(worker, ptr.To[int32](2), podGroupUnschedulable),
				}
			},
			wantReason:  GroupsProgressing,
			wantMessage: "Replicas are progressing",
		},
		{
			name:   "a leader marked unschedulable before its PodGroup admitted every member is being bound",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](3), podGroupAdmitted)}
			},
			wantReason:  GroupsProgressing,
			wantMessage: "Replicas are progressing",
		},
		{
			name:   "a PodGroup admitted with minCount below the group size does not vouch for the leader",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](2), podGroupAdmitted)}
			},
			wantReason:  GroupUnschedulable,
			wantMessage: "1 replica(s) cannot be scheduled",
		},
		{
			name:   "whole-LWS mode keeps counting leaders after the first placement",
			mode:   schedulerprovider.SchedulingModeLWS,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](3), podGroupAdmitted)}
			},
			wantReason:  GroupUnschedulable,
			wantMessage: "1 replica(s) cannot be scheduled",
		},
		{
			name:   "a gang below minCount whose leader is gated is not unschedulable",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markGated,
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](3))}
			},
			wantReason:  GroupsProgressing,
			wantMessage: "Replicas are progressing",
		},
		{
			name:   "a formed gang that fell below minCount is not unschedulable",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markRunning,
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](3), podGroupAdmitted)}
			},
			wantReason:  GroupsProgressing,
			wantMessage: "Replicas are progressing",
		},
		{
			name:   "a recreated group is not vouched for by the PodGroups of the group it replaced",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](3), podGroupAdmitted)}
			},
			podGroupsOfReplacedGroup: true,
			wantReason:               GroupUnschedulable,
			wantMessage:              "1 replica(s) cannot be scheduled",
		},
		{
			name:   "a PodGroup that cannot be read leaves the leader to decide",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](3), podGroupAdmitted)}
			},
			podGroupReadFails: true,
			wantReason:        GroupUnschedulable,
			wantMessage:       "1 replica(s) cannot be scheduled",
		},
		{
			name:        "without a PodGroup the leader is counted from its own condition",
			mode:        schedulerprovider.SchedulingModeReplica,
			leader:      markUnschedulableSince(beforePodGroupAdmitted),
			wantReason:  GroupUnschedulable,
			wantMessage: "1 replica(s) cannot be scheduled",
		},
		{
			name:   "without a scheduling result the leader is counted from its own condition",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](3))}
			},
			wantReason:  GroupUnschedulable,
			wantMessage: "1 replica(s) cannot be scheduled",
		},
	}
}

func TestUpdateConditionsCountsReplicasFromPodGroups(t *testing.T) {
	scheme := podGroupTestScheme(t)
	for _, tc := range podGroupStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			lws := podGroupScheduledLWS(tc.mode, leaderworkerset.GroupIdentityOrdinal, 3)
			leader := webhookAdmittedLeader(t, lws, "0")
			worker := webhookAdmittedWorker(t, leader)
			podGroupMembers := [2]*corev1.Pod{leader, worker}
			if tc.podGroupsOfReplacedGroup {
				// The pod webhook gave the replaced leader another group incarnation.
				replaced := webhookAdmittedLeader(t, lws, "0")
				podGroupMembers = [2]*corev1.Pod{replaced, webhookAdmittedWorker(t, replaced)}
			}
			tc.leader(leader)
			objects := []client.Object{lws, leader}
			if tc.podGroups != nil {
				objects = append(objects, tc.podGroups(podGroupMembers[0], podGroupMembers[1])...)
			}
			builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...)
			if tc.podGroupReadFails {
				builder = failPodGroupReads(builder)
			}
			c := builder.Build()
			r := &LeaderWorkerSetReconciler{Client: c, Record: fakeEventRecorder{}, SchedulerProvider: schedulerprovider.NewKubernetesProvider(c)}

			if _, _, err := r.updateConditions(context.Background(), lws, podGroupTestRevision, 1); err != nil {
				t.Fatal(err)
			}
			progressing := apimeta.FindStatusCondition(lws.Status.Conditions, string(leaderworkerset.LeaderWorkerSetProgressing))
			if progressing == nil || progressing.Status != metav1.ConditionTrue {
				t.Fatalf("Progressing condition = %#v, want True", progressing)
			}
			if progressing.Reason != tc.wantReason || progressing.Message != tc.wantMessage {
				t.Errorf("Progressing reason, message = %q, %q, want %q, %q", progressing.Reason, progressing.Message, tc.wantReason, tc.wantMessage)
			}
		})
	}
}

func TestUpdateStatusHashCountsReplicasFromPodGroups(t *testing.T) {
	scheme := podGroupTestScheme(t)
	for _, tc := range podGroupStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			lws := podGroupScheduledLWS(tc.mode, leaderworkerset.GroupIdentityHash, 3)
			deploy := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: lws.Name, Namespace: lws.Namespace},
				Spec:       appsv1.DeploymentSpec{Replicas: ptr.To[int32](1)},
				Status:     appsv1.DeploymentStatus{Replicas: 1, UpdatedReplicas: 1},
			}
			leader := webhookAdmittedLeader(t, lws, "3f2a1b9c8d7e6f50")
			worker := webhookAdmittedWorker(t, leader)
			podGroupMembers := [2]*corev1.Pod{leader, worker}
			if tc.podGroupsOfReplacedGroup {
				// The replaced leader pod had another group key.
				replaced := webhookAdmittedLeader(t, lws, "0a1b2c3d4e5f6071")
				podGroupMembers = [2]*corev1.Pod{replaced, webhookAdmittedWorker(t, replaced)}
			}
			tc.leader(leader)
			objects := []client.Object{lws, deploy, leader}
			if tc.podGroups != nil {
				objects = append(objects, tc.podGroups(podGroupMembers[0], podGroupMembers[1])...)
			}
			builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&leaderworkerset.LeaderWorkerSet{}).WithObjects(objects...)
			if tc.podGroupReadFails {
				builder = failPodGroupReads(builder)
			}
			c := builder.Build()
			r := &LeaderWorkerSetReconciler{Client: c, Scheme: scheme, Record: fakeEventRecorder{}, SchedulerProvider: schedulerprovider.NewKubernetesProvider(c)}

			if _, err := r.updateStatusHash(ctx, lws, "", false); err != nil {
				t.Fatalf("updateStatusHash() unexpected error: %v", err)
			}
			var updated leaderworkerset.LeaderWorkerSet
			if err := c.Get(ctx, client.ObjectKeyFromObject(lws), &updated); err != nil {
				t.Fatal(err)
			}
			progressing := apimeta.FindStatusCondition(updated.Status.Conditions, string(leaderworkerset.LeaderWorkerSetProgressing))
			if progressing == nil || progressing.Status != metav1.ConditionTrue {
				t.Fatalf("Progressing condition = %#v, want True", progressing)
			}
			if progressing.Reason != tc.wantReason || progressing.Message != tc.wantMessage {
				t.Errorf("Progressing reason, message = %q, %q, want %q, %q", progressing.Reason, progressing.Message, tc.wantReason, tc.wantMessage)
			}
		})
	}
}

func TestPodCtrlHandleRestartPolicyReadsPodGroups(t *testing.T) {
	scheme := podGroupTestScheme(t)
	deleting := func(pod *corev1.Pod) *corev1.Pod {
		pod = pod.DeepCopy()
		pod.DeletionTimestamp = ptr.To(metav1.Now())
		pod.Finalizers = []string{"leaderworkerset.sigs.k8s.io/test"}
		return pod
	}
	tests := []struct {
		name string
		mode schedulerprovider.SchedulingMode
		// leader and worker set the status of the members of the group, a
		// leader and one worker. The worker is deleted, which asks for the
		// group to be recreated.
		leader, worker func(*corev1.Pod)
		podGroups      func(leader, worker *corev1.Pod) []client.Object
		// podGroupReadFails makes every PodGroup read fail.
		podGroupReadFails bool
		wantDeleted       bool
		wantEventContains string
	}{
		{
			name:   "an admitted group whose members are being bound defers recreation without reporting it",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			worker: markUnschedulableSince(beforePodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](2), podGroupAdmitted)}
			},
		},
		{
			name:   "a member of a PodGroup admitted with minCount below the group size is still reported",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			worker: markRunning,
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](1), podGroupAdmitted)}
			},
			wantEventContains: GroupUnschedulable,
		},
		{
			name:   "role mode: a worker gang the scheduler cannot place is reported before its workers are marked",
			mode:   schedulerprovider.SchedulingModeRole,
			leader: markRunning,
			worker: markPending,
			podGroups: func(leader, worker *corev1.Pod) []client.Object {
				return []client.Object{
					scheduledPodGroup(leader, nil, podGroupAdmitted),
					scheduledPodGroup(worker, ptr.To[int32](1), podGroupUnschedulable),
				}
			},
			wantEventContains: GroupUnschedulable,
		},
		{
			name:   "a started group with admitted PodGroups is recreated",
			mode:   schedulerprovider.SchedulingModeRole,
			leader: markRunning,
			worker: markRunning,
			podGroups: func(leader, worker *corev1.Pod) []client.Object {
				return []client.Object{
					scheduledPodGroup(leader, nil, podGroupAdmitted),
					scheduledPodGroup(worker, ptr.To[int32](1), podGroupAdmitted),
				}
			},
			wantDeleted:       true,
			wantEventContains: "RecreateGroup",
		},
		{
			name:   "a replacement marked after the admission is reported",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markRunning,
			worker: markUnschedulableSince(afterPodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](2), podGroupAdmitted)}
			},
			wantEventContains: GroupUnschedulable,
		},
		{
			name:   "a gang below minCount whose replacement the scheduler has not tried is not reported",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markRunning,
			worker: markPending,
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](2), podGroupAdmitted)}
			},
		},
		{
			name:   "a PodGroup that cannot be read leaves the pods to decide",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			worker: markUnschedulableSince(beforePodGroupAdmitted),
			podGroups: func(leader, _ *corev1.Pod) []client.Object {
				return []client.Object{scheduledPodGroup(leader, ptr.To[int32](2), podGroupAdmitted)}
			},
			podGroupReadFails: true,
			wantEventContains: GroupUnschedulable,
		},
		{
			name:   "without PodGroups an unschedulable member is reported",
			mode:   schedulerprovider.SchedulingModeReplica,
			leader: markUnschedulableSince(beforePodGroupAdmitted),
			worker: markUnschedulableSince(beforePodGroupAdmitted),
			// No PodGroups.
			wantEventContains: GroupUnschedulable,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lws := podGroupScheduledLWS(tc.mode, leaderworkerset.GroupIdentityOrdinal, 2)
			leader := webhookAdmittedLeader(t, lws, "0")
			worker := webhookAdmittedWorker(t, leader)
			tc.leader(leader)
			tc.worker(worker)
			objects := []client.Object{lws, leader, worker}
			if tc.podGroups != nil {
				objects = append(objects, tc.podGroups(leader, worker)...)
			}
			builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...)
			if tc.podGroupReadFails {
				builder = failPodGroupReads(builder)
			}
			c := builder.Build()
			recorder := events.NewFakeRecorder(10)
			reconciler := &PodReconciler{Client: c, Scheme: scheme, Record: recorder, SchedulerProvider: schedulerprovider.NewKubernetesProvider(c)}

			leaderDeleted, _, err := reconciler.handleRestartPolicy(context.Background(), *deleting(worker), *lws.DeepCopy())
			if err != nil {
				t.Fatalf("handleRestartPolicy() error = %v", err)
			}
			if leaderDeleted != tc.wantDeleted {
				t.Errorf("handleRestartPolicy() leaderDeleted = %t, want %t", leaderDeleted, tc.wantDeleted)
			}
			err = c.Get(context.Background(), client.ObjectKeyFromObject(leader), &corev1.Pod{})
			if gone := apierrors.IsNotFound(err); gone != tc.wantDeleted {
				t.Errorf("leader pod deleted = %t (err %v), want %t", gone, err, tc.wantDeleted)
			}
			gotEvents := podCtrlDrainEvents(recorder)
			if tc.wantEventContains == "" {
				if len(gotEvents) != 0 {
					t.Errorf("handleRestartPolicy() recorded unexpected events: %v", gotEvents)
				}
				return
			}
			if len(gotEvents) != 1 || !strings.Contains(gotEvents[0], tc.wantEventContains) {
				t.Errorf("handleRestartPolicy() events = %v, want exactly one containing %q", gotEvents, tc.wantEventContains)
			}
		})
	}
}

func TestGroupStartStateForPodsKeepsStartedGroups(t *testing.T) {
	scheme := podGroupTestScheme(t)
	tests := []struct {
		name      string
		podGroup  metav1.Condition
		wantState groupStartState
	}{
		{name: "an admitted PodGroup", podGroup: podGroupAdmitted, wantState: groupStarted},
		// kube-scheduler does not leave a placed group Unschedulable, but
		// another scheduler or a stale write could.
		{name: "a PodGroup that says it cannot be placed", podGroup: podGroupUnschedulable, wantState: groupStarted},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			lws := podGroupScheduledLWS(schedulerprovider.SchedulingModeReplica, leaderworkerset.GroupIdentityOrdinal, 2)
			leader := webhookAdmittedLeader(t, lws, "0")
			worker := webhookAdmittedWorker(t, leader)
			markRunning(leader)
			markRunning(worker)
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(scheduledPodGroup(leader, ptr.To[int32](2), tc.podGroup)).Build()
			scheduling, err := schedulerprovider.NewKubernetesProvider(c).ReplicaScheduling(ctx, lws, leader)
			if err != nil {
				t.Fatal(err)
			}
			if state, name := groupStartStateForPods([]corev1.Pod{*leader, *worker}, 2, scheduling); state != tc.wantState {
				t.Errorf("groupStartStateForPods() = %v, %q, want %v", state, name, tc.wantState)
			}
		})
	}
}
