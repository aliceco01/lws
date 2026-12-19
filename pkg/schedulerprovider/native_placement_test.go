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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
	"sigs.k8s.io/lws/pkg/features"
)

const testRackKey = "topology.kubernetes.io/rack"

func exclusiveScheduledLWS() *leaderworkerset.LeaderWorkerSet {
	lws := testScheduledLWS()
	lws.Spec.PlacementPolicy = &leaderworkerset.PlacementPolicy{
		Type:     leaderworkerset.PlacementExclusiveTopology,
		Topology: testRackKey,
	}
	return lws
}

func TestNativeExclusiveTopologyKey(t *testing.T) {
	tests := map[string]struct {
		gate   bool
		mutate func(*leaderworkerset.LeaderWorkerSet)
		want   bool
	}{
		"replica PodGroups":     {gate: true, want: true},
		"feature gate disabled": {want: false},
		"annotation": {
			gate: true,
			mutate: func(lws *leaderworkerset.LeaderWorkerSet) {
				lws.Spec.PlacementPolicy = nil
				lws.Annotations = map[string]string{leaderworkerset.ExclusiveKeyAnnotationKey: testRackKey}
			},
			want: true,
		},
		"no placement policy": {
			gate:   true,
			mutate: func(lws *leaderworkerset.LeaderWorkerSet) { lws.Spec.PlacementPolicy = nil },
		},
		"no scheduling": {
			gate:   true,
			mutate: func(lws *leaderworkerset.LeaderWorkerSet) { lws.Spec.Scheduling = nil },
		},
		"whole LWS PodGroup": {
			gate: true,
			mutate: func(lws *leaderworkerset.LeaderWorkerSet) {
				lws.Spec.Scheduling.SchedulingPolicy = &schedulingv1alpha3.WorkloadCompositePodGroupSchedulingPolicy{
					Gang: &schedulingv1alpha3.WorkloadCompositePodGroupGangSchedulingPolicy{},
				}
			},
		},
		"leader and worker PodGroups": {
			gate: true,
			mutate: func(lws *leaderworkerset.LeaderWorkerSet) {
				lws.Spec.Scheduling.Replica = &leaderworkerset.LeaderWorkerSetReplicaScheduling{
					Leader: &leaderworkerset.LeaderWorkerSetLeaderScheduling{},
					Worker: &leaderworkerset.LeaderWorkerSetWorkerScheduling{},
				}
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.NativeExclusivePlacement, tc.gate)
			lws := exclusiveScheduledLWS()
			if tc.mutate != nil {
				tc.mutate(lws)
			}
			mode, err := SchedulingModeFor(lws)
			if lws.Spec.Scheduling != nil {
				require.NoError(t, err)
			}
			key, native := NativeExclusiveTopologyKey(lws)
			assert.Equal(t, tc.want, native, "mode %q", mode)
			if tc.want {
				assert.Equal(t, testRackKey, key)
			}
		})
	}
}

// With the feature gate the replica PodGroup carries the exclusive placement as
// a PeerGroups constraint scoped to the LeaderWorkerSet, and a gang is allowed.
func TestNativeExclusivePlacementPodGroup(t *testing.T) {
	for _, gate := range []bool{true, false} {
		t.Run(map[bool]string{true: "enabled", false: "disabled"}[gate], func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.NativeExclusivePlacement, gate)
			ctx := context.Background()
			lws := exclusiveScheduledLWS()

			mode, err := SchedulingModeFor(lws)
			require.NoError(t, err)
			errs := validatePhaseOneSemantics(lws, mode)
			if gate {
				assert.Empty(t, errs)
			} else {
				assert.ErrorContains(t, errs.ToAggregate(), "cannot be combined with exclusive topology")
			}

			var created []client.Object
			fakeClient := newKubernetesFakeClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if obj.GetObjectKind().GroupVersionKind().Kind == "PodGroup" {
						created = append(created, obj.DeepCopyObject().(client.Object))
					}
					return createWithGeneratedUID(ctx, c, obj, opts...)
				},
			}).Build()
			provider := NewKubernetesProvider(fakeClient)
			require.NoError(t, provider.ReconcileScheduling(ctx, lws, 2, "revision-1"))
			for _, groupIndex := range []string{"0", "1"} {
				require.NoError(t, provider.CreatePodGroupIfNotExists(ctx, lws, ordinalLeaderPod(lws, groupIndex)))
			}
			// A second pass finds the PodGroups and reports no drift. The API
			// server returns the constraints of a PodGroup that has
			// topologySpread without any field the typed client knows.
			if gate {
				podGroup := &schedulingv1beta1.PodGroup{}
				key := types.NamespacedName{Namespace: lws.Namespace, Name: KubernetesPodGroupName(lws, "0", "revision-1")}
				require.NoError(t, fakeClient.Get(ctx, key, podGroup))
				podGroup.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{}
				require.NoError(t, fakeClient.Update(ctx, podGroup))
			}
			require.NoError(t, provider.CreatePodGroupIfNotExists(ctx, lws, ordinalLeaderPod(lws, "0")))
			require.Len(t, created, 2)

			for _, obj := range created {
				u, isUnstructured := obj.(*unstructured.Unstructured)
				require.Equal(t, gate, isUnstructured)
				if !gate {
					continue
				}
				spread, found, err := unstructured.NestedSlice(u.Object, "spec", "schedulingConstraints", "topologySpread")
				require.NoError(t, err)
				require.True(t, found)
				assert.Equal(t, []any{map[string]any{
					"type":               "PeerGroups",
					"key":                testRackKey,
					"maxGroupsPerDomain": int64(1),
					"groupSelector": map[string]any{"matchLabels": map[string]any{
						leaderworkerset.SetNameLabelKey: lws.Name,
						SchedulingLevelLabelKey:         string(SchedulingModeReplica),
					}},
				}}, spread)
				// The peers are selected by the labels of the PodGroup itself.
				assert.Equal(t, lws.Name, u.GetLabels()[leaderworkerset.SetNameLabelKey])
				assert.Equal(t, string(SchedulingModeReplica), u.GetLabels()[SchedulingLevelLabelKey])
				minCount, _, _ := unstructured.NestedInt64(u.Object, "spec", "schedulingPolicy", "gang", "minCount")
				assert.Equal(t, int64(ptr.Deref(lws.Spec.LeaderWorkerTemplate.Size, 0)), minCount)
			}
		})
	}
}
