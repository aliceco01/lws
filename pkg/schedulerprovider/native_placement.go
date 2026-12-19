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

	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	leaderworkerset "sigs.k8s.io/lws/api/leaderworkerset/v1"
	"sigs.k8s.io/lws/pkg/features"
	"sigs.k8s.io/lws/pkg/utils"
)

// NativeExclusiveTopologyKey returns the topology key of group level exclusive
// placement when kube-scheduler enforces it through a topologySpread
// constraint on the replica PodGroups (KEP-6545), and whether that is the
// case. It needs one PodGroup per replica: the whole-LWS PodGroup has no
// replica level, and the leader and worker PodGroups of role mode would need a
// CompositePodGroup above them.
func NativeExclusiveTopologyKey(lws *leaderworkerset.LeaderWorkerSet) (string, bool) {
	if !features.Enabled(features.NativeExclusivePlacement) || lws.Spec.Scheduling == nil {
		return "", false
	}
	key, ok := utils.ExclusiveTopologyKey(lws)
	if !ok {
		return "", false
	}
	if mode, err := SchedulingModeFor(lws); err != nil || mode != SchedulingModeReplica {
		return "", false
	}
	return key, true
}

// exclusiveTopologySpread returns the topologySpread constraints that place a
// replica PodGroup in a domain of topologyKey shared with no other replica
// PodGroup of lws, or nil without a key. The selector is scoped to the
// LeaderWorkerSet, so groups of other LeaderWorkerSets can share the domain.
func exclusiveTopologySpread(lws *leaderworkerset.LeaderWorkerSet, topologyKey string) []any {
	if topologyKey == "" {
		return nil
	}
	return []any{map[string]any{
		"type":               "PeerGroups",
		"key":                topologyKey,
		"maxGroupsPerDomain": int64(1),
		"groupSelector": map[string]any{
			"matchLabels": map[string]any{
				leaderworkerset.SetNameLabelKey: lws.Name,
				SchedulingLevelLabelKey:         string(SchedulingModeReplica),
			},
		},
	}}
}

// createPodGroup creates podGroup with topologySpread in its scheduling
// constraints. The field is not in k8s.io/api yet, so a PodGroup that has it is
// created as unstructured.
func createPodGroup(ctx context.Context, c client.Client, podGroup *schedulingv1beta1.PodGroup, topologySpread []any) error {
	if len(topologySpread) == 0 {
		return c.Create(ctx, podGroup)
	}
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(podGroup)
	if err != nil {
		return err
	}
	if err := unstructured.SetNestedSlice(content, topologySpread, "spec", "schedulingConstraints", "topologySpread"); err != nil {
		return err
	}
	u := &unstructured.Unstructured{Object: content}
	u.SetGroupVersionKind(schedulingv1beta1.SchemeGroupVersion.WithKind("PodGroup"))
	return c.Create(ctx, u)
}
