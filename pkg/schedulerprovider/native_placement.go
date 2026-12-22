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
	"fmt"

	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/api/equality"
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

// errTopologySpreadDropped reports that the API server stored a PodGroup
// without the topologySpread constraints it was created with.
var errTopologySpreadDropped = errors.New("the API server dropped spec.schedulingConstraints.topologySpread, is the PodGroupTopologySpread feature gate enabled")

// createPodGroup creates podGroup with topologySpread in its scheduling
// constraints. The field is not in k8s.io/api yet, so a PodGroup that has it is
// created as unstructured.
//
// An API server that does not know the field, or has its feature gate
// disabled, drops it without an error. Pods of such a PodGroup would be
// scheduled without the exclusive placement and without the affinity that
// replaces it, so this is an error and the leader stays gated. The PodGroup is
// left in place: its leader pod refers to it, so a delete would only leave it
// terminating, and verifyTopologySpread reports it on later reconciles.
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
	if err := c.Create(ctx, u); err != nil {
		return err
	}
	if stored, _, _ := unstructured.NestedSlice(u.Object, "spec", "schedulingConstraints", "topologySpread"); !equality.Semantic.DeepEqual(stored, topologySpread) {
		return errTopologySpreadDropped
	}
	return nil
}

// verifyTopologySpread reports an existing PodGroup that does not have the
// wanted topologySpread constraints: one created before exclusive placement was
// handed to kube-scheduler, or stored by an API server that dropped the field.
// The typed client cannot see the field, so the PodGroup is read again as
// unstructured, which is a live read.
func (p *KubernetesProvider) verifyTopologySpread(ctx context.Context, podGroup *schedulingv1beta1.PodGroup, topologySpread []any) error {
	if len(topologySpread) == 0 {
		return nil
	}
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(schedulingv1beta1.SchemeGroupVersion.WithKind("PodGroup"))
	if err := p.client.Get(ctx, client.ObjectKeyFromObject(podGroup), u); err != nil {
		return err
	}
	if stored, _, _ := unstructured.NestedSlice(u.Object, "spec", "schedulingConstraints", "topologySpread"); !equality.Semantic.DeepEqual(stored, topologySpread) {
		return fmt.Errorf("PodGroup %s/%s does not have the exclusive placement of its group in spec.schedulingConstraints.topologySpread", podGroup.Namespace, podGroup.Name)
	}
	return nil
}
