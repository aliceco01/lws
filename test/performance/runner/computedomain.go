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

package main

import (
	"context"
	"fmt"
	"os"
	"time"

	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/lws/pkg/computedomain"
)

// buildChannelTemplate returns the ResourceClaimTemplate of the channel of a
// ComputeDomain, which the NVIDIA ComputeDomain controller would create. Its
// claims request one simulated device instead of an IMEX channel, and it is
// owned by the ComputeDomain, so it is removed with it.
func (c *Config) buildChannelTemplate(cd *computedomain.ComputeDomain) *resourcev1.ResourceClaimTemplate {
	template := c.deviceClaimTemplate(cd.Namespace, cd.Spec.Channel.ResourceClaimTemplate.Name, 1)
	template.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: computedomain.GroupVersion.String(),
		Kind:       computedomain.Kind,
		Name:       cd.Name,
		UID:        cd.UID,
	}}
	return template
}

// runComputeDomainController stands in for the NVIDIA ComputeDomain
// controller until ctx is done: it creates the channel ResourceClaimTemplate
// of every ComputeDomain in the workload namespace. Without it, the pods
// would reference a template that never exists and stay Pending. Like the
// latency measurement, it polls the informer cache, so it can add up to the
// poll interval to a latency.
func (r *runner) runComputeDomainController(ctx context.Context) {
	// created holds the UIDs of the ComputeDomains whose template exists.
	created := map[string]bool{}
	_ = wait.PollUntilContextCancel(ctx, pollInterval, true, func(ctx context.Context) (bool, error) {
		list := &computedomain.ComputeDomainList{}
		if err := r.cache.List(ctx, list, client.InNamespace(r.cfg.Namespace)); err != nil {
			fmt.Fprintln(os.Stderr, "listing ComputeDomains:", err)
			return false, nil
		}
		current := make(map[string]bool, len(list.Items))
		for i := range list.Items {
			cd := &list.Items[i]
			uid := string(cd.UID)
			current[uid] = true
			if created[uid] || !cd.DeletionTimestamp.IsZero() || cd.Spec.Channel == nil {
				continue
			}
			if err := r.client.Create(ctx, r.cfg.buildChannelTemplate(cd)); err != nil && !apierrors.IsAlreadyExists(err) {
				if ctx.Err() == nil {
					fmt.Fprintf(os.Stderr, "creating the ResourceClaimTemplate of ComputeDomain %s: %v\n", cd.Name, err)
				}
				continue
			}
			created[uid] = true
		}
		// Forget the ComputeDomains that are gone, so the map does not grow.
		for uid := range created {
			if !current[uid] {
				delete(created, uid)
			}
		}
		return false, nil
	})
}

// checkComputeDomains waits until there is one ComputeDomain for every group
// of the LeaderWorkerSets with autoComputeDomain and no other, terminating
// ones included, so that it also waits for those of removed groups to go.
func (r *runner) checkComputeDomains(ctx context.Context, phase string) error {
	want := r.wantComputeDomains()
	var got int
	err := wait.PollUntilContextTimeout(ctx, time.Second, r.cfg.Timeout.Duration, true, func(ctx context.Context) (bool, error) {
		list := &computedomain.ComputeDomainList{}
		if err := r.cache.List(ctx, list, client.InNamespace(r.cfg.Namespace)); err != nil {
			return false, err
		}
		got = len(list.Items)
		return got == want, nil
	})
	if err != nil {
		return fmt.Errorf("checking the ComputeDomains after phase %s: %w: %d ComputeDomains, want %d", phase, err, got, want)
	}
	return nil
}

// wantComputeDomains returns the number of groups of the LeaderWorkerSets
// with autoComputeDomain, at their current targets.
func (r *runner) wantComputeDomains() int {
	want := 0
	for _, class := range r.cfg.Classes {
		if !class.AutoComputeDomain {
			continue
		}
		for i := range class.Count {
			want += int(r.replicas[leaderWorkerSetName(class, i)])
		}
	}
	return want
}
