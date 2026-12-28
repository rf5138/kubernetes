/*
Copyright The Kubernetes Authors.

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

package endpointslice

import (
	"fmt"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/cache"
)

// scanServicesFor is the old lookup: test every Service in the namespace.
func scanServicesFor(store cache.Store, namespace string, podLabels labels.Set) sets.Set[string] {
	result := sets.Set[string]{}
	for _, obj := range store.List() {
		svc := obj.(*v1.Service)
		if svc.Namespace != namespace || svc.Spec.Selector == nil {
			continue
		}
		if labels.ValidatedSetSelector(svc.Spec.Selector).Matches(podLabels) {
			result.Insert(svc.Namespace + "/" + svc.Name)
		}
	}
	return result
}

func testService(ns, name string, selector map[string]string) *v1.Service {
	return &v1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: v1.ServiceSpec{Selector: selector}}
}

func TestServiceSelectorIndexMatchesScan(t *testing.T) {
	index := newServiceSelectorIndex()
	store := cache.NewStore(cache.MetaNamespaceKeyFunc)
	set := func(svc *v1.Service) {
		index.set(svc)
		_ = store.Update(svc)
	}
	del := func(svc *v1.Service) {
		index.remove(svc.Namespace, svc.Name)
		_ = store.Delete(svc)
	}
	for i := 0; i < 60; i++ {
		ns := fmt.Sprintf("ns%d", i%2)
		var sel map[string]string
		switch i % 6 {
		case 0:
			sel = map[string]string{"app": fmt.Sprintf("a%d", i%5)}
		case 1:
			sel = map[string]string{"app": fmt.Sprintf("a%d", i%5), "tier": "web"}
		case 2:
			sel = map[string]string{"svc": fmt.Sprintf("s%d", i), "active": "true"}
		case 3:
			sel = map[string]string{}
		case 4:
			sel = nil
		case 5:
			sel = map[string]string{"active": "true"}
		}
		set(testService(ns, fmt.Sprintf("svc%d", i), sel))
	}
	// Change selectors and delete some, so the index must follow updates.
	set(testService("ns0", "svc0", map[string]string{"tier": "web"}))
	set(testService("ns1", "svc7", map[string]string{"app": "a2", "active": "true"}))
	del(testService("ns0", "svc2", nil))
	del(testService("ns1", "svc11", nil))

	pods := []labels.Set{
		{}, {"app": "a0"}, {"app": "a1", "tier": "web"}, {"svc": "s8", "active": "true"},
		{"svc": "s8", "active": "false"}, {"active": "true"}, {"app": "a2", "active": "true", "tier": "web"},
		{"other": "x"},
	}
	for _, ns := range []string{"ns0", "ns1", "missing"} {
		for _, pod := range pods {
			want := scanServicesFor(store, ns, pod)
			got := index.servicesFor(ns, pod)
			if !want.Equal(got) {
				t.Errorf("ns %s pod labels %v: got %v want %v", ns, pod, sets.List(got), sets.List(want))
			}
		}
	}
	// Deleting everything must leave the index empty.
	for _, obj := range store.List() {
		del(obj.(*v1.Service))
	}
	if len(index.services) != 0 || len(index.buckets) != 0 || len(index.pairCounts) != 0 {
		t.Errorf("index not empty after deleting all services: %d services, %d buckets, %d pairs",
			len(index.services), len(index.buckets), len(index.pairCounts))
	}
}

// One namespace, Services selecting svc=<name>,active=true, as in the load test.
func BenchmarkServicesForPod(b *testing.B) {
	for _, services := range []int{1000, 5000, 10000} {
		index := newServiceSelectorIndex()
		store := cache.NewStore(cache.MetaNamespaceKeyFunc)
		for i := 0; i < services; i++ {
			svc := testService("ns", fmt.Sprintf("svc-%d", i), map[string]string{"svc": fmt.Sprintf("svc-%d", i), "active": "true"})
			index.set(svc)
			_ = store.Add(svc)
		}
		pod := labels.Set{"svc": "svc-7", "active": "true", "role": "pc", "group": "ep-test"}
		b.Run(fmt.Sprintf("scan-%d", services), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_ = scanServicesFor(store, "ns", pod)
			}
		})
		b.Run(fmt.Sprintf("index-%d", services), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_ = index.servicesFor("ns", pod)
			}
		})
	}
}
