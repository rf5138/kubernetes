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
	discovery "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	corelisters "k8s.io/client-go/listers/core/v1"
	discoverylisters "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/cache"
	endpointslicerec "k8s.io/endpointslice"
)

func newPodIndexController(t testing.TB) *Controller {
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	if err := indexer.AddIndexers(cache.Indexers{podLabelPairIndex: podLabelPairIndexFunc}); err != nil {
		t.Fatal(err)
	}
	c := &Controller{podIndexer: indexer, podLister: corelisters.NewPodLister(indexer)}
	c.podLabelPairs.counts = map[string]int{}
	return c
}

// addPod, updatePod and deletePod do what the informer does: update the store, then call the handler.
func (c *Controller) addPod(pod *v1.Pod) {
	_ = c.podIndexer.Add(pod)
	c.updatePodLabelPairCounts(nil, pod)
}

func (c *Controller) updatePod(pod *v1.Pod) {
	old, _, _ := c.podIndexer.Get(pod)
	_ = c.podIndexer.Update(pod)
	c.updatePodLabelPairCounts(old, pod)
}

func (c *Controller) deletePod(pod *v1.Pod) {
	_ = c.podIndexer.Delete(pod)
	c.updatePodLabelPairCounts(pod, nil)
}

func TestPodsForSelectorMatchesLister(t *testing.T) {
	c := newPodIndexController(t)
	for i := 0; i < 200; i++ {
		ns := fmt.Sprintf("ns%d", i%2)
		pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("p%d", i),
			Labels: map[string]string{"app": fmt.Sprintf("a%d", i%10), "tier": fmt.Sprintf("t%d", i%3), "common": "x"}}}
		if i%7 == 0 {
			pod.Labels = nil
		}
		c.addPod(pod)
	}
	// Relabel one pod so the index must follow label updates.
	moved := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns0", Name: "p2", Labels: map[string]string{"app": "a0", "common": "x"}}}
	c.updatePod(moved)
	c.deletePod(&v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: "p5"}})
	selectors := []map[string]string{
		{"app": "a1"}, {"app": "a1", "tier": "t1"}, {"common": "x", "app": "a3"},
		{"app": "none"}, {"app": "a0", "missing": "y"}, {},
	}
	for _, ns := range []string{"ns0", "ns1", "other"} {
		for _, sel := range selectors {
			full := labels.Set(sel).AsSelectorPreValidated()
			want, _ := c.podLister.Pods(ns).List(full)
			got, err := c.podsForSelector(ns, sel, full)
			if err != nil {
				t.Fatal(err)
			}
			w, g := sets.New[string](), sets.New[string]()
			for _, p := range want {
				w.Insert(p.Name)
			}
			for _, p := range got {
				g.Insert(p.Name)
			}
			if !w.Equal(g) || len(got) != len(want) {
				t.Errorf("ns %s selector %v: got %v want %v", ns, sel, sets.List(g), sets.List(w))
			}
		}
	}
}

// One namespace, one Service per 3 pods; the Service selector is one unique label plus a shared one.
func BenchmarkPodsForSelector(b *testing.B) {
	for _, pods := range []int{1000, 15000, 50000} {
		c := newPodIndexController(b)
		for i := 0; i < pods; i++ {
			c.addPod(&v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: fmt.Sprintf("p%d", i),
				Labels: map[string]string{"svc": fmt.Sprintf("s%d", i/3), "active": "true"}}})
		}
		for name, sel := range map[string]map[string]string{
			"one-label":  {"svc": "s7"},
			"two-labels": {"svc": "s7", "active": "true"},
		} {
			full := labels.Set(sel).AsSelectorPreValidated()
			b.Run(fmt.Sprintf("%s/lister-%d", name, pods), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					_, _ = c.podLister.Pods("ns").List(full)
				}
			})
			b.Run(fmt.Sprintf("%s/index-%d", name, pods), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					_, _ = c.podsForSelector("ns", sel, full)
				}
			})
		}
	}
}

func TestEndpointSlicesForServiceMatchesLister(t *testing.T) {
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := indexer.AddIndexers(cache.Indexers{endpointSliceServiceIndex: endpointSliceServiceIndexFunc}); err != nil {
		t.Fatal(err)
	}
	c := &Controller{endpointSliceIndexer: indexer, endpointSliceLister: discoverylisters.NewEndpointSliceLister(indexer),
		reconciler: endpointslicerec.NewReconciler(nil, nil, 100, nil, nil, nil, ControllerName)}
	managed := c.reconciler.GetControllerName()
	for i := 0; i < 60; i++ {
		l := map[string]string{discovery.LabelServiceName: fmt.Sprintf("svc%d", i%5), discovery.LabelManagedBy: managed}
		if i%7 == 0 {
			l[discovery.LabelManagedBy] = "someone-else"
		}
		if i%11 == 0 {
			delete(l, discovery.LabelServiceName)
		}
		_ = indexer.Add(&discovery.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Namespace: fmt.Sprintf("ns%d", i%2), Name: fmt.Sprintf("s%d", i), Labels: l}})
	}
	for _, ns := range []string{"ns0", "ns1", "other"} {
		for i := 0; i < 6; i++ {
			name := fmt.Sprintf("svc%d", i)
			sel := labels.Set{discovery.LabelServiceName: name, discovery.LabelManagedBy: managed}.AsSelectorPreValidated()
			want, _ := c.endpointSliceLister.EndpointSlices(ns).List(sel)
			got, err := c.endpointSlicesForService(ns, name)
			if err != nil {
				t.Fatal(err)
			}
			w, g := sets.New[string](), sets.New[string]()
			for _, s := range want {
				w.Insert(s.Name)
			}
			for _, s := range got {
				g.Insert(s.Name)
			}
			if !w.Equal(g) {
				t.Errorf("ns %s service %s: got %v want %v", ns, name, sets.List(g), sets.List(w))
			}
		}
	}
}
