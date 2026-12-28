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
	"sync"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/cache"
)

// serviceSelectorIndex finds the Services that select a pod without listing every Service in the namespace.
// Each Service is filed under one of its own selector pairs, the one the fewest Services use, or under its
// namespace when the selector is empty. A pod can only match a Service whose filing pair is one of the pod's
// labels, so the lookup reads one bucket per pod label and then applies the full selector.
type serviceSelectorIndex struct {
	mu sync.RWMutex
	// pairCounts is the number of Services whose selector has the pair "namespace/key=value".
	pairCounts map[string]int
	// buckets maps a filing key to the keys of the Services filed under it.
	buckets map[string]sets.Set[string]
	// services maps a Service key to what is needed to take it out again and to match it.
	services map[string]indexedService
}

type indexedService struct {
	filedUnder string
	pairs      []string
	selector   map[string]string
}

func newServiceSelectorIndex() *serviceSelectorIndex {
	return &serviceSelectorIndex{
		pairCounts: map[string]int{},
		buckets:    map[string]sets.Set[string]{},
		services:   map[string]indexedService{},
	}
}

func selectorPairKey(namespace, key, value string) string {
	return namespace + "/" + key + "=" + value
}

// set adds the Service, or replaces it if it is already there.
func (i *serviceSelectorIndex) set(service *v1.Service) {
	key := service.Namespace + "/" + service.Name
	i.mu.Lock()
	defer i.mu.Unlock()
	i.removeLocked(key)
	// A nil selector selects nothing; the Service is not indexed.
	if service.Spec.Selector == nil {
		return
	}
	rec := indexedService{selector: service.Spec.Selector, filedUnder: service.Namespace + "/"}
	best := -1
	for k, v := range service.Spec.Selector {
		pair := selectorPairKey(service.Namespace, k, v)
		rec.pairs = append(rec.pairs, pair)
		// The pair with the fewest Services wins; ties go to the smaller key so the choice is stable.
		if n := i.pairCounts[pair]; best < 0 || n < best || (n == best && pair < rec.filedUnder) {
			best, rec.filedUnder = n, pair
		}
	}
	for _, pair := range rec.pairs {
		i.pairCounts[pair]++
	}
	i.services[key] = rec
	if i.buckets[rec.filedUnder] == nil {
		i.buckets[rec.filedUnder] = sets.New[string]()
	}
	i.buckets[rec.filedUnder].Insert(key)
}

// remove takes the Service out, if it is there.
func (i *serviceSelectorIndex) remove(namespace, name string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.removeLocked(namespace + "/" + name)
}

func (i *serviceSelectorIndex) removeLocked(key string) {
	rec, ok := i.services[key]
	if !ok {
		return
	}
	delete(i.services, key)
	for _, pair := range rec.pairs {
		if i.pairCounts[pair]--; i.pairCounts[pair] <= 0 {
			delete(i.pairCounts, pair)
		}
	}
	if bucket := i.buckets[rec.filedUnder]; bucket != nil {
		bucket.Delete(key)
		if bucket.Len() == 0 {
			delete(i.buckets, rec.filedUnder)
		}
	}
}

// servicesFor returns the keys of the Services in the namespace whose selector matches the pod labels.
func (i *serviceSelectorIndex) servicesFor(namespace string, podLabels labels.Set) sets.Set[string] {
	i.mu.RLock()
	defer i.mu.RUnlock()
	result := sets.Set[string]{}
	check := func(bucket string) {
		for key := range i.buckets[bucket] {
			if labels.ValidatedSetSelector(i.services[key].selector).Matches(podLabels) {
				result.Insert(key)
			}
		}
	}
	check(namespace + "/")
	for k, v := range podLabels {
		check(selectorPairKey(namespace, k, v))
	}
	return result
}

// setFromObject and removeFromObject take the object an informer handler gets, which for a delete can be a tombstone.
func (i *serviceSelectorIndex) setFromObject(obj interface{}) {
	if service, ok := obj.(*v1.Service); ok {
		i.set(service)
	}
}

func (i *serviceSelectorIndex) removeFromObject(obj interface{}) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	if service, ok := obj.(*v1.Service); ok {
		i.remove(service.Namespace, service.Name)
	}
}
