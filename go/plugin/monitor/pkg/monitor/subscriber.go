// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"sync"
	"time"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

type NodeDataSubscriber struct {
	Ch        chan *types.NodeData
	StartTime time.Time
}

type SubscriberManager struct {
	subscribers sync.Map
}

var (
	subscriberManagerInstance *SubscriberManager
	once                      sync.Once
)

func GetSubscriberManagerInstance() *SubscriberManager {
	once.Do(func() {
		subscriberManagerInstance = &SubscriberManager{}
	})
	return subscriberManagerInstance
}

func (r *SubscriberManager) AddSubscriber(jobID uint32, subscriber *NodeDataSubscriber) {
	r.subscribers.Store(jobID, subscriber)
}

func (r *SubscriberManager) DeleteSubscriber(jobID uint32) {
	r.subscribers.Delete(jobID)
}

func (r *SubscriberManager) Close() {
	r.subscribers.Range(func(key, _ any) bool {
		if value, loaded := r.subscribers.LoadAndDelete(key); loaded {
			if sub, ok := value.(*NodeDataSubscriber); ok {
				close(sub.Ch)
			}
		}
		return true
	})
}
