// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"sync"
	"time"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/db"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/gpu"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/ipmi"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/rapl"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/sysload"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

type NodeMonitor struct {
	samplePeriod time.Duration

	raplReader    *rapl.RAPLReader
	ipmiReader    *ipmi.IPMIReader
	gpuReader     *gpu.Reader
	sysLoadReader *sysload.SystemLoadReader
	jobMonitor    *JobMonitor

	mu        sync.Mutex
	started   bool
	stopped   bool
	stopCh    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

func (r *NodeMonitor) Start() {
	r.mu.Lock()
	if r.started || r.stopped {
		r.mu.Unlock()
		return
	}
	if r.stopCh == nil {
		r.stopCh = make(chan struct{})
	}
	r.started = true
	r.wg.Go(r.collectNodeEnergy)
	r.mu.Unlock()
}

func (r *NodeMonitor) collectNodeEnergy() {
	if r.samplePeriod <= 0 {
		log.Errorf("invalid node monitor sample period: %s", r.samplePeriod)
		return
	}
	ticker := time.NewTicker(r.samplePeriod)
	defer ticker.Stop()

	metricsCollector := func() *types.NodeData {
		data := &types.NodeData{
			Timestamp: time.Now(),
			NodeID:    getNodeID(),
		}

		if r.raplReader != nil {
			if raplData := r.raplReader.GetMetrics(); raplData != nil {
				data.RAPL = *raplData
			}
		}

		if r.ipmiReader != nil {
			if ipmiData := r.ipmiReader.GetMetrics(); ipmiData != nil {
				data.IPMI = *ipmiData
			}
		}

		if r.gpuReader != nil {
			if gpuData := r.gpuReader.GetMetrics(); gpuData != nil {
				data.GPU = *gpuData
			}
		}

		if r.sysLoadReader != nil {
			if sysData := r.sysLoadReader.GetMetrics(); sysData != nil {
				data.SystemLoad = *sysData
			}
		}

		if r.jobMonitor != nil {
			data.JobMetrics = r.jobMonitor.GetJobMetrics()
		}

		if r.raplReader != nil {
			r.raplReader.LogMetrics(&data.RAPL)
		}
		if r.ipmiReader != nil {
			r.ipmiReader.LogMetrics(&data.IPMI)
		}
		if r.gpuReader != nil {
			r.gpuReader.LogMetrics(&data.GPU)
		}
		if r.sysLoadReader != nil {
			r.sysLoadReader.LogMetrics(&data.SystemLoad)
		}

		return data
	}

	for {
		select {
		case <-ticker.C:
			select {
			case <-r.stopCh:
				return
			default:
			}
			data := metricsCollector()
			select {
			case <-r.stopCh:
				return
			default:
			}
			r.broadcastNodeData(data)
			if dbInst := db.GetInstance(); dbInst != nil {
				if err := dbInst.SaveNodeEnergy(data); err != nil {
					log.Errorf("Error saving node energy data: %v", err)
				}
			}
		case <-r.stopCh:
			return
		}
	}
}

func (r *NodeMonitor) broadcastNodeData(data *types.NodeData) {
	subscriberManager := GetSubscriberManagerInstance()
	subscriberManager.subscribers.Range(func(key, value any) bool {
		if sub, ok := value.(*NodeDataSubscriber); ok {
			if data.Timestamp.After(sub.StartTime) {
				select {
				case sub.Ch <- data:
				default:
					log.Warnf("job %v channel full, skipping data", key)
				}
			}
		}
		return true
	})
}

func (r *NodeMonitor) requestStop() {
	r.mu.Lock()
	if !r.stopped {
		r.stopped = true
		if r.stopCh != nil {
			close(r.stopCh)
		}
	}
	r.mu.Unlock()
}

func (r *NodeMonitor) Close() {
	r.closeOnce.Do(func() {
		r.requestStop()
		r.wg.Wait()

		if r.raplReader != nil {
			if err := r.raplReader.Close(); err != nil {
				log.Errorf("error closing RAPL reader: %v", err)
			}
		}
		if r.ipmiReader != nil {
			if err := r.ipmiReader.Close(); err != nil {
				log.Errorf("error closing IPMI reader: %v", err)
			}
		}
		if r.gpuReader != nil {
			if err := r.gpuReader.Close(); err != nil {
				log.Errorf("error closing GPU reader: %v", err)
			}
		}
		if r.sysLoadReader != nil {
			r.sysLoadReader.Close()
		}
	})
}
