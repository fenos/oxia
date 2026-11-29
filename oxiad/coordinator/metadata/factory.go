// Copyright 2023-2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package metadata

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go.uber.org/multierr"

	"github.com/oxia-db/oxia/common/failpoint"
	commonproto "github.com/oxia-db/oxia/common/proto"
	metadatacommon "github.com/oxia-db/oxia/oxiad/common/metadata"
	metadatacodec "github.com/oxia-db/oxia/oxiad/common/metadata/codec"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider/file"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider/kubernetes"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider/memory"
	"github.com/oxia-db/oxia/oxiad/coordinator/metadata/provider/raft"
	"github.com/oxia-db/oxia/oxiad/coordinator/option"
)

var _ raft.Interceptor = &Factory{}

type Factory struct {
	mu sync.Mutex

	closeOnce sync.Once
	closeErr  error

	statusProvider  provider.Provider[*commonproto.ClusterStatus]
	configProvider  provider.Provider[*commonproto.ClusterConfiguration]
	coordinatorName string
	raft            *raft.Raft
	raftInterceptor raft.Interceptor
}

// OnApplied forwards an entry raft applied to the interceptor. Raft calls
// it from its own goroutine as soon as its group starts, while New may
// still be setting the interceptor: the lock orders the two.
func (f *Factory) OnApplied(key string, data []byte, version int64) {
	f.mu.Lock()
	interceptor := f.raftInterceptor
	f.mu.Unlock()

	if interceptor == nil {
		return
	}
	interceptor.OnApplied(key, data, version)
}

func New(ctx context.Context, options *option.Options) (*Factory, error) {
	if options == nil {
		return nil, errors.New("options must not be nil")
	}
	var err error
	meta := options.Metadata
	if err := meta.ApplyLegacyClusterConfigPath(options.Cluster.ConfigPath); err != nil {
		return nil, err
	}
	factory := &Factory{
		coordinatorName: meta.Name,
	}
	switch meta.ProviderName {
	case metadatacommon.NameMemory:
		factory.statusProvider = memory.NewProvider(metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, meta.Name) //nolint:contextcheck // the memory provider owns its context
		factory.configProvider = memory.NewProvider(metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, meta.Name)  //nolint:contextcheck // the memory provider owns its context
	case metadatacommon.NameFile:
		if factory.statusProvider, err = file.NewProvider(ctx, meta.File.StatusPath(), metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, meta.Name); err != nil {
			return nil, err
		}
		if factory.configProvider, err = file.NewProvider(ctx, meta.File.ConfigPath(), metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, meta.Name); err != nil {
			return nil, err
		}
	case metadatacommon.NameConfigMap:
		client, err := kubernetes.NewDefaultClientset()
		if err != nil {
			return nil, err
		}
		factory.configProvider = kubernetes.NewProvider(ctx, client, meta.Kubernetes.Namespace, meta.Kubernetes.ConfigNameOrDefault(), metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled, meta.Name)
		factory.statusProvider = kubernetes.NewProvider(ctx, client, meta.Kubernetes.Namespace, meta.Kubernetes.StatusNameOrDefault(), metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled, meta.Name)
	case metadatacommon.NameRaft:
		if factory.raft, err = raft.NewFromConfig(raft.Config{Address: meta.Raft.Address, Peers: meta.Raft.Peers, BootstrapNodes: meta.Raft.BootstrapNodes, DataDir: meta.Raft.DataDir}, factory); err != nil {
			return nil, fmt.Errorf("failed to create raft metadata provider: %w", err)
		}
		// From here on the raft group may apply entries, and call the
		// factory as its interceptor, while the factory is still being
		// built: a test makes such a call in that window.
		if started, ok := failpoint.Eval[func(raft.Interceptor)]("metadata.raftStarted"); ok {
			started(factory)
		}
		configProvider := raft.NewProvider(ctx, factory.raft, metadatacodec.ClusterConfigCodec, metadatacommon.WatchEnabled)
		// Raft apply callbacks only drive the config watch today.
		// Status watch is intentionally unsupported; if we add it later,
		// this needs to fan out to the status provider too. Raft may call
		// OnApplied already, so the interceptor is set under the lock.
		factory.mu.Lock()
		factory.configProvider = configProvider
		factory.raftInterceptor = configProvider
		factory.mu.Unlock()
		// An entry raft applied after the provider's watch first loaded
		// the config, and before the interceptor was set, found none: one
		// more reload covers it. The signal never blocks.
		configProvider.OnApplied(metadatacodec.ClusterConfigCodec.GetKey(), nil, 0)
		factory.statusProvider = raft.NewProvider(ctx, factory.raft, metadatacodec.ClusterStatusCodec, metadatacommon.WatchDisabled)
	default:
		return nil, errors.New(`must be one of "memory", "configmap", "raft" or "file"`)
	}
	return factory, nil
}

func (f *Factory) CreateMetadata(ctx context.Context) Metadata {
	f.mu.Lock()
	statusProvider := f.statusProvider
	configProvider := f.configProvider
	coordinatorName := f.coordinatorName
	f.mu.Unlock()

	return newDefaultMetadata(ctx, statusProvider, configProvider, coordinatorName)
}

// Membership is the raft group behind the metadata of this coordinator, with
// the raft provider; false with every other provider.
func (f *Factory) Membership() (raft.Membership, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.raft == nil {
		return nil, false
	}
	return f.raft, true
}

// Close closes the metadata providers. It is safe to call more than once,
// and concurrently.
func (f *Factory) Close() error {
	f.closeOnce.Do(func() {
		f.closeErr = f.close()
	})
	return f.closeErr
}

func (f *Factory) close() error {
	f.mu.Lock()
	statusProvider := f.statusProvider
	configProvider := f.configProvider
	metadataRaft := f.raft
	f.mu.Unlock()

	var statusErr error
	if statusProvider != nil {
		statusErr = statusProvider.Close()
	}

	var configErr error
	if configProvider != nil {
		configErr = configProvider.Close()
	}

	var raftErr error
	if metadataRaft != nil {
		raftErr = metadataRaft.Close()
	}
	return multierr.Combine(statusErr, configErr, raftErr)
}
