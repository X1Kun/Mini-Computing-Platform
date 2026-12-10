package task

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const clusterTimeout = 3 * time.Second

var errClusterUnavailable = errors.New("cannot verify the cluster connection")

func (m *Manager) verifyCluster(ctx context.Context, timeout time.Duration) (Binding, error) {
	// Keep the order of UID observations and persisted changes the same,
	// including when an immediate submission overlaps a periodic check.
	select {
	case m.namespaceVerification <- struct{}{}:
		defer func() { <-m.namespaceVerification }()
	case <-ctx.Done():
		return Binding{}, ctx.Err()
	}
	check, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	binding, err := m.store.Binding(check)
	if err != nil {
		return Binding{}, err
	}
	if binding.UID != "" && binding.Namespace != m.namespace {
		return binding, ErrClusterMismatch
	}

	uid, err := m.cluster.NamespaceUID(check)
	if err != nil {
		switch {
		case binding.Mismatch:
			return binding, ErrClusterMismatch
		case binding.UID != "":
			return binding, fmt.Errorf("%w: %v", errClusterUnavailable, err)
		}
		return Binding{}, fmt.Errorf("%w: %v", ErrClusterNotVerified, err)
	}
	if binding.UID != "" {
		return m.recordNamespace(ctx, binding, uid)
	}
	nodes, err := m.cluster.Nodes(check)
	if err != nil {
		return Binding{}, fmt.Errorf("%w: %v", ErrClusterNotVerified, err)
	}
	for _, worker := range m.workers {
		var matched bool
		for _, node := range nodes {
			if node.Name == worker.Name {
				matched = true
				if node.Allocatable != worker.Capacity {
					return Binding{}, fmt.Errorf("%w: %s expected %d allocatable GPUs, got %d",
						ErrClusterNotVerified, worker.Name, worker.Capacity, node.Allocatable)
				}
				break
			}
		}
		if !matched {
			return Binding{}, fmt.Errorf("%w: configured node %s is missing", ErrClusterNotVerified, worker.Name)
		}
	}

	candidate := Binding{Namespace: m.namespace, UID: uid}
	write, cancelWrite := context.WithTimeout(ctx, clusterTimeout)
	defer cancelWrite()
	binding, err = m.store.Bind(write, candidate)
	if err != nil {
		return Binding{}, err
	}
	return m.recordNamespace(ctx, binding, uid)
}

func (m *Manager) recordNamespace(ctx context.Context, binding Binding, uid string) (Binding, error) {
	if binding.Namespace != m.namespace {
		return binding, ErrClusterMismatch
	}
	mismatch := binding.UID != uid
	if binding.Mismatch != mismatch {
		write, cancel := context.WithTimeout(ctx, clusterTimeout)
		defer cancel()
		if err := m.store.SetBindingMismatch(write, binding, mismatch); err != nil {
			return binding, err
		}
		binding.Mismatch = mismatch
	}
	if mismatch {
		return binding, ErrClusterMismatch
	}
	return binding, nil
}
