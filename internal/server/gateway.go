// Copyright 2026 Google LLC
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

package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *Server) GetGateway(ctx context.Context, req *v1alpha1.GetGatewayRequest) (*v1alpha1.Gateway, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	gw, err := s.store.GetGateway(ctx, atespace, req.Name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "gateway %q not found in atespace %q", req.Name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting gateway: %v", err)
	}
	return gw, nil
}

func (s *Server) ListGateways(ctx context.Context, req *v1alpha1.ListGatewaysRequest) (*v1alpha1.ListGatewaysResponse, error) {
	if errs := apivalidation.ValidateListGatewaysRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := req.GetAtespace()
	offset, size, err := pageStart(atespace, req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	gateways, err := s.store.ListGateways(ctx, atespace)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing gateways: %v", err)
	}
	// The store returns every gateway; the page starts at offset.
	gateways, next := pageOf(gateways[min(offset, int64(len(gateways))):], atespace, offset, size)
	return &v1alpha1.ListGatewaysResponse{Gateways: gateways, NextPageToken: next}, nil
}

func (s *Server) CreateGateway(ctx context.Context, req *v1alpha1.CreateGatewayRequest) (*v1alpha1.Gateway, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "gateway required")
	}
	// Validate the request, including the object within it.
	if errs := apivalidation.ValidateCreateGatewayRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	return s.saveGateway(ctx, req.Gateway, true)
}

func (s *Server) UpdateGateway(ctx context.Context, req *v1alpha1.UpdateGatewayRequest) (*v1alpha1.Gateway, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "gateway required")
	}
	// Validate the request, including the object within it.
	if errs := apivalidation.ValidateUpdateGatewayRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	return s.saveGateway(ctx, req.Gateway, false)
}

// saveGateway saves gw. The gateway must be new when create is set, and must
// exist otherwise.
func (s *Server) saveGateway(ctx context.Context, gw *v1alpha1.Gateway, create bool) (*v1alpha1.Gateway, error) {
	atespace := atespaceOrDefault(gw.Metadata.Atespace)
	gwName := gw.Metadata.Name

	// Acquire exclusive lock for this gateway
	unlock, err := s.locker.Lock(ctx, "gateway", atespace, gwName)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking gateway %s/%s: %v", atespace, gwName, err)
	}
	defer unlock()

	existing, err := s.store.GetGateway(ctx, atespace, gwName)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "getting gateway: %v", err)
	}
	exists := err == nil
	if create && exists {
		return nil, status.Errorf(codes.AlreadyExists, "gateway %q already exists in atespace %q", gwName, atespace)
	}
	if !create && !exists {
		return nil, status.Errorf(codes.NotFound, "gateway %q not found in atespace %q", gwName, atespace)
	}
	gw.Metadata = defaultMetadata(gw.Metadata, existing.GetMetadata())

	if err := s.store.SaveGateway(ctx, gw); err != nil {
		return nil, status.Errorf(codes.Internal, "saving gateway: %v", err)
	}
	if !create {
		if err := s.applyGatewayToTasks(ctx, gw, existing); err != nil {
			return nil, err
		}
	}
	return gw, nil
}

// gatewayApplyConcurrency bounds how many bound tasks UpdateGateway updates at once.
const gatewayApplyConcurrency = 8

// applyGatewayToTasks gives every task that binds gw its rules. It tries every
// task, and its error names the ones that failed. If Agent Substrate refuses the
// rules, it saves previous again and gives it back to the tasks it changed.
func (s *Server) applyGatewayToTasks(ctx context.Context, gw, previous *v1alpha1.Gateway) error {
	atespace, gwName := atespaceOrDefault(gw.Metadata.Atespace), gw.Metadata.Name
	names, err := s.taskNamesByGateway(ctx, atespace, gwName, 0)
	if err != nil {
		return status.Errorf(codes.Internal, "gateway %q saved, but listing the tasks that bind it failed: %v", gwName, err)
	}
	applied, failed := s.applyGatewayToNamedTasks(ctx, atespace, names, gw)
	var refused []error
	for _, err := range failed {
		if status.Code(err) == codes.InvalidArgument {
			refused = append(refused, err)
		}
	}
	if len(refused) > 0 {
		// The request's context may already be done; the restore must still run.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if err := s.store.SaveGateway(ctx, previous); err != nil {
			return status.Errorf(codes.Internal, "Agent Substrate refused gateway %q's rules (%v), and restoring its previous rules failed: %v", gwName, errors.Join(refused...), err)
		}
		if _, undoFailed := s.applyGatewayToNamedTasks(ctx, atespace, applied, previous); len(undoFailed) > 0 {
			slog.Error("restoring a refused gateway's previous rules failed", "atespace", atespace, "gateway", gwName, "error", errors.Join(undoFailed...))
		}
		return status.Errorf(codes.InvalidArgument, "Agent Substrate refused gateway %q's rules; the gateway was not changed: %v", gwName, errors.Join(refused...))
	}
	if len(failed) > 0 {
		return status.Errorf(codes.Unavailable, "gateway %q saved, but applying it to %d of %d bound tasks failed; apply it again to retry: %v",
			gwName, len(failed), len(names), errors.Join(failed...))
	}
	return nil
}

// applyGatewayToNamedTasks gives gw's rules to the named tasks that still bind
// it. It waits for every task's lock at once, and updates at most
// gatewayApplyConcurrency actors at a time. It returns the tasks it changed and
// one error per task that failed.
func (s *Server) applyGatewayToNamedTasks(ctx context.Context, atespace string, names []string, gw *v1alpha1.Gateway) (applied []string, failed []error) {
	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		sem = make(chan struct{}, gatewayApplyConcurrency)
	)
	for _, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := s.applyGatewayToTask(ctx, atespace, name, gw, sem)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				slog.Error("applying gateway to task failed", "atespace", atespace, "gateway", gw.Metadata.Name, "task", name, "error", err)
				failed = append(failed, fmt.Errorf("task %q: %w", name, err))
				return
			}
			if ok {
				slog.Info("applied gateway to task", "atespace", atespace, "gateway", gw.Metadata.Name, "task", name)
				applied = append(applied, name)
			}
		}()
	}
	wg.Wait()
	return applied, failed
}

// applyGatewayToTask gives gw's rules to the task under its lock, holding a slot
// of sem while it calls the store and Agent Substrate. Waiting for the lock and
// the slot together takes at most gatewayTaskLockTimeout.
func (s *Server) applyGatewayToTask(ctx context.Context, atespace, taskName string, gw *v1alpha1.Gateway, sem chan struct{}) (bool, error) {
	lockCtx, cancel := context.WithTimeout(ctx, s.gatewayTaskLockTimeout)
	defer cancel()
	unlock, err := s.locker.Lock(lockCtx, "task", atespace, taskName)
	if err != nil {
		return false, fmt.Errorf("waiting for the task's lock: %w", err)
	}
	defer unlock()
	// The wait for a slot shares the lock wait's budget, so a stalled update elsewhere cannot keep this task locked.
	select {
	case sem <- struct{}{}:
	case <-lockCtx.Done():
		return false, fmt.Errorf("waiting for a free update slot: %w", lockCtx.Err())
	}
	defer func() { <-sem }()
	// The task may have been deleted, or recreated with another binding, since it was listed.
	task, err := s.getStoredTask(ctx, atespace, taskName)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading task: %w", err)
	}
	if task.GetSpec().GetGateway().GetName() != gw.Metadata.Name {
		return false, nil
	}
	return s.taskManager.ApplyGateway(ctx, atespace, taskName, gw)
}

func (s *Server) DeleteGateway(ctx context.Context, req *v1alpha1.DeleteGatewayRequest) (*emptypb.Empty, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	gwName := req.Name

	// Acquire exclusive lock for this gateway
	unlock, err := s.locker.Lock(ctx, "gateway", atespace, gwName)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking gateway %s/%s: %v", atespace, gwName, err)
	}
	defer unlock()

	if _, err := s.store.GetGateway(ctx, atespace, gwName); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "gateway %q not found in atespace %q", gwName, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting gateway: %v", err)
	}
	task, err := s.findTaskByGateway(ctx, atespace, gwName)
	if err != nil {
		return nil, err
	}
	if task != "" {
		return nil, status.Errorf(codes.FailedPrecondition, "gateway %q in atespace %q is still bound by task %q", gwName, atespace, task)
	}
	if err := s.store.DeleteGateway(ctx, atespace, gwName); err != nil {
		return nil, status.Errorf(codes.Internal, "deleting gateway: %v", err)
	}
	return &emptypb.Empty{}, nil
}
