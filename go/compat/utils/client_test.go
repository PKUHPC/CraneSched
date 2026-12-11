// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package utils

import (
	"context"
	"errors"
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReadQueryRetryPolicy(t *testing.T) {
	unauthenticated := status.Error(codes.Unauthenticated, "expired")
	certificate := status.Error(codes.Unavailable, "certificate expired")
	unavailable := status.Error(codes.Unavailable, "connection refused")
	refreshFailure := errors.New("certificate refresh failed")
	for _, tc := range []struct {
		name                   string
		tls                    bool
		first, refresh, second error
		calls, refreshes       int
		want                   error
	}{
		{"success", true, nil, nil, nil, 1, 0, nil},
		{"no_tls", false, unauthenticated, nil, nil, 1, 0, unauthenticated},
		{"transport", true, unavailable, nil, nil, 1, 0, unavailable},
		{"renew_identity", true, unauthenticated, nil, nil, 2, 1, nil},
		{"renew_transport", true, certificate, nil, nil, 2, 1, nil},
		{"refresh_failure", true, certificate, refreshFailure, nil, 1, 1, refreshFailure},
		{"only_once", true, certificate, nil, certificate, 2, 1, certificate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, refreshes := 0, 0
			err := retryQuery(context.Background(), tc.tls, func() error {
				calls++
				if calls == 1 {
					return tc.first
				}
				return tc.second
			}, func(context.Context) error { refreshes++; return tc.refresh })
			if !errors.Is(err, tc.want) || calls != tc.calls || refreshes != tc.refreshes {
				t.Fatalf("err=%v calls=%d refreshes=%d", err, calls, refreshes)
			}
		})
	}
	for _, phase := range []string{"before_query", "after_query", "after_refresh"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls, refreshes := 0, 0
			if phase == "before_query" {
				cancel()
			}
			err := retryQuery(ctx, true, func() error {
				calls++
				if phase == "after_query" {
					cancel()
				}
				return certificate
			}, func(context.Context) error { refreshes++; cancel(); return nil })
			wantCalls, wantRefreshes := 1, 0
			if phase == "before_query" {
				wantCalls = 0
			}
			if phase == "after_refresh" {
				wantRefreshes = 1
			}
			if !errors.Is(err, context.Canceled) || calls != wantCalls || refreshes != wantRefreshes {
				t.Fatalf("err=%v calls=%d refreshes=%d", err, calls, refreshes)
			}
		})
	}
}

func TestSubmitBatchJobRetryPolicy(t *testing.T) {
	expired := status.Error(codes.Unauthenticated, "Certificate has expired")
	otherAuth := status.Error(codes.Unauthenticated, "invalid user")
	unavailable := status.Error(codes.Unavailable, "response lost")
	refreshFailure := errors.New("certificate refresh failed")
	okReply := &protos.SubmitBatchJobReply{Ok: true, Payload: &protos.SubmitBatchJobReply_JobId{JobId: 42}}

	for _, tc := range []struct {
		name                   string
		tls                    bool
		first, refresh, second error
		calls, refreshes       int
		want                   error
	}{
		{"success", true, nil, nil, nil, 1, 0, nil},
		{"no_tls", false, expired, nil, nil, 1, 0, expired},
		{"other_unauthenticated", true, otherAuth, nil, nil, 1, 0, otherAuth},
		{"transport_error_no_retry", true, unavailable, nil, nil, 1, 0, unavailable},
		{"renew_expired_once", true, expired, nil, nil, 2, 1, nil},
		{"refresh_failure", true, expired, refreshFailure, nil, 1, 1, refreshFailure},
		{"expired_twice_no_third_call", true, expired, nil, expired, 2, 1, expired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, refreshes := 0, 0
			reply, err := retrySubmitBatchJob(context.Background(), tc.tls, func() (*protos.SubmitBatchJobReply, error) {
				calls++
				if calls == 1 {
					if tc.first != nil {
						return nil, tc.first
					}
					return okReply, nil
				}
				if tc.second != nil {
					return nil, tc.second
				}
				return okReply, nil
			}, func(context.Context) error { refreshes++; return tc.refresh })
			if !errors.Is(err, tc.want) || calls != tc.calls || refreshes != tc.refreshes {
				t.Fatalf("err=%v calls=%d refreshes=%d (want err=%v calls=%d refreshes=%d)", err, calls, refreshes, tc.want, tc.calls, tc.refreshes)
			}
			if tc.want == nil && reply.GetJobId() != 42 {
				t.Fatalf("reply=%v, want job 42", reply)
			}
		})
	}

	for _, phase := range []string{"before_submit", "after_submit", "after_refresh"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls, refreshes := 0, 0
			if phase == "before_submit" {
				cancel()
			}
			_, err := retrySubmitBatchJob(ctx, true, func() (*protos.SubmitBatchJobReply, error) {
				calls++
				if phase == "after_submit" {
					cancel()
				}
				return nil, expired
			}, func(context.Context) error {
				refreshes++
				cancel()
				return nil
			})
			wantCalls, wantRefreshes := 1, 0
			if phase == "before_submit" {
				wantCalls = 0
			}
			if phase == "after_refresh" {
				wantRefreshes = 1
			}
			if !errors.Is(err, context.Canceled) || calls != wantCalls || refreshes != wantRefreshes {
				t.Fatalf("err=%v calls=%d refreshes=%d", err, calls, refreshes)
			}
		})
	}
}
