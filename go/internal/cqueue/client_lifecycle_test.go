// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package cqueue

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type renewingQueueTestServer struct {
	protos.UnimplementedCraneCtldServer
	ca  *x509.Certificate
	key *rsa.PrivateKey

	mu           sync.Mutex
	nextSerial   int64
	activeSerial string
	confirmed    bool
	signCalls    int
}

func (s *renewingQueueTestServer) SignUserCertificate(_ context.Context, req *protos.SignUserCertificateRequest) (*protos.SignUserCertificateResponse, error) {
	block, _ := pem.Decode([]byte(req.GetCsrContent()))
	if block == nil {
		return nil, status.Error(codes.InvalidArgument, "missing CSR")
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, err
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.signCalls++
	s.nextSerial++
	serial := big.NewInt(s.nextSerial)
	cert := &x509.Certificate{
		SerialNumber: serial,
		Subject:      csr.Subject,
		DNSNames:     csr.DNSNames,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, s.ca, csr.PublicKey, s.key)
	if err != nil {
		return nil, err
	}
	s.activeSerial = serial.String()
	s.confirmed = false
	return &protos.SignUserCertificateResponse{
		Ok:          true,
		Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
	}, nil
}

func (s *renewingQueueTestServer) ConfirmUserCertificate(ctx context.Context, _ *protos.ConfirmUserCertificateRequest) (*protos.ConfirmUserCertificateResponse, error) {
	serial, err := peerSerial(ctx)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeSerial != serial {
		return &protos.ConfirmUserCertificateResponse{Ok: false, Reason: protos.ErrCode_ERR_INVALID_PARAM}, nil
	}
	s.confirmed = true
	return &protos.ConfirmUserCertificateResponse{Ok: true}, nil
}

func (s *renewingQueueTestServer) requireActiveCert(ctx context.Context) error {
	serial, err := peerSerial(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.confirmed || s.activeSerial == "" || s.activeSerial != serial {
		return status.Error(codes.Unauthenticated, "certificate not active")
	}
	return nil
}

func (s *renewingQueueTestServer) QueryJobsInfo(ctx context.Context, _ *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error) {
	if err := s.requireActiveCert(ctx); err != nil {
		return nil, err
	}
	return &protos.QueryJobsInfoReply{Ok: true}, nil
}

func (s *renewingQueueTestServer) QueryJobStates(ctx context.Context, _ *protos.QueryJobStatesRequest) (*protos.QueryJobStatesReply, error) {
	if err := s.requireActiveCert(ctx); err != nil {
		return nil, err
	}
	return &protos.QueryJobStatesReply{Ok: true, TotalCount: 1}, nil
}

func peerSerial(ctx context.Context) (string, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "missing peer")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
		return "", status.Error(codes.Unauthenticated, "missing client certificate")
	}
	return tlsInfo.State.PeerCertificates[0].SerialNumber.String(), nil
}

func startRenewingQueueServer(t *testing.T) (*util.Config, *renewingQueueTestServer) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cqueue test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		DNSNames:              []string{"*.example.test"},
	}
	der, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	serverCert, err := tls.X509KeyPair(caPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(caPEM)
	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.VerifyClientCertIfGiven,
		ClientCAs:    clientCAs,
		MinVersion:   tls.VersionTLS13,
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &renewingQueueTestServer{ca: ca, key: key, nextSerial: 100}
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsCfg)))
	protos.RegisterCraneCtldServer(grpcServer, srv)
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	caPath := filepath.Join(root, "ca.pem")
	if err := os.WriteFile(caPath, caPEM, 0644); err != nil {
		t.Fatal(err)
	}
	userDir := filepath.Join(root, "user")
	if err := os.MkdirAll(userDir, 0700); err != nil {
		t.Fatal(err)
	}
	// Seed a stale certificate pair so the poll must trigger certificate renewal.
	if err := os.WriteFile(filepath.Join(userDir, "user.key"), keyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(userDir, "user.pem"), caPEM, 0644); err != nil {
		t.Fatal(err)
	}

	return &util.Config{
		ControlMachine:      host,
		CraneCtldListenPort: port,
		TlsConfig: util.TLSConfig{
			Enabled:              true,
			CaFilePath:           caPath,
			ExternalCertFilePath: caPath,
			DomainSuffix:         "example.test",
			UserTlsCertPath:      userDir,
		},
	}, srv
}

func TestCqueuePollRetiresRefreshedClient(t *testing.T) {
	for _, tc := range []struct {
		name string
		poll func(*util.Config) error
	}{
		{
			name: "QueryJobsInfo",
			poll: func(cfg *util.Config) error {
				reply, err := queryJobsInfoWithConfig(cfg)
				if err != nil {
					return err
				}
				if !reply.GetOk() {
					t.Fatalf("unexpected reply: %v", reply)
				}
				return nil
			},
		},
		{
			name: "QueryJobStates",
			poll: func(cfg *util.Config) error {
				reply, err := queryJobStatesWithConfig(cfg)
				if err != nil {
					return err
				}
				if !reply.GetOk() || reply.GetTotalCount() != 1 {
					t.Fatalf("unexpected reply: %v", reply)
				}
				return nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, srv := startRenewingQueueServer(t)

			origNew := newCtldClient
			t.Cleanup(func() { newCtldClient = origNew })

			var (
				capturedClient protos.CraneCtldClient
				closedCount    int
			)
			newCtldClient = func(c *util.Config) (protos.CraneCtldClient, func() error) {
				client, closeFn := util.GetClosableStubToCtldByConfig(c)
				capturedClient = client
				t.Cleanup(func() { _ = closeFn() })
				return client, func() error {
					closedCount++
					return closeFn()
				}
			}

			if err := tc.poll(cfg); err != nil {
				t.Fatalf("poll failed: %v", err)
			}

			srv.mu.Lock()
			signs := srv.signCalls
			srv.mu.Unlock()
			if signs != 1 {
				t.Fatalf("expected poll to trigger 1 certificate renewal, got %d", signs)
			}
			if closedCount != 1 {
				t.Fatalf("expected poll to close its client once, got %d", closedCount)
			}
			if capturedClient == nil {
				t.Fatal("expected poll to allocate a ctld client")
			}

			// Verify the renewed transport was retired by checking a post-poll RPC fails with Canceled.
			_, err := capturedClient.QueryJobStates(t.Context(), &protos.QueryJobStatesRequest{})
			if status.Code(err) != codes.Canceled {
				t.Fatalf("post-poll RPC on retired client got %v (code=%v), want Canceled", err, status.Code(err))
			}
		})
	}
}
