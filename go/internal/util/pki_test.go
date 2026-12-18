package util

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type certificateController struct {
	protos.UnimplementedCraneCtldServer
	ca   *x509.Certificate
	key  *rsa.PrivateKey
	mode string
}

func (s *certificateController) SignUserCertificate(_ context.Context, req *protos.SignUserCertificateRequest) (*protos.SignUserCertificateResponse, error) {
	switch s.mode {
	case "rpc":
		return nil, status.Error(codes.Unavailable, "signer unavailable")
	case "rejected":
		return &protos.SignUserCertificateResponse{Ok: false}, nil
	case "invalid":
		return &protos.SignUserCertificateResponse{Ok: true, Certificate: "invalid certificate"}, nil
	}
	block, _ := pem.Decode([]byte(req.CsrContent))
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
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(3), Subject: csr.Subject, DNSNames: csr.DNSNames,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, s.ca, csr.PublicKey, s.key)
	if err != nil {
		return nil, err
	}
	return &protos.SignUserCertificateResponse{Ok: true, Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))}, nil
}

type testCertCA struct {
	ca     *x509.Certificate
	key    *rsa.PrivateKey
	keyPEM []byte
	caPEM  []byte
}

func newTestCertCA(t *testing.T) *testCertCA {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		DNSNames: []string{"*.example.test"},
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return &testCertCA{ca: ca, key: key, keyPEM: keyPEM, caPEM: caPEM}
}

func startCertificateTestServer(t *testing.T, tc *testCertCA, srv protos.CraneCtldServer, verifyClient bool) *Config {
	t.Helper()
	serverCert, err := tls.X509KeyPair(tc.caPEM, tc.keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		MinVersion:   tls.VersionTLS13,
	}
	if verifyClient {
		clientCAs := x509.NewCertPool()
		clientCAs.AppendCertsFromPEM(tc.caPEM)
		tlsCfg.ClientAuth = tls.VerifyClientCertIfGiven
		tlsCfg.ClientCAs = clientCAs
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsCfg)))
	protos.RegisterCraneCtldServer(server, srv)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	caPath := filepath.Join(root, "ca.pem")
	if err := os.WriteFile(caPath, tc.caPEM, 0644); err != nil {
		t.Fatal(err)
	}
	return &Config{
		ControlMachine:      host,
		CraneCtldListenPort: port,
		TlsConfig: TLSConfig{
			CaFilePath:           caPath,
			ExternalCertFilePath: caPath,
			DomainSuffix:         "example.test",
			UserTlsCertPath:      filepath.Join(root, "user"),
		},
	}
}

func certificateFixture(t *testing.T, mode string) (*Config, []byte, []byte) {
	t.Helper()
	tc := newTestCertCA(t)
	config := startCertificateTestServer(t, tc, &certificateController{ca: tc.ca, key: tc.key, mode: mode}, false)
	if err := os.Mkdir(config.TlsConfig.UserTlsCertPath, 0700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"user.key": tc.keyPEM, "user.pem": tc.caPEM} {
		if err := os.WriteFile(filepath.Join(config.TlsConfig.UserTlsCertPath, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return config, tc.keyPEM, tc.caPEM
}

func TestCertificateRenewalFailurePreservesExistingPair(t *testing.T) {
	for _, mode := range []string{"rpc", "rejected", "invalid", "canceled", "save-failed"} {
		t.Run(mode, func(t *testing.T) {
			config, oldKey, oldCert := certificateFixture(t, mode)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if mode == "canceled" {
				cancel()
			}
			if mode == "save-failed" {
				if err := os.Mkdir(filepath.Join(config.TlsConfig.UserTlsCertPath, "user.csr"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			if err := DoSignAndSaveUserCertificateContext(ctx, config); err == nil {
				t.Fatal("expected renewal failure")
			}
			for name, want := range map[string][]byte{"user.key": oldKey, "user.pem": oldCert} {
				got, err := os.ReadFile(filepath.Join(config.TlsConfig.UserTlsCertPath, name))
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("%s changed after failed renewal: %v", name, err)
				}
			}
			entries, err := filepath.Glob(filepath.Join(config.TlsConfig.UserTlsCertPath, ".user.*"))
			if err != nil || len(entries) != 0 {
				t.Fatalf("temporary credentials left behind: %v %v", entries, err)
			}
		})
	}
}

func TestCertificateProvisionAndRenewal(t *testing.T) {
	for _, mode := range []string{"initial", "pkcs1", "pkcs8"} {
		t.Run(mode, func(t *testing.T) {
			config, oldKey, oldCert := certificateFixture(t, "success")
			dir := config.TlsConfig.UserTlsCertPath
			initial := mode == "initial"
			if mode == "pkcs8" {
				block, _ := pem.Decode(oldKey)
				key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
				if err != nil {
					t.Fatal(err)
				}
				der, err := x509.MarshalPKCS8PrivateKey(key)
				if err != nil {
					t.Fatal(err)
				}
				oldKey = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
				if err := os.WriteFile(filepath.Join(dir, "user.key"), oldKey, 0600); err != nil {
					t.Fatal(err)
				}
				if _, err := tls.LoadX509KeyPair(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key")); err != nil {
					t.Fatalf("PKCS#8 fixture is not a usable pair: %v", err)
				}
			}
			if initial {
				for _, name := range []string{"user.key", "user.pem"} {
					if err := os.Remove(filepath.Join(dir, name)); err != nil {
						t.Fatal(err)
					}
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			if err := DoSignAndSaveUserCertificateContext(ctx, config); err != nil {
				t.Fatal(err)
			}
			pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key"))
			if err != nil || pair.Leaf.SerialNumber.Int64() != 3 {
				t.Fatalf("new credentials are not a valid signed pair: %v", err)
			}
			now := time.Now()
			if now.Before(pair.Leaf.NotBefore) || !now.Before(pair.Leaf.NotAfter) {
				t.Fatalf("renewed certificate is outside its validity window: %v to %v", pair.Leaf.NotBefore, pair.Leaf.NotAfter)
			}
			key, err := os.ReadFile(filepath.Join(dir, "user.key"))
			if err != nil || !initial && !bytes.Equal(key, oldKey) {
				t.Fatalf("renewal replaced private key: %v", err)
			}
			cert, err := os.ReadFile(filepath.Join(dir, "user.pem"))
			if err != nil || bytes.Equal(cert, oldCert) {
				t.Fatalf("certificate not renewed: %v", err)
			}
			for name, mode := range map[string]os.FileMode{"user.key": 0600, "user.csr": 0600, "user.pem": 0644} {
				info, err := os.Stat(filepath.Join(dir, name))
				if err != nil || info.Mode().Perm() != mode {
					t.Fatalf("wrong permissions for %s: %v", name, err)
				}
			}
			stage, stageErr := prepareUserCredentialStage(dir, nil, []byte("concurrent key"), nil, true)
			if stageErr != nil {
				t.Fatalf("stage concurrent installation: %v", stageErr)
			}
			defer stage.cleanup()
			if err := stage.commit(ctx, nil); !errors.Is(err, os.ErrExist) {
				// A concurrent first-time signer cannot overwrite the winner's key.
				t.Fatalf("expected key installation conflict: %v", err)
			}
			if _, err := tls.LoadX509KeyPair(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key")); err != nil {
				t.Fatalf("concurrent installation damaged the pair: %v", err)
			}
		})
	}
}

func TestCertificateRenewalRejectsInvalidPrivateKey(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	for name, keyPEM := range map[string][]byte{
		"invalid PEM":     []byte("invalid private key"),
		"invalid PKCS1":   pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: []byte("invalid")}),
		"invalid PKCS8":   pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("invalid")}),
		"non-RSA PKCS8":   pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}),
		"unsupported PEM": pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}),
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			files := map[string][]byte{"user.key": keyPEM, "user.pem": []byte("existing certificate"), "user.csr": []byte("existing CSR")}
			for name, data := range files {
				if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			config := &Config{TlsConfig: TLSConfig{UserTlsCertPath: dir}}
			if err := DoSignAndSaveUserCertificateContext(t.Context(), config); err == nil || !strings.Contains(err.Error(), "invalid user private key") {
				t.Fatalf("got %v, want private-key validation failure", err)
			}
			for name, want := range files {
				got, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("%s changed after failed renewal: %v", name, err)
				}
			}
		})
	}
}

type twoPhaseCertController struct {
	protos.UnimplementedCraneCtldServer
	ca  *x509.Certificate
	key *rsa.PrivateKey

	mu            sync.Mutex
	nextSerial    int64
	activeSerial  string
	confirmed     bool
	signCalls     int
	confirmCalls  int
	revokedSerial []string
	signDelay     time.Duration
	confirmHook   func(attempt int, ctx context.Context) (*protos.ConfirmUserCertificateResponse, error, bool)
}

func (s *twoPhaseCertController) SignUserCertificate(_ context.Context, req *protos.SignUserCertificateRequest) (*protos.SignUserCertificateResponse, error) {
	s.mu.Lock()
	delay := s.signDelay
	s.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.signCalls++
	if s.activeSerial != "" && s.confirmed {
		return &protos.SignUserCertificateResponse{Ok: false, Reason: protos.ErrCode_ERR_DUPLICATE_CERTIFICATE}, nil
	}
	block, _ := pem.Decode([]byte(req.CsrContent))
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
	s.nextSerial++
	serial := big.NewInt(s.nextSerial)
	cert := &x509.Certificate{
		SerialNumber: serial, Subject: csr.Subject, DNSNames: csr.DNSNames,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, s.ca, csr.PublicKey, s.key)
	if err != nil {
		return nil, err
	}
	if s.activeSerial != "" {
		s.revokedSerial = append(s.revokedSerial, s.activeSerial)
	}
	s.activeSerial = serial.String()
	s.confirmed = false
	return &protos.SignUserCertificateResponse{Ok: true, Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))}, nil
}

func (s *twoPhaseCertController) ConfirmUserCertificate(ctx context.Context, _ *protos.ConfirmUserCertificateRequest) (*protos.ConfirmUserCertificateResponse, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing peer")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
		return nil, status.Error(codes.Unauthenticated, "missing client certificate")
	}
	peerSerial := tlsInfo.State.PeerCertificates[0].SerialNumber.String()

	s.mu.Lock()
	s.confirmCalls++
	attempt := s.confirmCalls
	hook := s.confirmHook
	s.mu.Unlock()

	if hook != nil {
		if resp, err, handled := hook(attempt, ctx); handled {
			return resp, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeSerial == "" || s.activeSerial != peerSerial {
		return &protos.ConfirmUserCertificateResponse{Ok: false, Reason: protos.ErrCode_ERR_INVALID_PARAM}, nil
	}
	s.confirmed = true
	return &protos.ConfirmUserCertificateResponse{Ok: true}, nil
}

func twoPhaseCertificateFixture(t *testing.T) (*Config, *twoPhaseCertController) {
	t.Helper()
	tc := newTestCertCA(t)
	ctrl := &twoPhaseCertController{ca: tc.ca, key: tc.key, nextSerial: 100}
	config := startCertificateTestServer(t, tc, ctrl, true)
	return config, ctrl
}

func TestCertificateIssuanceFailsLocallyBeforeCallingServer(t *testing.T) {
	config, ctrl := twoPhaseCertificateFixture(t)
	dir := config.TlsConfig.UserTlsCertPath
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// Keep an existing readable user.key so key lookup succeeds and execution
	// reaches prepareUserCredentialStage before injecting an ENOSPC failure on
	// the certificate staging temp file.
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	if err := os.WriteFile(filepath.Join(dir, "user.key"), keyPEM, 0600); err != nil {
		t.Fatal(err)
	}

	origCreateTemp := createTempCredentialFile
	t.Cleanup(func() { createTempCredentialFile = origCreateTemp })
	var stagedCSR bool
	createTempCredentialFile = func(dir, pattern string) (*os.File, error) {
		if strings.HasPrefix(pattern, ".user.csr-") {
			stagedCSR = true
			return origCreateTemp(dir, pattern)
		}
		if strings.HasPrefix(pattern, ".user.pem-") {
			return nil, syscall.ENOSPC
		}
		return origCreateTemp(dir, pattern)
	}

	err = DoSignAndSaveUserCertificateContext(t.Context(), config)
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("got %v, want ENOSPC from credential staging", err)
	}
	if !stagedCSR {
		t.Fatal("expected execution to reach prepareUserCredentialStage before failing")
	}
	entries, globErr := filepath.Glob(filepath.Join(dir, ".user.*"))
	if globErr != nil || len(entries) != 0 {
		t.Fatalf("temporary staging files left behind: %v %v", entries, globErr)
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if ctrl.signCalls != 0 {
		t.Fatalf("server SignUserCertificate was called %d times despite local staging failure, want 0", ctrl.signCalls)
	}
}

func TestCertificateDirectorySyncFailureSkipsConfirmation(t *testing.T) {
	t.Run("leaf directory sync failure", func(t *testing.T) {
		config, ctrl := twoPhaseCertificateFixture(t)

		origSync := syncCredentialDir
		t.Cleanup(func() { syncCredentialDir = origSync })
		syncCredentialDir = func(string) error {
			return syscall.EIO
		}

		err := DoSignAndSaveUserCertificateContext(t.Context(), config)
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("got %v, want EIO from directory sync", err)
		}
		ctrl.mu.Lock()
		defer ctrl.mu.Unlock()
		if ctrl.signCalls != 1 || ctrl.confirmCalls != 0 || ctrl.confirmed {
			t.Fatalf("unexpected server state after dir sync failure: sign=%d confirm=%d confirmed=%v",
				ctrl.signCalls, ctrl.confirmCalls, ctrl.confirmed)
		}
	})

	t.Run("newly created parent directory sync failure rolls back and skips confirmation", func(t *testing.T) {
		config, ctrl := twoPhaseCertificateFixture(t)
		parent := filepath.Join(t.TempDir(), "nested-parent")
		config.TlsConfig.UserTlsCertPath = filepath.Join(parent, "crane")

		origSync := syncCredentialDir
		t.Cleanup(func() { syncCredentialDir = origSync })
		var synced []string
		syncCredentialDir = func(d string) error {
			synced = append(synced, d)
			if d == parent {
				return syscall.EIO
			}
			return defaultSyncCredentialDir(d)
		}

		err := DoSignAndSaveUserCertificateContext(t.Context(), config)
		if !errors.Is(err, syscall.EIO) {
			t.Fatalf("got %v, want EIO from parent directory sync", err)
		}
		if len(synced) < 2 || synced[0] != config.TlsConfig.UserTlsCertPath || synced[1] != parent {
			t.Fatalf("expected leaf then parent sync order, got %v", synced)
		}
		if _, statErr := os.Stat(parent); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected newly created parent directory to be rolled back, got err=%v", statErr)
		}
		ctrl.mu.Lock()
		defer ctrl.mu.Unlock()
		if ctrl.signCalls != 1 || ctrl.confirmCalls != 0 || ctrl.confirmed {
			t.Fatalf("unexpected server state after parent sync failure: sign=%d confirm=%d confirmed=%v",
				ctrl.signCalls, ctrl.confirmCalls, ctrl.confirmed)
		}
	})
}

func TestCertificateConfirmRetriesIdempotentlyAndHandlesUncertainFailure(t *testing.T) {
	t.Run("retries transient error and confirms", func(t *testing.T) {
		config, ctrl := twoPhaseCertificateFixture(t)
		origDelay := userCertConfirmRetryDelay
		userCertConfirmRetryDelay = time.Millisecond
		t.Cleanup(func() { userCertConfirmRetryDelay = origDelay })

		ctrl.confirmHook = func(attempt int, _ context.Context) (*protos.ConfirmUserCertificateResponse, error, bool) {
			if attempt == 1 {
				return nil, status.Error(codes.Unavailable, "lost reply"), true
			}
			return nil, nil, false
		}
		if err := SignAndSaveUserCertificateContext(t.Context(), config); err != nil {
			t.Fatalf("expected idempotent confirmation retry to succeed, got: %v", err)
		}
		ctrl.mu.Lock()
		defer ctrl.mu.Unlock()
		if ctrl.confirmCalls != 2 || !ctrl.confirmed {
			t.Fatalf("expected 2 confirm attempts and confirmed=true, got calls=%d confirmed=%v", ctrl.confirmCalls, ctrl.confirmed)
		}
	})

	t.Run("bounded timeout retains saved pair for connection", func(t *testing.T) {
		config, ctrl := twoPhaseCertificateFixture(t)
		origTimeout := userCertConfirmTimeout
		origAttempts := userCertConfirmMaxAttempts
		origDelay := userCertConfirmRetryDelay
		userCertConfirmTimeout = 80 * time.Millisecond
		userCertConfirmMaxAttempts = 1
		userCertConfirmRetryDelay = time.Millisecond
		t.Cleanup(func() {
			userCertConfirmTimeout = origTimeout
			userCertConfirmMaxAttempts = origAttempts
			userCertConfirmRetryDelay = origDelay
		})

		ctrl.confirmHook = func(_ int, ctx context.Context) (*protos.ConfirmUserCertificateResponse, error, bool) {
			<-ctx.Done()
			return nil, status.Error(codes.DeadlineExceeded, "confirm stalled"), true
		}

		tlsCfg, err := UpdateTLSConfigContext(t.Context(), config)
		if err != nil {
			t.Fatalf("UpdateTLSConfigContext failed on uncertain confirmation: %v", err)
		}
		if len(tlsCfg.Certificates) != 1 {
			t.Fatalf("expected saved client certificate to be retained on uncertain confirmation, got %d certs", len(tlsCfg.Certificates))
		}
		dir := config.TlsConfig.UserTlsCertPath
		if !hasUsableUserCredentials(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key")) {
			t.Fatal("expected usable saved pair on disk after uncertain confirmation")
		}
	})

	t.Run("explicit rejection is not treated as uncertain", func(t *testing.T) {
		config, ctrl := twoPhaseCertificateFixture(t)
		ctrl.confirmHook = func(_ int, _ context.Context) (*protos.ConfirmUserCertificateResponse, error, bool) {
			return &protos.ConfirmUserCertificateResponse{Ok: false, Reason: protos.ErrCode_ERR_INVALID_PARAM}, nil, true
		}
		err := DoSignAndSaveUserCertificateContext(t.Context(), config)
		if err == nil || IsConfirmUncertainError(err) {
			t.Fatalf("got %v, want definitive confirmation rejection", err)
		}
		if ctrl.confirmCalls != 1 {
			t.Fatalf("explicit rejection must not retry, got %d confirm calls", ctrl.confirmCalls)
		}
	})

	t.Run("temporary database failure on confirm is treated as uncertain", func(t *testing.T) {
		config, ctrl := twoPhaseCertificateFixture(t)
		origAttempts := userCertConfirmMaxAttempts
		origDelay := userCertConfirmRetryDelay
		userCertConfirmMaxAttempts = 2
		userCertConfirmRetryDelay = time.Millisecond
		t.Cleanup(func() {
			userCertConfirmMaxAttempts = origAttempts
			userCertConfirmRetryDelay = origDelay
		})

		ctrl.confirmHook = func(_ int, _ context.Context) (*protos.ConfirmUserCertificateResponse, error, bool) {
			return &protos.ConfirmUserCertificateResponse{Ok: false, Reason: protos.ErrCode_ERR_UPDATE_DATABASE}, nil, true
		}
		tlsCfg, err := UpdateTLSConfigContext(t.Context(), config)
		if err != nil {
			t.Fatalf("UpdateTLSConfigContext failed on transient DB confirm error: %v", err)
		}
		if len(tlsCfg.Certificates) != 1 {
			t.Fatalf("expected saved client certificate on transient DB confirm error, got %d certs", len(tlsCfg.Certificates))
		}
		ctrl.mu.Lock()
		defer ctrl.mu.Unlock()
		if ctrl.confirmCalls != 2 {
			t.Fatalf("expected retries on ERR_UPDATE_DATABASE, got %d calls", ctrl.confirmCalls)
		}
	})
}

func TestCertificateConcurrentRecoverySerializesAndMatchesConfirmedSerial(t *testing.T) {
	config, ctrl := twoPhaseCertificateFixture(t)
	dir := config.TlsConfig.UserTlsCertPath
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	if err := os.WriteFile(filepath.Join(dir, "user.key"), keyPEM, 0600); err != nil {
		t.Fatal(err)
	}

	ctrl.signDelay = 50 * time.Millisecond

	const workers = 4
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- SignAndSaveUserCertificateContext(t.Context(), config)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent recovery failed: %v", err)
		}
	}

	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key"))
	if err != nil {
		t.Fatalf("installed pair unusable after concurrent recovery: %v", err)
	}
	installedCert, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if !ctrl.confirmed || ctrl.signCalls != 1 || ctrl.confirmCalls != 1 {
		t.Fatalf("expected serialized single issuance and confirmation, got sign=%d confirm=%d confirmed=%v",
			ctrl.signCalls, ctrl.confirmCalls, ctrl.confirmed)
	}
	if installedCert.SerialNumber.String() != ctrl.activeSerial {
		t.Fatalf("installed serial %s != confirmed server serial %s",
			installedCert.SerialNumber.String(), ctrl.activeSerial)
	}
}

func TestCertificateTwoPhaseConfirmAndRecoveryAfterSaveFailure(t *testing.T) {
	config, ctrl := twoPhaseCertificateFixture(t)
	dir := config.TlsConfig.UserTlsCertPath
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// Obstruct user.csr with a directory so pre-staging succeeds and the server
	// signs an unconfirmed certificate, then local commit fails.
	if err := os.Mkdir(filepath.Join(dir, "user.csr"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := DoSignAndSaveUserCertificateContext(t.Context(), config); err == nil {
		t.Fatal("expected local commit failure")
	}
	for _, name := range []string{"user.key", "user.pem"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s must be rolled back after failed initial install, got err=%v", name, err)
		}
	}
	entries, err := filepath.Glob(filepath.Join(dir, ".user.*"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("temporary credentials left behind: %v %v", entries, err)
	}

	ctrl.mu.Lock()
	if ctrl.signCalls != 1 || ctrl.confirmCalls != 0 || ctrl.confirmed || ctrl.activeSerial != "101" {
		t.Fatalf("unexpected server state after failed save: sign=%d confirm=%d confirmed=%v serial=%q",
			ctrl.signCalls, ctrl.confirmCalls, ctrl.confirmed, ctrl.activeSerial)
	}
	ctrl.mu.Unlock()

	// Remove obstruction (simulating disk recovery) and retry without admin reset.
	if err := os.Remove(filepath.Join(dir, "user.csr")); err != nil {
		t.Fatal(err)
	}
	if err := SignAndSaveUserCertificateContext(t.Context(), config); err != nil {
		t.Fatalf("expected automatic recovery after local save failure, got: %v", err)
	}
	if !hasUsableUserCredentials(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key")) {
		t.Fatal("expected usable user keypair after recovery")
	}

	ctrl.mu.Lock()
	if ctrl.signCalls != 2 || ctrl.confirmCalls != 1 || !ctrl.confirmed || ctrl.activeSerial != "102" {
		t.Fatalf("unexpected server state after recovery: sign=%d confirm=%d confirmed=%v serial=%q",
			ctrl.signCalls, ctrl.confirmCalls, ctrl.confirmed, ctrl.activeSerial)
	}
	if len(ctrl.revokedSerial) != 1 || ctrl.revokedSerial[0] != "101" {
		t.Fatalf("expected unconfirmed serial 101 to be revoked, got %v", ctrl.revokedSerial)
	}
	ctrl.mu.Unlock()

	// Once confirmed, deleting user.key must still reject re-issuance as duplicate.
	if err := os.Remove(filepath.Join(dir, "user.key")); err != nil {
		t.Fatal(err)
	}
	err = SignAndSaveUserCertificateContext(t.Context(), config)
	if err == nil || !strings.Contains(err.Error(), "already been issued") {
		t.Fatalf("got %v, want duplicate certificate error after confirmed key loss", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "user.key")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("user.key must not be created after duplicate rejection, got err=%v", statErr)
	}
}

func TestSignAndSaveRecoversFromTruncatedCertificate(t *testing.T) {
	config, ctrl := twoPhaseCertificateFixture(t)
	dir := config.TlsConfig.UserTlsCertPath
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	if err := os.WriteFile(filepath.Join(dir, "user.key"), keyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	// Simulate an empty user.pem left behind by a prior ENOSPC write.
	if err := os.WriteFile(filepath.Join(dir, "user.pem"), nil, 0644); err != nil {
		t.Fatal(err)
	}

	if err := SignAndSaveUserCertificateContext(t.Context(), config); err != nil {
		t.Fatalf("expected truncated certificate recovery, got: %v", err)
	}
	if !hasUsableUserCredentials(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key")) {
		t.Fatal("expected valid certificate pair after recovery")
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if !ctrl.confirmed || ctrl.confirmCalls != 1 {
		t.Fatalf("expected recovered certificate to be confirmed, confirmed=%v calls=%d", ctrl.confirmed, ctrl.confirmCalls)
	}
}

func TestUpdateTLSConfigSurfacesDirSyncFailureAndRollsBackWithExistingKey(t *testing.T) {
	config, ctrl := twoPhaseCertificateFixture(t)
	dir := config.TlsConfig.UserTlsCertPath
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	if err := os.WriteFile(filepath.Join(dir, "user.key"), keyPEM, 0600); err != nil {
		t.Fatal(err)
	}

	origSync := syncCredentialDir
	syncCredentialDir = func(string) error { return syscall.EIO }
	t.Cleanup(func() { syncCredentialDir = origSync })

	tlsCfg, err := UpdateTLSConfigContext(t.Context(), config)
	if err == nil || !errors.Is(err, syscall.EIO) || !IsLocalCredentialError(err) {
		t.Fatalf("got tlsCfg=%v err=%v, want LocalCredentialError wrapping EIO", tlsCfg, err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "user.pem")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("user.pem must be rolled back after syncCredentialDir EIO, got err=%v", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "user.key")); statErr != nil {
		t.Fatalf("pre-existing user.key must remain intact after rollback, got err=%v", statErr)
	}
	ctrl.mu.Lock()
	confirmed := ctrl.confirmed
	confirmCalls := ctrl.confirmCalls
	ctrl.mu.Unlock()
	if confirmed || confirmCalls != 0 {
		t.Fatalf("rolled-back certificate must not be confirmed, confirmed=%v calls=%d", confirmed, confirmCalls)
	}
	t.Run("stops before replacement when existing backup read fails with non-ENOENT", func(t *testing.T) {
		dir := t.TempDir()
		keyDest := filepath.Join(dir, "user.key")
		csrDest := filepath.Join(dir, "user.csr")
		pemDest := filepath.Join(dir, "user.pem")
		if err := os.WriteFile(keyDest, []byte("existing-key"), 0600); err != nil {
			t.Fatal(err)
		}
		// Make user.pem a directory so os.ReadFile fails with EISDIR (non-ENOENT).
		if err := os.Mkdir(pemDest, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(csrDest, []byte("existing-csr"), 0600); err != nil {
			t.Fatal(err)
		}

		stage, err := prepareUserCredentialStage(dir, nil, nil, []byte("new-csr"), false)
		if err != nil {
			t.Fatal(err)
		}
		defer stage.cleanup()

		err = stage.commit(t.Context(), []byte("new-pem"))
		if err == nil || !errors.Is(err, syscall.EISDIR) {
			t.Fatalf("got err=%v, want EISDIR from reading existing user.pem", err)
		}
		gotCSR, readErr := os.ReadFile(csrDest)
		if readErr != nil || string(gotCSR) != "existing-csr" {
			t.Fatalf("existing user.csr was modified despite backup read failure: %q %v", gotCSR, readErr)
		}
	})

	t.Run("propagates context deadline from lock acquisition instead of CA-only fallback", func(t *testing.T) {
		config, _ := twoPhaseCertificateFixture(t)
		dir := config.TlsConfig.UserTlsCertPath
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		unlock, err := lockUserCredentialFile(t.Context(), dir)
		if err != nil {
			t.Fatalf("acquire exclusive lock: %v", err)
		}
		released := false
		defer func() {
			if !released {
				unlock()
			}
		}()

		lockInfo, statErr := os.Stat(filepath.Join(dir, userCertLockFileName))
		if statErr != nil || !lockInfo.Mode().IsRegular() {
			t.Fatalf("expected regular lock file %s while locked, got info=%v err=%v", userCertLockFileName, lockInfo, statErr)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		tlsCfg, err := UpdateTLSConfigContext(ctx, config)
		if !errors.Is(err, context.DeadlineExceeded) || tlsCfg != nil {
			t.Fatalf("got tlsCfg=%v err=%v, want nil config and context.DeadlineExceeded", tlsCfg, err)
		}

		unlock()
		released = true
		if _, statErr := os.Stat(filepath.Join(dir, userCertLockFileName)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected %s to be removed on unlock, got err=%v", userCertLockFileName, statErr)
		}
	})
}

func TestUserCredentialLockFileRemovedAtRest(t *testing.T) {
	config, _ := twoPhaseCertificateFixture(t)
	dir := config.TlsConfig.UserTlsCertPath
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}

	if err := SignAndSaveUserCertificateContext(t.Context(), config); err != nil {
		t.Fatalf("SignAndSaveUserCertificateContext: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if len(names) != 3 || names[0] != "user.csr" || names[1] != "user.key" || names[2] != "user.pem" {
		t.Fatalf("expected strictly [user.csr user.key user.pem], got %v", names)
	}

	// Subsequent read-only fast-path check must not recreate .cert.lock.
	if _, err := ensureAndLoadUserCertificateContext(t.Context(), config); err != nil {
		t.Fatalf("fast-path ensure: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, userCertLockFileName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("fast-path read recreated %s: err=%v", userCertLockFileName, statErr)
	}
}

func hasUsableUserCredentials(certPath, keyPath string) bool {
	_, ok := loadUsableUserCredentials(certPath, keyPath)
	return ok
}

func TestConcurrentCallerBlockedUntilDirSyncCompletesOrRollsBack(t *testing.T) {
	config, ctrl := twoPhaseCertificateFixture(t)
	dir := config.TlsConfig.UserTlsCertPath
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}

	syncEntered := make(chan struct{})
	releaseSync := make(chan struct{})
	var failFirst atomic.Bool
	failFirst.Store(true)

	origSync := syncCredentialDir
	syncCredentialDir = func(d string) error {
		if failFirst.Swap(false) {
			close(syncEntered)
			<-releaseSync
			return syscall.EIO
		}
		return origSync(d)
	}
	t.Cleanup(func() { syncCredentialDir = origSync })

	firstErrCh := make(chan error, 1)
	go func() {
		firstErrCh <- SignAndSaveUserCertificateContext(t.Context(), config)
	}()

	// Wait until the first caller has renamed user.pem into place and entered
	// syncCredentialDir (while still holding LOCK_EX).
	<-syncEntered
	if !hasUsableUserCredentials(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key")) {
		t.Fatal("expected user.pem and user.key to exist on disk before syncCredentialDir")
	}

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- SignAndSaveUserCertificateContext(t.Context(), config)
	}()

	// The second caller must stay blocked until the first caller rolls back.
	select {
	case err := <-secondDone:
		t.Fatalf("second caller returned prematurely before syncCredentialDir completed: %v", err)
	case <-time.After(80 * time.Millisecond):
	}

	// Inject sync failure on the first caller; it must roll back without confirming.
	close(releaseSync)
	firstErr := <-firstErrCh
	if firstErr == nil || !errors.Is(firstErr, syscall.EIO) {
		t.Fatalf("first caller got %v, want EIO", firstErr)
	}

	// Now the second caller proceeds, replaces the unconfirmed first serial, and confirms.
	if err := <-secondDone; err != nil {
		t.Fatalf("second caller recovery failed: %v", err)
	}

	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key"))
	if err != nil {
		t.Fatalf("failed to load final keypair: %v", err)
	}
	installedCert, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if !ctrl.confirmed || ctrl.signCalls != 2 || ctrl.confirmCalls != 1 {
		t.Fatalf("expected 2 signs and 1 confirm after rollback recovery, got sign=%d confirm=%d confirmed=%v",
			ctrl.signCalls, ctrl.confirmCalls, ctrl.confirmed)
	}
	if installedCert.SerialNumber.String() != ctrl.activeSerial || ctrl.activeSerial != "102" {
		t.Fatalf("installed serial %s != confirmed server serial %s (want 102)",
			installedCert.SerialNumber.String(), ctrl.activeSerial)
	}
}

func TestRefreshCertInterceptorRespectsRPCDeadline(t *testing.T) {
	t.Run("stops stalled confirmation when RPC context is cancelled", func(t *testing.T) {
		config, ctrl := twoPhaseCertificateFixture(t)
		dir := config.TlsConfig.UserTlsCertPath
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
		if err := os.WriteFile(filepath.Join(dir, "user.key"), keyPEM, 0600); err != nil {
			t.Fatal(err)
		}

		origTimeout := userCertConfirmTimeout
		origAttempts := userCertConfirmMaxAttempts
		origDelay := userCertConfirmRetryDelay
		userCertConfirmTimeout = 5 * time.Second
		userCertConfirmMaxAttempts = 3
		userCertConfirmRetryDelay = time.Millisecond
		t.Cleanup(func() {
			userCertConfirmTimeout = origTimeout
			userCertConfirmMaxAttempts = origAttempts
			userCertConfirmRetryDelay = origDelay
		})

		outerCtx, outerCancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer outerCancel()
		rpcCtx, rpcCancel := context.WithCancel(outerCtx)
		defer rpcCancel()

		var (
			cancelOnce  sync.Once
			cancelledMu sync.Mutex
			cancelledAt time.Time
		)
		ctrl.confirmHook = func(_ int, ctx context.Context) (*protos.ConfirmUserCertificateResponse, error, bool) {
			cancelOnce.Do(func() {
				cancelledMu.Lock()
				cancelledAt = time.Now()
				cancelledMu.Unlock()
				rpcCancel()
			})
			<-ctx.Done()
			return nil, status.Error(codes.Canceled, "confirm cancelled"), true
		}

		updateCalled := false
		interceptor := RefreshCertInterceptor(
			func(ctx context.Context) error {
				if err := DoSignAndSaveUserCertificateContext(ctx, config); err != nil && !IsConfirmUncertainError(err) {
					return err
				}
				return nil
			},
			func(context.Context) (*grpc.ClientConn, error) {
				updateCalled = true
				return nil, errors.New("should not reconnect after cancellation")
			},
		)

		err = interceptor(rpcCtx, "/crane.CraneCtld/Query", nil, nil, nil,
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				return status.Error(codes.Unauthenticated, "expired cert")
			})
		cancelledMu.Lock()
		elapsed := time.Since(cancelledAt)
		cancelledMu.Unlock()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err=%v, want context.Canceled", err)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("refresh outlasted RPC cancellation: took %v after cancel", elapsed)
		}
		if updateCalled {
			t.Fatal("updateConnFunc must not run after RPC context ended")
		}
		if !hasUsableUserCredentials(filepath.Join(dir, "user.pem"), filepath.Join(dir, "user.key")) {
			t.Fatal("saved certificate pair must remain on disk after cancellation")
		}
	})

	t.Run("does not reconnect after RPC deadline expires during refresh", func(t *testing.T) {
		updateCalled := false
		interceptor := RefreshCertInterceptor(
			func(ctx context.Context) error {
				<-ctx.Done()
				return nil
			},
			func(context.Context) (*grpc.ClientConn, error) {
				updateCalled = true
				return nil, errors.New("should not reconnect after deadline")
			},
		)

		rpcCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		err := interceptor(rpcCtx, "/crane.CraneCtld/Query", nil, nil, nil,
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				return status.Error(codes.Unauthenticated, "expired cert")
			})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got err=%v, want context.DeadlineExceeded", err)
		}
		if updateCalled {
			t.Fatal("updateConnFunc must not run after RPC deadline expired")
		}
	})
}
