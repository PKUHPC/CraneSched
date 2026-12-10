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

func certificateFixture(t *testing.T, mode string) (*Config, []byte, []byte) {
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
	serverCert, err := tls.X509KeyPair(caPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS13})))
	protos.RegisterCraneCtldServer(server, &certificateController{ca: ca, key: key, mode: mode})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	config := &Config{ControlMachine: host, CraneCtldListenPort: port, TlsConfig: TLSConfig{
		CaFilePath: filepath.Join(root, "ca.pem"), DomainSuffix: "example.test", UserTlsCertPath: filepath.Join(root, "user"),
	}}
	if err := os.WriteFile(config.TlsConfig.CaFilePath, caPEM, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(config.TlsConfig.UserTlsCertPath, 0700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"user.key": keyPEM, "user.pem": caPEM} {
		if err := os.WriteFile(filepath.Join(config.TlsConfig.UserTlsCertPath, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return config, keyPEM, caPEM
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
			if err := saveUserCredentials(ctx, dir, []byte("concurrent key"), nil, nil, true); !errors.Is(err, os.ErrExist) {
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
}

func (s *twoPhaseCertController) SignUserCertificate(_ context.Context, req *protos.SignUserCertificateRequest) (*protos.SignUserCertificateResponse, error) {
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
	defer s.mu.Unlock()
	s.confirmCalls++
	if s.activeSerial == "" || s.activeSerial != peerSerial {
		return &protos.ConfirmUserCertificateResponse{Ok: false, Reason: protos.ErrCode_ERR_INVALID_PARAM}, nil
	}
	s.confirmed = true
	return &protos.ConfirmUserCertificateResponse{Ok: true}, nil
}

func twoPhaseCertificateFixture(t *testing.T) (*Config, *twoPhaseCertController) {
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
	serverCert, err := tls.X509KeyPair(caPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(caPEM)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctrl := &twoPhaseCertController{ca: ca, key: key, nextSerial: 100}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.VerifyClientCertIfGiven,
		ClientCAs:    clientCAs,
		MinVersion:   tls.VersionTLS13,
	})))
	protos.RegisterCraneCtldServer(server, ctrl)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	config := &Config{
		ControlMachine:      host,
		CraneCtldListenPort: port,
		TlsConfig: TLSConfig{
			CaFilePath:      filepath.Join(root, "ca.pem"),
			DomainSuffix:    "example.test",
			UserTlsCertPath: filepath.Join(root, "user"),
		},
	}
	if err := os.WriteFile(config.TlsConfig.CaFilePath, caPEM, 0644); err != nil {
		t.Fatal(err)
	}
	return config, ctrl
}

func TestCertificateIssuanceFailsLocallyBeforeCallingServer(t *testing.T) {
	config, ctrl := twoPhaseCertificateFixture(t)
	// A regular file at the credential directory path forces staging to fail
	// even when tests run as root inside containers.
	if err := os.WriteFile(config.TlsConfig.UserTlsCertPath, []byte("not-a-dir"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := DoSignAndSaveUserCertificateContext(t.Context(), config); err == nil {
		t.Fatal("expected local staging failure")
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if ctrl.signCalls != 0 {
		t.Fatalf("server SignUserCertificate was called %d times despite local staging failure, want 0", ctrl.signCalls)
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
