package util

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	grpcstatus "google.golang.org/grpc/status"
)

const userCertReserveBytes = 8 * 1024

func SignAndSaveUserCertificate(config *Config) error {
	return SignAndSaveUserCertificateContext(context.Background(), config)
}

func SignAndSaveUserCertificateContext(ctx context.Context, config *Config) error {
	certPath := filepath.Join(config.TlsConfig.UserTlsCertPath, "user.pem")
	keyPath := filepath.Join(config.TlsConfig.UserTlsCertPath, "user.key")

	if hasUsableUserCredentials(certPath, keyPath) {
		return nil
	}

	return DoSignAndSaveUserCertificateContext(ctx, config)
}

func hasUsableUserCredentials(certPath, keyPath string) bool {
	if !FileExists(certPath) || !FileExists(keyPath) {
		return false
	}
	_, err := tls.LoadX509KeyPair(certPath, keyPath)
	return err == nil
}

func DoSignAndSaveUserCertificate(config *Config) error {
	return DoSignAndSaveUserCertificateContext(context.Background(), config)
}

func DoSignAndSaveUserCertificateContext(ctx context.Context, config *Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	uid := uint32(os.Getuid())
	privateKey, privateKeyPEM, createKey, err := userCertificateKey(filepath.Join(config.TlsConfig.UserTlsCertPath, "user.key"))
	if err != nil {
		return err
	}

	csrTemplate := &x509.CertificateRequest{
		Subject: pkix.Name{
			CommonName: fmt.Sprintf("%d.%s", uid, config.TlsConfig.DomainSuffix),
		},
		DNSNames:           []string{fmt.Sprintf("*.%s", config.TlsConfig.DomainSuffix), "localhost"},
		SignatureAlgorithm: x509.SHA256WithRSA,
	}

	csrBytes, err := x509.CreateCertificateRequest(rand.Reader, csrTemplate, privateKey)
	if err != nil {
		return err
	}

	csrPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE REQUEST",
		Bytes: csrBytes,
	})

	// Stage and sync the key, CSR, and a certificate block reservation before
	// contacting CraneCtld so unwritable or full home directories fail early
	// with the real local I/O error instead of minting an unsaveable certificate.
	stage, err := prepareUserCredentialStage(config.TlsConfig.UserTlsCertPath, privateKeyPEM, csrPEM, createKey)
	if err != nil {
		return err
	}
	defer stage.cleanup()

	serverAddr := fmt.Sprintf("%s:%s", config.ControlMachineConnectAddr(), config.CraneCtldListenPort)

	creds, err := credentials.NewClientTLSFromFile(config.TlsConfig.CaFilePath, "*."+config.TlsConfig.DomainSuffix)
	if err != nil {
		return err
	}

	conn, err := grpc.NewClient(serverAddr,
		grpc.WithTransportCredentials(creds),
		grpc.WithKeepaliveParams(ClientKeepAliveParams),
		grpc.WithConnectParams(ClientConnectParams),
		grpc.WithIdleTimeout(time.Duration(math.MaxInt64)))

	if err != nil {
		return err
	}

	client := protos.NewCraneCtldClient(conn)
	defer conn.Close()

	request := &protos.SignUserCertificateRequest{Uid: uid, CsrContent: string(csrPEM), AltNames: fmt.Sprintf("localhost, *.%s", config.TlsConfig.DomainSuffix)}

	response, err := client.SignUserCertificate(ctx, request)
	if err != nil {
		return err
	}

	if !response.Ok {
		return fmt.Errorf("%s", ErrMsg(response.Reason))
	}

	certificate := []byte(response.Certificate)
	if _, err := tls.X509KeyPair(certificate, privateKeyPEM); err != nil {
		return fmt.Errorf("invalid signed user certificate: %w", err)
	}
	if err := stage.commit(ctx, certificate); err != nil {
		return err
	}
	return confirmUserCertificateContext(ctx, config, uid)
}

func confirmUserCertificateContext(ctx context.Context, config *Config, uid uint32) error {
	certPath := filepath.Join(config.TlsConfig.UserTlsCertPath, "user.pem")
	keyPath := filepath.Join(config.TlsConfig.UserTlsCertPath, "user.key")

	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return fmt.Errorf("reload saved user certificate: %w", err)
	}
	caCert, err := os.ReadFile(config.TlsConfig.CaFilePath)
	if err != nil {
		return err
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caCert) {
		return fmt.Errorf("failed to append CA certificate from %s", config.TlsConfig.CaFilePath)
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      caPool,
		ServerName:   "*." + config.TlsConfig.DomainSuffix,
		MinVersion:   tls.VersionTLS13,
	}
	serverAddr := fmt.Sprintf("%s:%s", config.ControlMachineConnectAddr(), config.CraneCtldListenPort)
	conn, err := grpc.NewClient(serverAddr,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)),
		grpc.WithKeepaliveParams(ClientKeepAliveParams),
		grpc.WithConnectParams(ClientConnectParams),
		grpc.WithIdleTimeout(time.Duration(math.MaxInt64)))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := protos.NewCraneCtldClient(conn)
	resp, err := client.ConfirmUserCertificate(ctx, &protos.ConfirmUserCertificateRequest{Uid: uid})
	if err != nil {
		if grpcstatus.Code(err) == grpccodes.Unimplemented {
			return nil
		}
		return fmt.Errorf("confirm user certificate: %w", err)
	}
	if !resp.Ok {
		return fmt.Errorf("confirm user certificate: %s", ErrMsg(resp.Reason))
	}
	return nil
}

// Renewal keeps the existing key so that replacing only the certificate is an
// atomic update of the usable pair, including concurrent renewal by other CLIs.
func userCertificateKey(path string) (*rsa.PrivateKey, []byte, bool, error) {
	keyPEM, err := os.ReadFile(path)
	if err == nil {
		block, _ := pem.Decode(keyPEM)
		if block == nil {
			return nil, nil, false, fmt.Errorf("invalid user private key in %s", path)
		}
		var key *rsa.PrivateKey
		switch block.Type {
		case "RSA PRIVATE KEY":
			key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
		case "PRIVATE KEY":
			var parsed any
			parsed, err = x509.ParsePKCS8PrivateKey(block.Bytes)
			if err == nil {
				var ok bool
				key, ok = parsed.(*rsa.PrivateKey)
				if !ok {
					err = errors.New("private key is not RSA")
				}
			}
		default:
			err = fmt.Errorf("unsupported PEM type %q", block.Type)
		}
		if err != nil {
			return nil, nil, false, fmt.Errorf("invalid user private key in %s: %w", path, err)
		}
		return key, keyPEM, false, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, false, err
	}
	key, err := rsa.GenerateKey(rand.Reader, 4096)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to generate RSA private key: %w", err)
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	return key, keyPEM, true, nil
}

type userCredentialStage struct {
	dir         string
	createKey   bool
	createdDirs []string
	keyPath     string
	csrPath     string
	pemPath     string
	pemFile     *os.File
	committed   bool
}

func mkdirAllTracked(dir string, perm os.FileMode) ([]string, error) {
	clean := filepath.Clean(dir)
	var missing []string
	cur := clean
	for {
		info, err := os.Stat(cur)
		if err == nil {
			if !info.IsDir() {
				return nil, fmt.Errorf("%s is not a directory", cur)
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		missing = append(missing, cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	slices.Reverse(missing)
	created := make([]string, 0, len(missing))
	for _, p := range missing {
		if err := os.Mkdir(p, perm); err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			for _, c := range slices.Backward(created) {
				_ = os.Remove(c)
			}
			return nil, err
		}
		created = append(created, p)
	}
	return created, nil
}

func writeSyncedTempFile(dir, prefix string, mode os.FileMode, data []byte) (string, error) {
	tmp, err := os.CreateTemp(dir, prefix)
	if err != nil {
		return "", err
	}
	name := tmp.Name()
	if err = tmp.Chmod(mode); err == nil {
		_, err = tmp.Write(data)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		_ = os.Remove(name)
		return "", err
	}
	return name, nil
}

func prepareUserCredentialStage(dir string, key, csr []byte, createKey bool) (*userCredentialStage, error) {
	createdDirs, err := mkdirAllTracked(dir, 0700)
	if err != nil {
		return nil, fmt.Errorf("prepare user credential directory %s: %w", dir, err)
	}
	stage := &userCredentialStage{
		dir:         dir,
		createKey:   createKey,
		createdDirs: createdDirs,
	}
	cleanupOnErr := true
	defer func() {
		if cleanupOnErr {
			stage.cleanup()
		}
	}()

	if createKey {
		stage.keyPath, err = writeSyncedTempFile(dir, ".user.key-*", 0600, key)
		if err != nil {
			return nil, fmt.Errorf("stage user private key: %w", err)
		}
	}
	stage.csrPath, err = writeSyncedTempFile(dir, ".user.csr-*", 0600, csr)
	if err != nil {
		return nil, fmt.Errorf("stage user CSR: %w", err)
	}

	pemFile, err := os.CreateTemp(dir, ".user.pem-*")
	if err != nil {
		return nil, fmt.Errorf("stage user certificate: %w", err)
	}
	stage.pemFile = pemFile
	stage.pemPath = pemFile.Name()
	if err = pemFile.Chmod(0644); err == nil {
		_, err = pemFile.Write(make([]byte, userCertReserveBytes))
	}
	if err == nil {
		err = pemFile.Sync()
	}
	if err != nil {
		return nil, fmt.Errorf("stage user certificate: %w", err)
	}

	cleanupOnErr = false
	return stage, nil
}

func (s *userCredentialStage) commit(ctx context.Context, certificate []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.pemFile != nil {
		_, err := s.pemFile.Seek(0, io.SeekStart)
		if err == nil {
			_, err = s.pemFile.Write(certificate)
		}
		if err == nil {
			err = s.pemFile.Truncate(int64(len(certificate)))
		}
		if err == nil {
			err = s.pemFile.Sync()
		}
		err = errors.Join(err, s.pemFile.Close())
		s.pemFile = nil
		if err != nil {
			return fmt.Errorf("write user certificate: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	installedKey := false
	keyDest := filepath.Join(s.dir, "user.key")
	csrDest := filepath.Join(s.dir, "user.csr")
	pemDest := filepath.Join(s.dir, "user.pem")
	if s.createKey {
		// Publish a complete key without overwriting one installed by another
		// process while the signing RPC was in flight. The loser can retry.
		if err := os.Link(s.keyPath, keyDest); err != nil {
			return fmt.Errorf("install user private key: %w", err)
		}
		installedKey = true
	}
	if err := os.Rename(s.csrPath, csrDest); err != nil {
		if installedKey {
			_ = os.Remove(keyDest)
		}
		return err
	}
	s.csrPath = ""
	if err := os.Rename(s.pemPath, pemDest); err != nil {
		if installedKey {
			_ = os.Remove(keyDest)
			_ = os.Remove(csrDest)
		}
		return err
	}
	s.pemPath = ""
	s.committed = true
	return nil
}

func (s *userCredentialStage) cleanup() {
	if s.pemFile != nil {
		_ = s.pemFile.Close()
		s.pemFile = nil
	}
	for _, p := range []string{s.keyPath, s.csrPath, s.pemPath} {
		if p != "" {
			_ = os.Remove(p)
		}
	}
	if !s.committed {
		for _, d := range slices.Backward(s.createdDirs) {
			_ = os.Remove(d)
		}
	}
}

func saveUserCredentials(ctx context.Context, dir string, key, csr, certificate []byte, createKey bool) error {
	stage, err := prepareUserCredentialStage(dir, key, csr, createKey)
	if err != nil {
		return err
	}
	defer stage.cleanup()
	return stage.commit(ctx, certificate)
}
