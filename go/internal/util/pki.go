package util

import (
	"bytes"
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
	"syscall"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	grpcstatus "google.golang.org/grpc/status"
)

const (
	userCertReserveBytes = 8 * 1024
	userCertLockFileName = ".cert.lock"
)

var (
	userCertConfirmTimeout     = 10 * time.Second
	userCertConfirmMaxAttempts = 3
	userCertConfirmRetryDelay  = 100 * time.Millisecond
	createTempCredentialFile   = os.CreateTemp
	syncCredentialDir          = defaultSyncCredentialDir
)

// ConfirmUncertainError reports that the user key and certificate were durably
// saved locally, but the confirmation RPC did not reach a definitive outcome
// (for example, due to a transport interruption or RPC timeout). Callers may
// retain and present the saved pair so CraneCtld can confirm it on use.
type ConfirmUncertainError struct {
	Err error
}

func (e *ConfirmUncertainError) Error() string {
	return fmt.Sprintf("confirm user certificate (uncertain): %v", e.Err)
}

func (e *ConfirmUncertainError) Unwrap() error {
	return e.Err
}

func IsConfirmUncertainError(err error) bool {
	var target *ConfirmUncertainError
	return errors.As(err, &target)
}

// LocalCredentialError reports a local filesystem or credential-storage failure
// (for example, directory creation, locking, staging, commit, or directory
// sync). Callers must surface it rather than treating it as an intentional
// CA-only TLS connection.
type LocalCredentialError struct {
	Err error
}

func (e *LocalCredentialError) Error() string {
	return e.Err.Error()
}

func (e *LocalCredentialError) Unwrap() error {
	return e.Err
}

func IsLocalCredentialError(err error) bool {
	var target *LocalCredentialError
	return errors.As(err, &target)
}

func SignAndSaveUserCertificate(config *Config) error {
	return SignAndSaveUserCertificateContext(context.Background(), config)
}

func SignAndSaveUserCertificateContext(ctx context.Context, config *Config) error {
	_, err := ensureAndLoadUserCertificateContext(ctx, config)
	return err
}

func loadUsableUserCredentials(certPath, keyPath string) (tls.Certificate, bool) {
	if !FileExists(certPath) || !FileExists(keyPath) {
		return tls.Certificate{}, false
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return tls.Certificate{}, false
	}
	return cert, true
}

func ensureAndLoadUserCertificateContext(ctx context.Context, config *Config) (tls.Certificate, error) {
	dir := config.TlsConfig.UserTlsCertPath
	certPath := filepath.Join(dir, "user.pem")
	keyPath := filepath.Join(dir, "user.key")
	lockPath := filepath.Join(dir, userCertLockFileName)

	for {
		if err := ctx.Err(); err != nil {
			return tls.Certificate{}, err
		}
		// If a writer currently holds .cert.lock, take a shared flock on the
		// same inode so a concurrent caller (including across NFS clients)
		// cannot observe a newly renamed user.pem before the installer's
		// directory sync completes or rolls back.
		unlock, err := lockExistingUserCredentialFileShared(ctx, dir)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return tls.Certificate{}, err
			}
			return tls.Certificate{}, &LocalCredentialError{Err: fmt.Errorf("lock user credential directory %s: %w", dir, err)}
		}
		if unlock != nil {
			cert, usable := loadUsableUserCredentials(certPath, keyPath)
			unlock()
			if usable {
				return cert, nil
			}
			break
		}

		// Lockless fast path: verify credential files exist before confirming
		// no writer lock is present, load the pair, then confirm neither file
		// inode changed and no writer lock appeared during the read. Because
		// writers create .cert.lock before renaming user.pem and keep it until
		// directory sync or atomic rollback finishes, an unsynced commit
		// cannot pass both checks.
		pemBefore, pemErr := os.Stat(certPath)
		keyBefore, keyErr := os.Stat(keyPath)
		if pemErr != nil || keyErr != nil {
			if _, lockErr := os.Stat(lockPath); lockErr == nil {
				continue
			}
			break
		}
		if _, lockErr := os.Stat(lockPath); lockErr == nil {
			continue
		} else if !errors.Is(lockErr, os.ErrNotExist) {
			return tls.Certificate{}, &LocalCredentialError{Err: fmt.Errorf("stat user credential lock %s: %w", lockPath, lockErr)}
		}

		cert, usable := loadUsableUserCredentials(certPath, keyPath)
		pemAfter, pemAfterErr := os.Stat(certPath)
		keyAfter, keyAfterErr := os.Stat(keyPath)
		_, lockAfterErr := os.Stat(lockPath)
		if lockAfterErr == nil {
			continue
		}
		if !errors.Is(lockAfterErr, os.ErrNotExist) {
			return tls.Certificate{}, &LocalCredentialError{Err: fmt.Errorf("stat user credential lock %s: %w", lockPath, lockAfterErr)}
		}
		if usable && pemAfterErr == nil && keyAfterErr == nil &&
			os.SameFile(pemBefore, pemAfter) && os.SameFile(keyBefore, keyAfter) {
			return cert, nil
		}
		if pemAfterErr != nil || keyAfterErr != nil ||
			!os.SameFile(pemBefore, pemAfter) || !os.SameFile(keyBefore, keyAfter) {
			continue
		}
		break
	}

	return signAndSaveUserCertificateLocked(ctx, config, true)
}

func DoSignAndSaveUserCertificate(config *Config) error {
	return DoSignAndSaveUserCertificateContext(context.Background(), config)
}

func DoSignAndSaveUserCertificateContext(ctx context.Context, config *Config) error {
	_, err := signAndSaveUserCertificateLocked(ctx, config, false)
	return err
}

// lockUserCredentialFile locks a regular file inside dir rather than the
// directory FD itself, because Linux NFS directory operations have no
// filesystem flock handler and would otherwise fall back to kernel-local locks.
// It verifies the locked descriptor matches the live path inode and removes
// .cert.lock on unlock (after all credential writes/rollbacks finish) so the
// credential directory only holds user.key, user.csr, and user.pem at rest.
func lockUserCredentialFile(ctx context.Context, dir string) (func(), error) {
	lockPath := filepath.Join(dir, userCertLockFileName)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		lockFile, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0600)
		if err != nil {
			return nil, err
		}
		fd := int(lockFile.Fd())
		if err := flockWithContext(ctx, fd, syscall.LOCK_EX); err != nil {
			_ = lockFile.Close()
			return nil, err
		}
		pathInfo, pathErr := os.Stat(lockPath)
		fdInfo, fdErr := lockFile.Stat()
		if pathErr == nil && fdErr == nil && os.SameFile(pathInfo, fdInfo) {
			return func() {
				_ = os.Remove(lockPath)
				_ = syscall.Flock(fd, syscall.LOCK_UN)
				_ = lockFile.Close()
			}, nil
		}
		_ = syscall.Flock(fd, syscall.LOCK_UN)
		_ = lockFile.Close()
	}
}

func lockExistingUserCredentialFileShared(ctx context.Context, dir string) (func(), error) {
	lockPath := filepath.Join(dir, userCertLockFileName)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		lockFile, err := os.Open(lockPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, nil
			}
			return nil, err
		}
		fd := int(lockFile.Fd())
		if err := flockWithContext(ctx, fd, syscall.LOCK_SH); err != nil {
			_ = lockFile.Close()
			return nil, err
		}
		pathInfo, pathErr := os.Stat(lockPath)
		fdInfo, fdErr := lockFile.Stat()
		if pathErr != nil {
			_ = syscall.Flock(fd, syscall.LOCK_UN)
			_ = lockFile.Close()
			if errors.Is(pathErr, os.ErrNotExist) {
				return nil, nil
			}
			return nil, pathErr
		}
		if fdErr == nil && os.SameFile(pathInfo, fdInfo) {
			return func() {
				_ = syscall.Flock(fd, syscall.LOCK_UN)
				_ = lockFile.Close()
			}, nil
		}
		_ = syscall.Flock(fd, syscall.LOCK_UN)
		_ = lockFile.Close()
	}
}

func flockWithContext(ctx context.Context, fd int, how int) error {
	for {
		err := syscall.Flock(fd, how|syscall.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EINTR) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func defaultSyncCredentialDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func signAndSaveUserCertificateLocked(ctx context.Context, config *Config, onlyIfMissing bool) (tls.Certificate, error) {
	if err := ctx.Err(); err != nil {
		return tls.Certificate{}, err
	}

	dir := config.TlsConfig.UserTlsCertPath
	certPath := filepath.Join(dir, "user.pem")
	keyPath := filepath.Join(dir, "user.key")

	createdDirs, err := mkdirAllTracked(dir, 0700)
	if err != nil {
		return tls.Certificate{}, &LocalCredentialError{Err: fmt.Errorf("prepare user credential directory %s: %w", dir, err)}
	}
	committed := false
	defer func() {
		if !committed && len(createdDirs) > 0 {
			for _, d := range slices.Backward(createdDirs) {
				_ = os.Remove(d)
			}
		}
	}()

	unlock, err := lockUserCredentialFile(ctx, dir)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return tls.Certificate{}, err
		}
		return tls.Certificate{}, &LocalCredentialError{Err: fmt.Errorf("lock user credential directory %s: %w", dir, err)}
	}
	defer unlock()

	if onlyIfMissing {
		if cert, usable := loadUsableUserCredentials(certPath, keyPath); usable {
			committed = true
			return cert, nil
		}
	}

	uid := uint32(os.Getuid())
	privateKey, privateKeyPEM, createKey, err := userCertificateKey(keyPath)
	if err != nil {
		return tls.Certificate{}, &LocalCredentialError{Err: err}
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
		return tls.Certificate{}, err
	}

	csrPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE REQUEST",
		Bytes: csrBytes,
	})

	// Stage and sync the key, CSR, and a certificate block reservation before
	// contacting CraneCtld so unwritable or full home directories fail early
	// with the real local I/O error instead of minting an unsaveable certificate.
	stage, err := prepareUserCredentialStage(dir, createdDirs, privateKeyPEM, csrPEM, createKey)
	if err != nil {
		return tls.Certificate{}, &LocalCredentialError{Err: err}
	}
	defer stage.cleanup()

	serverAddr := fmt.Sprintf("%s:%s", config.ControlMachineConnectAddr(), config.CraneCtldListenPort)

	creds, err := credentials.NewClientTLSFromFile(config.TlsConfig.CaFilePath, "*."+config.TlsConfig.DomainSuffix)
	if err != nil {
		return tls.Certificate{}, err
	}

	conn, err := grpc.NewClient(serverAddr,
		grpc.WithTransportCredentials(creds),
		grpc.WithKeepaliveParams(ClientKeepAliveParams),
		grpc.WithConnectParams(ClientConnectParams),
		grpc.WithIdleTimeout(time.Duration(math.MaxInt64)))

	if err != nil {
		return tls.Certificate{}, err
	}

	client := protos.NewCraneCtldClient(conn)
	defer conn.Close()

	request := &protos.SignUserCertificateRequest{Uid: uid, CsrContent: string(csrPEM), AltNames: fmt.Sprintf("localhost, *.%s", config.TlsConfig.DomainSuffix)}

	response, err := client.SignUserCertificate(ctx, request)
	if err != nil {
		return tls.Certificate{}, err
	}

	if !response.Ok {
		return tls.Certificate{}, fmt.Errorf("%s", ErrMsg(response.Reason))
	}

	certificate := []byte(response.Certificate)
	signedPair, err := tls.X509KeyPair(certificate, privateKeyPEM)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("invalid signed user certificate: %w", err)
	}
	expectedCert, err := x509.ParseCertificate(signedPair.Certificate[0])
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("parse signed user certificate: %w", err)
	}
	if err := stage.commit(ctx, certificate); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return tls.Certificate{}, err
		}
		return tls.Certificate{}, &LocalCredentialError{Err: err}
	}
	committed = true
	installedPair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return tls.Certificate{}, &LocalCredentialError{Err: fmt.Errorf("reload saved user certificate: %w", err)}
	}
	return installedPair, confirmUserCertificateContext(ctx, config, uid, installedPair, expectedCert)
}

func isDefinitiveConfirmError(err error) bool {
	switch grpcstatus.Code(err) {
	case grpccodes.Unauthenticated,
		grpccodes.InvalidArgument,
		grpccodes.PermissionDenied,
		grpccodes.FailedPrecondition:
		return true
	default:
		return false
	}
}

func confirmUserCertificateContext(ctx context.Context, config *Config, uid uint32, cert tls.Certificate, expectedCert *x509.Certificate) error {
	if expectedCert != nil {
		installedCert, parseErr := x509.ParseCertificate(cert.Certificate[0])
		if parseErr != nil {
			return fmt.Errorf("parse installed user certificate: %w", parseErr)
		}
		if !bytes.Equal(installedCert.Raw, expectedCert.Raw) {
			return fmt.Errorf("installed user certificate serial %s does not match signed serial %s",
				installedCert.SerialNumber.String(), expectedCert.SerialNumber.String())
		}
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
		return &ConfirmUncertainError{Err: err}
	}
	defer conn.Close()

	client := protos.NewCraneCtldClient(conn)
	maxAttempts := max(userCertConfirmMaxAttempts, 1)
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 && userCertConfirmRetryDelay > 0 {
			timer := time.NewTimer(userCertConfirmRetryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return &ConfirmUncertainError{Err: lastErr}
			case <-timer.C:
			}
		}
		callCtx, cancel := context.WithTimeout(ctx, userCertConfirmTimeout)
		resp, err := client.ConfirmUserCertificate(callCtx, &protos.ConfirmUserCertificateRequest{Uid: uid})
		cancel()
		if err == nil {
			if resp.Ok {
				return nil
			}
			if resp.Reason == protos.ErrCode_ERR_UPDATE_DATABASE {
				lastErr = fmt.Errorf("confirm user certificate: %s", ErrMsg(resp.Reason))
				continue
			}
			return fmt.Errorf("confirm user certificate: %s", ErrMsg(resp.Reason))
		}
		if grpcstatus.Code(err) == grpccodes.Unimplemented {
			return nil
		}
		if isDefinitiveConfirmError(err) {
			return fmt.Errorf("confirm user certificate: %w", err)
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
	}
	return &ConfirmUncertainError{Err: lastErr}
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
	tmp, err := createTempCredentialFile(dir, prefix)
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

func prepareUserCredentialStage(dir string, createdDirs []string, key, csr []byte, createKey bool) (*userCredentialStage, error) {
	var err error
	if len(createdDirs) == 0 {
		createdDirs, err = mkdirAllTracked(dir, 0700)
		if err != nil {
			return nil, fmt.Errorf("prepare user credential directory %s: %w", dir, err)
		}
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

	pemFile, err := createTempCredentialFile(dir, ".user.pem-*")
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
	var (
		prevCSR    []byte
		hadPrevCSR bool
		prevPEM    []byte
		hadPrevPEM bool
	)
	if !s.createKey {
		if data, err := os.ReadFile(csrDest); err == nil {
			prevCSR = data
			hadPrevCSR = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("read existing user CSR %s: %w", csrDest, err)
		}
		if data, err := os.ReadFile(pemDest); err == nil {
			prevPEM = data
			hadPrevPEM = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("read existing user certificate %s: %w", pemDest, err)
		}
	}
	removeFile := func(dest string) error {
		if err := os.Remove(dest); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove %s during rollback: %w", dest, err)
		}
		return nil
	}
	restoreFile := func(dest string, hadPrev bool, prev []byte, perm os.FileMode) error {
		if hadPrev {
			tmpPath, err := writeSyncedTempFile(s.dir, "."+filepath.Base(dest)+".rollback-*", perm, prev)
			if err != nil {
				return fmt.Errorf("restore %s during rollback: %w", dest, err)
			}
			if err := os.Rename(tmpPath, dest); err != nil {
				_ = os.Remove(tmpPath)
				return fmt.Errorf("restore %s during rollback: %w", dest, err)
			}
			return nil
		}
		return removeFile(dest)
	}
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
			return errors.Join(err, removeFile(keyDest))
		}
		return err
	}
	s.csrPath = ""
	if err := os.Rename(s.pemPath, pemDest); err != nil {
		if installedKey {
			return errors.Join(err, removeFile(keyDest), removeFile(csrDest))
		}
		return errors.Join(err, restoreFile(csrDest, hadPrevCSR, prevCSR, 0600))
	}
	s.pemPath = ""

	syncDirs := []string{s.dir}
	for _, created := range slices.Backward(s.createdDirs) {
		parent := filepath.Dir(created)
		if !slices.Contains(syncDirs, parent) {
			syncDirs = append(syncDirs, parent)
		}
	}
	for _, syncDir := range syncDirs {
		if err := syncCredentialDir(syncDir); err != nil {
			var rollbackErr error
			if installedKey {
				rollbackErr = errors.Join(removeFile(keyDest), removeFile(csrDest), removeFile(pemDest))
			} else {
				rollbackErr = errors.Join(
					restoreFile(pemDest, hadPrevPEM, prevPEM, 0644),
					restoreFile(csrDest, hadPrevCSR, prevCSR, 0600),
				)
			}
			return errors.Join(fmt.Errorf("sync user credential directory %s: %w", syncDir, err), rollbackErr)
		}
	}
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
}
