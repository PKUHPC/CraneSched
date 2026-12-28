/**
 * Copyright (c) 2024 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package util

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"io/fs"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/keepalive"

	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"

	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpcstatus "google.golang.org/grpc/status"
)

var ServerKeepAliveParams = keepalive.ServerParameters{
	Time:    10 * time.Minute, // GRPC_ARG_KEEPALIVE_TIME_MS
	Timeout: 20 * time.Second, // GRPC_ARG_KEEPALIVE_TIMEOUT_MS
}

var ServerKeepAlivePolicy = keepalive.EnforcementPolicy{
	MinTime:             10 * time.Second, // GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS
	PermitWithoutStream: true,             // GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS
	//No MaxPingStrikes available default is 2
}

var ClientKeepAliveParams = keepalive.ClientParameters{
	Time:                20 * time.Second, // 20s GRPC_ARG_KEEPALIVE_TIME_MS
	Timeout:             10 * time.Second, // 10s GRPC_ARG_KEEPALIVE_TIMEOUT_MS
	PermitWithoutStream: true,             // GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS
}

var ClientConnectParams = grpc.ConnectParams{
	Backoff: backoff.Config{
		BaseDelay: 1 * time.Second,  // 1s GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS
		MaxDelay:  30 * time.Second, // 30s GRPC_ARG_MAX_RECONNECT_BACKOFF_MS
		//No min delay available GRPC_ARG_MIN_RECONNECT_BACKOFF_MS
	},
}

type UnixPeerAuthInfo struct {
	UID uint32
	GID uint32
	PID int32
}

func (a *UnixPeerAuthInfo) AuthType() string { return "unix-peer" }

type UnixPeerCredentials struct{}

func (c *UnixPeerCredentials) ServerHandshake(conn net.Conn) (net.Conn, credentials.AuthInfo, error) {

	uconn, ok := conn.(*net.UnixConn)
	if !ok {
		return nil, nil, fmt.Errorf("not a unix socket")
	}

	file, err := uconn.File()
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()

	ucred, err := syscall.GetsockoptUcred(int(file.Fd()), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	if err != nil {
		return nil, nil, err
	}

	return conn, &UnixPeerAuthInfo{
		UID: ucred.Uid,
		GID: ucred.Gid,
		PID: ucred.Pid,
	}, nil
}

func (c *UnixPeerCredentials) ClientHandshake(ctx context.Context, addr string, conn net.Conn) (net.Conn, credentials.AuthInfo, error) {

	return conn, &UnixPeerAuthInfo{}, nil
}

func (c *UnixPeerCredentials) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "unix-peer"}
}
func (c *UnixPeerCredentials) Clone() credentials.TransportCredentials { return &UnixPeerCredentials{} }
func (c *UnixPeerCredentials) OverrideServerName(s string) error       { return nil }

func GetTCPSocket(bindAddr string, config *Config) (net.Listener, error) {
	if config.TlsConfig.Enabled {
		CaCertContent, err := os.ReadFile(config.TlsConfig.CaFilePath)
		if err != nil {
			return nil, err
		}

		caPool := x509.NewCertPool()
		if ok := caPool.AppendCertsFromPEM(CaCertContent); !ok {
			return nil, err
		}

		cert, err := tls.LoadX509KeyPair(config.TlsConfig.InternalCertFilePath, config.TlsConfig.InternalKeyFilePath)
		if err != nil {
			return nil, err
		}

		tlsConfig := &tls.Config{
			Certificates: []tls.Certificate{cert},
			RootCAs:      caPool,

			// NextProtos is a list of supported application level protocols, in
			// order of preference.
			// It MUST be filled. Otherwise, when c++ clients try to connect this
			// server, "Cannot check peer: missing selected ALPN property" error
			// will occur!!!!
			NextProtos: []string{"h2"},
		}
		listen, err := tls.Listen("tcp", bindAddr, tlsConfig)
		if err != nil {
			return nil, err
		}
		return listen, nil
	} else {
		listen, err := net.Listen("tcp", bindAddr)
		if err != nil {
			return nil, err
		}
		return listen, nil
	}
}

func GetUnixSocket(path string, mode fs.FileMode) (net.Listener, error) {
	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return nil, err
	}

	err = os.MkdirAll(dir, 0755)
	if err != nil {
		return nil, err
	}

	ok := RemoveFileIfExists(path)
	if !ok {
		return nil, fmt.Errorf("error when removing existing unix socket")
	}

	socket, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}

	// 0600 -> only owner can access, no need to use TLS
	// 0666 -> everyone can access, insecure
	if err = os.Chmod(path, mode); err != nil {
		return nil, err
	}

	return socket, nil
}

func newCtldTLSClientConn(serverAddr string, tlsConfig *tls.Config, extraOpts ...grpc.DialOption) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)),
		grpc.WithKeepaliveParams(ClientKeepAliveParams),
		grpc.WithConnectParams(ClientConnectParams),
		grpc.WithIdleTimeout(time.Duration(math.MaxInt64)),
	}
	opts = append(opts, extraOpts...)
	return grpc.NewClient(serverAddr, opts...)
}

// TODO: Refactor this to return ErrCodes instead of exiting.
func GetStubToCtldByConfig(config *Config) protos.CraneCtldClient {
	stub, _ := GetClosableStubToCtldByConfig(config)
	return stub
}

// GetClosableStubToCtldByConfig returns a CraneCtldClient together with a close
// function that disposes of the active transport, including any replacement
// connection installed by RefreshCertInterceptor.
// TODO: Refactor this to return ErrCodes instead of exiting.
func GetClosableStubToCtldByConfig(config *Config) (protos.CraneCtldClient, func() error) {
	var serverAddr string
	var stub protos.CraneCtldClient
	var closeFn func() error

	if config.TlsConfig.Enabled {
		serverAddr = fmt.Sprintf("%s:%s", config.ControlMachineConnectAddr(), config.CraneCtldListenPort)

		if config.TlsConfig.UserTlsCertPath == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				log.Fatal(err.Error())
			}
			config.TlsConfig.UserTlsCertPath = filepath.Join(home, DefaultUserConfigPrefix)
		}

		refreshCertificateFunc := func(ctx context.Context) error {
			if err := DoSignAndSaveUserCertificateContext(ctx, config); err != nil && !IsConfirmUncertainError(err) {
				return err
			}
			return nil
		}

		updateConnFunc := func(ctx context.Context) (*grpc.ClientConn, error) {
			tlsConfig, err := UpdateTLSConfigContext(ctx, config)
			if err != nil {
				return nil, err
			}
			return newCtldTLSClientConn(serverAddr, tlsConfig)
		}

		tlsConfig, err := UpdateTLSConfig(config)
		if err != nil {
			log.Fatalf("Failed to load user certificate: %v", err)
		}

		state := &refreshConnState{}
		conn, err := newCtldTLSClientConn(serverAddr, tlsConfig,
			grpc.WithUnaryInterceptor(newRefreshCertInterceptor(state, refreshCertificateFunc, updateConnFunc)),
		)
		if err != nil {
			log.Errorln("Cannot connect to CraneCtld: " + err.Error())
			os.Exit(ErrorBackend)
		}
		state.setInitialConn(conn)

		stub = protos.NewCraneCtldClient(conn)
		closeFn = state.close
	} else {
		serverAddr = fmt.Sprintf("%s:%s", config.ControlMachineConnectAddr(), config.CraneCtldListenPort)

		conn, err := grpc.NewClient(serverAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithKeepaliveParams(ClientKeepAliveParams),
			grpc.WithConnectParams(ClientConnectParams),
			grpc.WithIdleTimeout(time.Duration(math.MaxInt64)), // GRPC_ARG_CLIENT_IDLE_TIMEOUT_MS
		)
		if err != nil {
			log.Errorf("Cannot connect to CraneCtld %s: %s", serverAddr, err.Error())
			os.Exit(ErrorBackend)
		}

		stub = protos.NewCraneCtldClient(conn)
		closeFn = conn.Close
	}

	return stub, closeFn
}

func GetStubToCtldForInternalByConfig(config *Config) (*grpc.ClientConn, protos.CraneCtldForInternalClient) {
	var serverAddr string
	var conn *grpc.ClientConn
	var err error
	var stub protos.CraneCtldForInternalClient

	if config.TlsConfig.Enabled {
		serverAddr = fmt.Sprintf("%s:%s", config.ControlMachineConnectAddr(), config.CraneCtldForInternalListenPort)

		ServerCertContent, err := os.ReadFile(config.TlsConfig.InternalCertFilePath)
		if err != nil {
			log.Errorln("Read server certificate error: " + err.Error())
			os.Exit(ErrorGeneric)
		}

		ServerKeyContent, err := os.ReadFile(config.TlsConfig.InternalKeyFilePath)
		if err != nil {
			log.Errorln("Read server key error: " + err.Error())
			os.Exit(ErrorGeneric)
		}

		CaCertContent, err := os.ReadFile(config.TlsConfig.CaFilePath)
		if err != nil {
			log.Errorln("Read CA certifacate error: " + err.Error())
			os.Exit(ErrorGeneric)
		}

		tlsKeyPair, err := tls.X509KeyPair(ServerCertContent, ServerKeyContent)
		if err != nil {
			log.Errorln("tlsKeyPair error: " + err.Error())
			os.Exit(ErrorGeneric)
		}

		caPool := x509.NewCertPool()
		if ok := caPool.AppendCertsFromPEM(CaCertContent); !ok {
			log.Errorln("AppendCertsFromPEM error: " + err.Error())
			os.Exit(ErrorGeneric)
		}

		creds := credentials.NewTLS(&tls.Config{
			Certificates:       []tls.Certificate{tlsKeyPair},
			RootCAs:            caPool,
			ServerName:         config.ControlMachine,
			InsecureSkipVerify: false,
			// NextProtos is a list of supported application level protocols, in
			// order of preference.
			NextProtos: []string{"h2"},
		})

		conn, err = grpc.NewClient(serverAddr,
			grpc.WithTransportCredentials(creds),
			grpc.WithKeepaliveParams(ClientKeepAliveParams),
			grpc.WithConnectParams(ClientConnectParams),
			grpc.WithIdleTimeout(time.Duration(math.MaxInt64)))
		if err != nil {
			log.Errorln("Cannot connect to CraneCtld: " + err.Error())
			os.Exit(ErrorBackend)
		}

		stub = protos.NewCraneCtldForInternalClient(conn)
	} else {
		serverAddr = fmt.Sprintf("%s:%s", config.ControlMachineConnectAddr(), config.CraneCtldForInternalListenPort)

		conn, err = grpc.NewClient(serverAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithKeepaliveParams(ClientKeepAliveParams),
			grpc.WithConnectParams(ClientConnectParams),
			grpc.WithIdleTimeout(time.Duration(math.MaxInt64)))
		if err != nil {
			log.Errorf("Cannot connect to CraneCtld %s: %s", serverAddr, err.Error())
			os.Exit(ErrorBackend)
		}

		stub = protos.NewCraneCtldForInternalClient(conn)
	}

	return conn, stub
}

func UpdateTLSConfig(config *Config) (*tls.Config, error) {
	return UpdateTLSConfigContext(context.Background(), config)
}

func UpdateTLSConfigContext(ctx context.Context, config *Config) (*tls.Config, error) {
	cert, err := ensureAndLoadUserCertificateContext(ctx, config)
	if err != nil && !IsConfirmUncertainError(err) {
		if IsLocalCredentialError(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		caCert, err := os.ReadFile(config.TlsConfig.CaFilePath)
		if err != nil {
			return nil, err
		}
		caCertPool := x509.NewCertPool()
		caCertPool.AppendCertsFromPEM(caCert)

		tlsConfig := &tls.Config{
			RootCAs:    caCertPool,
			ServerName: "*." + config.TlsConfig.DomainSuffix,
			MinVersion: tls.VersionTLS13,
		}

		return tlsConfig, nil
	}

	if !FileExists(config.TlsConfig.ExternalCertFilePath) {
		return nil, fmt.Errorf("certificate files not found")
	}

	CaCertContent, err := os.ReadFile(config.TlsConfig.ExternalCertFilePath)
	if err != nil {
		return nil, err
	}

	caPool := x509.NewCertPool()
	if ok := caPool.AppendCertsFromPEM(CaCertContent); !ok {
		return nil, fmt.Errorf("failed to append cert Content")
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      caPool,
		ServerName:   "*." + config.TlsConfig.DomainSuffix,
		MinVersion:   tls.VersionTLS13,
	}

	return tlsConfig, nil
}

func GrpcErrorPrintf(err error, format string, a ...any) {
	s := fmt.Sprintf(format, a...)
	if rpcErr, ok := grpcstatus.FromError(err); ok {
		switch rpcErr.Code() {
		case grpccodes.Unavailable:
			log.Errorf("%s: Connection to CraneCtld is broken.", s)
		case grpccodes.Unauthenticated:
			log.Errorf("%s: Access denied.", s)
		case grpccodes.DeadlineExceeded: // timeout errors
			log.Errorf("%s: Request timeout, please try again or reduce the query scope.", s)
		case grpccodes.ResourceExhausted: // resource exhaustion/oversized responses
			log.Errorf("%s: Response too large, please reduce the query scope.", s)
		default:
			log.Errorf("%s: gRPC error code %s.", s, rpcErr.String())
		}
	}
}

type managedConn struct {
	conn     *grpc.ClientConn
	gen      uint64
	inFlight int
	retired  bool
}

type refreshAttempt struct {
	done      chan struct{}
	targetGen uint64
	err       error
	handOff   bool
}

type refreshConnState struct {
	mu      sync.Mutex
	active  *managedConn
	refresh *refreshAttempt
	closed  bool
}

func clientConnClosingError() error {
	return grpcstatus.Error(grpccodes.Canceled, "grpc: the client connection is closing")
}

func (s *refreshConnState) setInitialConn(conn *grpc.ClientConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		s.active = &managedConn{conn: conn}
	}
}

func (s *refreshConnState) close() error {
	var toClose *grpc.ClientConn
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.active != nil {
		s.active.retired = true
		if s.active.inFlight == 0 {
			toClose = s.active.conn
			s.active.conn = nil
		}
	}
	s.mu.Unlock()
	if toClose != nil {
		return toClose.Close()
	}
	return nil
}

func (s *refreshConnState) acquire(defaultConn *grpc.ClientConn) (*managedConn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, clientConnClosingError()
	}
	if s.active == nil {
		s.active = &managedConn{conn: defaultConn}
	}
	s.active.inFlight++
	return s.active, nil
}

func (s *refreshConnState) release(entry *managedConn) {
	if entry == nil {
		return
	}
	var toClose *grpc.ClientConn
	s.mu.Lock()
	entry.inFlight--
	if entry.retired && entry.inFlight == 0 {
		toClose = entry.conn
		entry.conn = nil
	}
	s.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (s *refreshConnState) refreshAndAcquire(
	ctx context.Context,
	failedGen uint64,
	refreshCertificateFunc func(context.Context) error,
	updateConnFunc func(context.Context) (*grpc.ClientConn, error),
) (*managedConn, error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, clientConnClosingError()
		}
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		// Join any renewal already in progress before checking whether active.gen
		// advanced past failedGen so a delayed caller does not spend its single
		// retry on an intermediate generation already being replaced.
		if s.refresh != nil {
			attempt := s.refresh
			s.mu.Unlock()
			select {
			case <-attempt.done:
				if attempt.handOff {
					if attempt.targetGen > failedGen {
						failedGen = attempt.targetGen
					}
					continue
				}
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if attempt.err != nil {
					return nil, attempt.err
				}
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if s.active != nil && s.active.gen > failedGen {
			entry := s.active
			entry.inFlight++
			s.mu.Unlock()
			return entry, nil
		}

		attempt := &refreshAttempt{
			done:      make(chan struct{}),
			targetGen: failedGen,
		}
		s.refresh = attempt
		s.mu.Unlock()

		newEntry, connToClose, err := s.doRefresh(ctx, refreshCertificateFunc, updateConnFunc, attempt)
		if connToClose != nil {
			_ = connToClose.Close()
		}
		return newEntry, err
	}
}

func (s *refreshConnState) doRefresh(
	ctx context.Context,
	refreshCertificateFunc func(context.Context) error,
	updateConnFunc func(context.Context) (*grpc.ClientConn, error),
	attempt *refreshAttempt,
) (newEntry *managedConn, connToClose *grpc.ClientConn, err error) {
	finished := false
	finishAttempt := func(attemptErr error, handOff bool) {
		s.mu.Lock()
		attempt.err = attemptErr
		attempt.handOff = handOff
		s.refresh = nil
		close(attempt.done)
		finished = true
		s.mu.Unlock()
	}
	defer func() {
		if !finished {
			finishAttempt(nil, true)
		}
	}()

	if refreshErr := refreshCertificateFunc(ctx); refreshErr != nil {
		log.Errorf("%s", refreshErr.Error())
		finishAttempt(refreshErr, ctx.Err() != nil)
		return nil, nil, refreshErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		finishAttempt(ctxErr, true)
		return nil, nil, ctxErr
	}

	s.mu.Lock()
	if s.closed {
		closeErr := clientConnClosingError()
		attempt.err = closeErr
		attempt.handOff = false
		s.refresh = nil
		close(attempt.done)
		finished = true
		s.mu.Unlock()
		return nil, nil, closeErr
	}
	s.mu.Unlock()

	newConn, dialErr := updateConnFunc(ctx)
	if dialErr != nil {
		finishAttempt(dialErr, ctx.Err() != nil)
		return nil, nil, dialErr
	}

	s.mu.Lock()
	if s.closed {
		if newConn != nil && (s.active == nil || s.active.conn != newConn) {
			connToClose = newConn
		}
		closeErr := clientConnClosingError()
		attempt.err = closeErr
		attempt.handOff = false
		s.refresh = nil
		close(attempt.done)
		finished = true
		s.mu.Unlock()
		return nil, connToClose, closeErr
	}

	old := s.active
	var nextGen uint64 = 1
	if old != nil {
		nextGen = old.gen + 1
	}
	ctxErr := ctx.Err()
	inFlight := 1
	if ctxErr != nil {
		inFlight = 0
	}
	entry := &managedConn{
		conn:     newConn,
		gen:      nextGen,
		inFlight: inFlight,
	}
	s.active = entry
	if old != nil && old.conn != nil && old.conn != newConn {
		old.retired = true
		if old.inFlight == 0 {
			connToClose = old.conn
			old.conn = nil
		}
	}
	attempt.err = nil
	attempt.handOff = false
	s.refresh = nil
	close(attempt.done)
	finished = true
	s.mu.Unlock()

	if ctxErr != nil {
		return nil, connToClose, ctxErr
	}
	return entry, connToClose, nil
}

func isCertRefreshError(err error) bool {
	rpcErr, _ := grpcstatus.FromError(err)
	return (rpcErr.Code() == grpccodes.Unavailable && strings.Contains(rpcErr.Message(), "certificate")) ||
		rpcErr.Code() == grpccodes.Unauthenticated
}

func newRefreshCertInterceptor(
	state *refreshConnState,
	refreshCertificateFunc func(context.Context) error,
	updateConnFunc func(context.Context) (*grpc.ClientConn, error),
) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		invokeOn := func(entry *managedConn) error {
			defer state.release(entry)
			return invoker(ctx, method, req, reply, entry.conn, opts...)
		}

		entry, acquireErr := state.acquire(cc)
		if acquireErr != nil {
			return acquireErr
		}
		err := invokeOn(entry)
		if err == nil {
			return nil
		}

		if isCertRefreshError(err) {
			newEntry, refreshErr := state.refreshAndAcquire(ctx, entry.gen, refreshCertificateFunc, updateConnFunc)
			if refreshErr != nil {
				return refreshErr
			}
			return invokeOn(newEntry)
		}

		return err
	}
}

func RefreshCertInterceptor(refreshCertificateFunc func(context.Context) error, updateConnFunc func(context.Context) (*grpc.ClientConn, error)) grpc.UnaryClientInterceptor {
	return newRefreshCertInterceptor(&refreshConnState{}, refreshCertificateFunc, updateConnFunc)
}
