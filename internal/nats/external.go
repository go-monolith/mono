package nats

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/go-monolith/mono/pkg/certreload"
	"github.com/go-monolith/mono/pkg/types"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Client-only mode (WithExternalServer): the manager connects to an external
// NATS server or cluster and starts no server. The application then runs on
// that one connection exactly as on the in-process or loopback connection of
// the embedded server: the lifecycle, the event bus and the plugins only use
// the connection, and probe JetStream through it.

// externalConnectRetryEvery is the pause between two attempts of the initial
// connection while no server is reachable; a variable so tests can shorten
// it.
var externalConnectRetryEvery = 250 * time.Millisecond

// externalHealthTimeout bounds the JetStream account request of
// JetStreamHealth in client-only mode, below any deadline of the caller.
const externalHealthTimeout = time.Second

// validateExternalConfig rejects the settings of the embedded server in
// client-only mode: they would be ignored silently. NewMonoApplication
// rejects them already with the public option names; this guards a direct
// caller of this package.
func validateExternalConfig(cfg *NATSConfig) error {
	conflicts := []struct {
		set  bool
		name string
	}{
		{cfg.HostSet, "host"},
		{cfg.PortSet, "port"},
		{cfg.DontListen, "DontListen"},
		{cfg.UseInProcessConn, "UseInProcessConn"},
		{cfg.ConfigFile != "", "config file"},
		{cfg.LogDebug || cfg.LogTrace || cfg.LogSysTrace, "server logging"},
		{cfg.MaxPayloadSet, "max payload"},
		{cfg.JetStreamEnabled, "JetStream storage"},
		{cfg.JetStreamDomain != "", "JetStream domain"},
		{cfg.SyncInterval != 0 || cfg.SyncAlways, "JetStream sync"},
		{cfg.ClusterEnabled, "clustering"},
		{cfg.Stateless, "stateless mode"},
		{cfg.ServerName != "", "server name"},
		{cfg.ClusterUsername != "" || cfg.ClusterPassword != "", "cluster auth"},
		{cfg.ClusterTLSCertFile != "" || cfg.ClusterTLSKeyFile != "" || cfg.ClusterTLSCAFile != "", "cluster TLS"},
		{cfg.SystemAccountUsername != "" || cfg.SystemAccountPassword != "", "system account"},
		{cfg.ClientTLS != nil, "client listener TLS"},
		{cfg.AutoTLS != nil, "AutoTLS"},
	}
	for _, c := range conflicts {
		if c.set {
			return fmt.Errorf("invalid configuration: %s configures the embedded NATS server and cannot be combined with an external server", c.name)
		}
	}
	return nil
}

// startExternal connects to the external server. The caller holds m.mu.
func (m *natsManager) startExternal(ctx context.Context) error {
	ext := m.config.External
	// The files are read by nats.go on each connect; check them here so a
	// missing file fails the start with its name instead of a nats.go error.
	for _, f := range []struct{ name, path string }{
		{"creds file", ext.CredsFile}, {"CA file", ext.CAFile}, {"client certificate file", ext.CertFile}, {"client key file", ext.KeyFile},
	} {
		if f.path == "" {
			continue
		}
		if _, err := os.Stat(f.path); err != nil {
			return fmt.Errorf("external NATS %s: %w", f.name, err)
		}
	}
	extOpts, err := m.externalOptions()
	if err != nil {
		return err
	}
	conn, err := connectExternal(ctx, ext.URLs, m.clientOptions(extOpts...), m.config.StartupReadyTimeout)
	if err != nil {
		return fmt.Errorf("failed to connect to the external NATS server %v: %w", redactURLs(ext.URLs), err)
	}
	_, tlsErr := conn.TLSConnectionState()
	usesTLS := tlsErr == nil
	if ext.RequireTLS && !usesTLS {
		// nats.Secure makes nats.go refuse a server without TLS; this keeps
		// the guarantee even if an option given later turned it off.
		conn.Close()
		return fmt.Errorf("external NATS connection to %s does not use TLS, but TLS is required", conn.ConnectedUrlRedacted())
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return fmt.Errorf("failed to create JetStream client: %w", err)
	}
	m.conn = conn
	m.js = js
	m.external = true
	m.logger.Info("NATS client connected to external server",
		"url", conn.ConnectedUrlRedacted(),
		"server_name", conn.ConnectedServerName(),
		"cluster", conn.ConnectedClusterName(),
		"tls", usesTLS,
		"max_payload", conn.MaxPayload())
	return nil
}

// externalOptions returns the nats.go options of the external connection:
// unlimited reconnects (an application must survive a rolling restart of the
// NATS cluster), the credentials and the TLS settings. They come after the
// framework defaults and before WithClientOptions, which can override them.
func (m *natsManager) externalOptions() ([]nats.Option, error) {
	ext := m.config.External
	opts := []nats.Option{nats.MaxReconnects(-1)}
	switch {
	case ext.CredsFile != "":
		opts = append(opts, nats.UserCredentials(ext.CredsFile))
	case ext.Username != "":
		opts = append(opts, nats.UserInfo(ext.Username, ext.Password))
	}
	tlsOpt, err := externalTLSOption(ext, m.logger)
	if err != nil {
		return nil, err
	}
	if tlsOpt != nil {
		opts = append(opts, tlsOpt)
	}
	if ext.RequireTLS {
		opts = append(opts, nats.Secure())
	}
	return opts, nil
}

// externalTLSOption returns the TLS option for the CA and client certificate
// files of ext, nil when neither is set (a tls:// URL or RequireTLS then
// verifies the server against the system roots). The client certificate is
// served through a reloader, so a renewed certificate is presented on the
// next reconnect.
func externalTLSOption(ext *types.ExternalNATSConfig, logger types.Logger) (nats.Option, error) {
	if ext.CAFile == "" && ext.CertFile == "" {
		return nil, nil
	}
	var rootsCB nats.RootCAsHandler
	if ext.CAFile != "" {
		pem, err := os.ReadFile(ext.CAFile)
		if err != nil {
			return nil, fmt.Errorf("external NATS CA file: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("external NATS CA file %s holds no certificate", ext.CAFile)
		}
		rootsCB = func() (*x509.CertPool, error) { return roots, nil }
	}
	var certCB nats.TLSCertHandler
	if ext.CertFile != "" {
		reloader, err := certreload.New(certreload.Config{
			CertFile: ext.CertFile,
			KeyFile:  ext.KeyFile,
			Usages:   []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			Name:     "external NATS client TLS",
			Logger:   logger,
		})
		if err != nil {
			return nil, fmt.Errorf("external NATS client certificate: %w", err)
		}
		// nats.go calls the handler on every connect, reconnects included.
		certCB = func() (tls.Certificate, error) { return *reloader.Certificate(), nil }
	}
	return nats.ClientTLSConfig(certCB, rootsCB), nil
}

// connectExternal connects to urls with opts. While no server is reachable
// it tries again, for at most timeout; any other failure (authentication,
// TLS, a missing file) is returned at once, since trying again cannot fix it.
func connectExternal(ctx context.Context, urls []string, opts []nats.Option, timeout time.Duration) (*nats.Conn, error) {
	servers := urls[0]
	for _, u := range urls[1:] {
		servers += "," + u
	}
	deadline := time.Now().Add(timeout)
	for {
		conn, err := nats.Connect(servers, opts...)
		if err == nil {
			return conn, nil
		}
		if !retryableConnectError(err) {
			return nil, RedactConfigError(err)
		}
		wait := min(externalConnectRetryEvery, time.Until(deadline))
		if wait <= 0 {
			return nil, fmt.Errorf("no server reachable within %s: %w", timeout, RedactConfigError(err))
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("%w (last error: %w)", ctx.Err(), RedactConfigError(err))
		case <-timer.C:
		}
	}
}

// retryableConnectError reports whether a failed connect may succeed later:
// no server was reachable or the dial timed out.
func retryableConnectError(err error) bool {
	if errors.Is(err, nats.ErrNoServers) || errors.Is(err, nats.ErrTimeout) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// externalJetStreamHealth asks the external server for the account's
// JetStream information: nil when JetStream is not enabled for the account,
// available when it answers.
func externalJetStreamHealth(ctx context.Context, js jetstream.JetStream) *types.JetStreamHealth {
	ctx, cancel := context.WithTimeout(ctx, externalHealthTimeout)
	defer cancel()
	if _, err := js.AccountInfo(ctx); err != nil {
		if errors.Is(err, jetstream.ErrJetStreamNotEnabled) || errors.Is(err, jetstream.ErrJetStreamNotEnabledForAccount) {
			return nil
		}
		return &types.JetStreamHealth{Message: fmt.Sprintf("JetStream status unavailable: %v", err)}
	}
	return &types.JetStreamHealth{Available: true}
}

// stopExternal drains and closes the connection to the external server; the
// server keeps running. The caller holds m.mu; stopExternal releases it.
func (m *natsManager) stopExternal(ctx context.Context) error {
	m.logger.Info("Closing NATS connection to external server")
	conn := m.conn
	m.conn = nil
	m.js = nil
	m.external = false
	m.mu.Unlock()
	if conn != nil {
		m.drainConnection(ctx, conn)
	}
	m.logger.Info("NATS connection to external server closed")
	return nil
}
