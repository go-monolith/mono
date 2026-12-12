package types

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
)

// ExternalNATSConfig makes the application a client of an external NATS
// server or cluster instead of starting an embedded server (see
// WithNATSExternalServer). The framework opens one client connection to the
// URLs, with the credentials and TLS settings below, and runs every module on
// it; it starts no NATS server, opens no listener and writes no JetStream data
// to local disk. Whether JetStream is available is the server's (and the
// account's) decision.
type ExternalNATSConfig struct {
	// URLs are the servers to connect to, nats://host[:port] or
	// tls://host[:port] (port 4222 by default). At least one is required.
	// For a cluster, list several: the client also learns the other servers
	// from the one it connects to. A URL may carry user info, unless
	// CredsFile or Username is set.
	URLs []string

	// CredsFile is a NATS .creds file (user JWT and NKey seed) for
	// decentralized (operator mode) authentication. It is read on every
	// connect, so a rotated file is used on the next reconnect. Optional;
	// not combined with Username.
	CredsFile string

	// Username and Password authenticate with a user of the server's
	// authorization configuration. Optional; not combined with CredsFile.
	Username string
	Password string

	// CAFile is the PEM file of the CA (or CAs) the server certificate must
	// chain to. Empty means the system roots. Setting it enables TLS.
	CAFile string

	// CertFile and KeyFile are the PEM files of a client certificate and its
	// key, for a server that requires mutual TLS. Both or neither. The files
	// are read again when they change (pkg/certreload), so a renewed
	// certificate is presented on the next reconnect. Setting them enables
	// TLS.
	CertFile string
	KeyFile  string

	// RequireTLS refuses a connection without TLS: a server that does not
	// offer TLS fails the start (nats.ErrSecureConnWanted), and nats://
	// URLs are upgraded to TLS. A tls:// URL, CAFile or CertFile enable TLS
	// as well; RequireTLS makes it mandatory without them.
	RequireTLS bool
}

// Validate checks the configuration: at least one nats:// or tls:// URL with
// a host, at most one source of credentials, and a client certificate with
// its key. Files are checked when the application connects. Errors name a
// URL by its index only, since a URL may carry credentials.
func (c *ExternalNATSConfig) Validate() error {
	if c == nil {
		return errors.New("external NATS config cannot be nil")
	}
	if len(c.URLs) == 0 {
		return errors.New("external NATS needs at least one server URL")
	}
	userInfo := false
	for i, raw := range c.URLs {
		u, err := url.Parse(raw)
		if err != nil {
			return fmt.Errorf("external NATS URL at index %d is not a valid URL", i)
		}
		if u.Scheme != "nats" && u.Scheme != "tls" {
			return fmt.Errorf("external NATS URL at index %d must use the nats:// or tls:// scheme", i)
		}
		if u.Hostname() == "" {
			return fmt.Errorf("external NATS URL at index %d has no host", i)
		}
		if u.User != nil {
			userInfo = true
		}
	}
	if c.CredsFile != "" && c.Username != "" {
		return errors.New("external NATS credentials: use either a creds file or a username and password, not both")
	}
	if c.Password != "" && c.Username == "" {
		return errors.New("external NATS credentials: a password needs a username")
	}
	if userInfo && (c.CredsFile != "" || c.Username != "") {
		return errors.New("external NATS credentials: a URL carries user info and a creds file or username is set; use one of them")
	}
	if (c.CertFile == "") != (c.KeyFile == "") {
		return errors.New("external NATS TLS needs both a client certificate file and a key file, or neither")
	}
	return nil
}

// TLSEnabled reports whether connections use TLS: RequireTLS, a CA or
// client certificate file, or a tls:// URL.
func (c *ExternalNATSConfig) TLSEnabled() bool {
	if c == nil {
		return false
	}
	if c.RequireTLS || c.CAFile != "" || c.CertFile != "" {
		return true
	}
	for _, raw := range c.URLs {
		if u, err := url.Parse(raw); err == nil && u.Scheme == "tls" {
			return true
		}
	}
	return false
}

// Clone returns a deep copy of the configuration, nil for nil.
func (c *ExternalNATSConfig) Clone() *ExternalNATSConfig {
	if c == nil {
		return nil
	}
	cp := *c
	cp.URLs = slices.Clone(c.URLs)
	return &cp
}
