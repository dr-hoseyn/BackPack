package network

import (
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	"github.com/backpack/backpack/config"
)

var errWSBinaryRequired = errors.New("websocket stream requires binary messages")

// WSDialOption configures one upgrade without changing the older call sites.
type WSDialOption interface{ applyWS(*wsDialSettings) }

type wsDialSettings struct {
	mux *WSMuxOptions
	tls *WSSClientOptions
}

// WSSClientOptions is owned by one transport configuration and shared by its
// control and pool dials. Reloading configuration creates a fresh CA snapshot.
type WSSClientOptions struct {
	CAFile            string
	ServerName        string
	AllowLegacyServer bool
	HTTP11Only        bool
	Routes            map[string]config.WSSMuxRoute
	caMu              sync.Mutex
	roots             atomic.Pointer[x509.CertPool]
}

func (o *WSSClientOptions) applyWS(s *wsDialSettings) {
	if o != nil {
		s.tls = o
	}
}
func (o *WSMuxOptions) applyWS(s *wsDialSettings) { s.mux = o }

func (o *WSSClientOptions) rootCAs() (*x509.CertPool, error) {
	if o.CAFile == "" {
		return nil, nil
	}
	if roots := o.roots.Load(); roots != nil {
		return roots, nil
	}
	o.caMu.Lock()
	defer o.caMu.Unlock()
	if roots := o.roots.Load(); roots != nil {
		return roots, nil
	}

	// Remember a complete trust snapshot. A file that is still being
	// provisioned must be tried again by a later dial.
	pem, err := os.ReadFile(o.CAFile)
	if err != nil {
		return nil, fmt.Errorf("wss: read trusted CA file: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		roots = x509.NewCertPool()
	}
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("wss: trusted CA file contains no certificates")
	}
	o.roots.Store(roots)
	return roots, nil
}
