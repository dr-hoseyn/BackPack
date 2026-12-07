package network

import (
	"context"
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
	caPending         *wssCALoad
	roots             atomic.Pointer[x509.CertPool]
}

type wssCALoad struct {
	done  chan struct{}
	roots *x509.CertPool
	err   error
}

func (o *WSSClientOptions) applyWS(s *wsDialSettings) {
	if o != nil {
		s.tls = o
	}
}
func (o *WSMuxOptions) applyWS(s *wsDialSettings) { s.mux = o }

func (o *WSSClientOptions) rootCAs(ctx context.Context) (*x509.CertPool, error) {
	if o.CAFile == "" {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if roots := o.roots.Load(); roots != nil {
		return roots, nil
	}
	o.caMu.Lock()
	if roots := o.roots.Load(); roots != nil {
		o.caMu.Unlock()
		return roots, nil
	}
	// Share filesystem work, but let each dial stop waiting at its own deadline.
	load := o.caPending
	if load == nil {
		load = &wssCALoad{done: make(chan struct{})}
		o.caPending = load
		go o.loadRootCAs(load)
	}
	o.caMu.Unlock()
	select {
	case <-load.done:
		return load.roots, load.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (o *WSSClientOptions) loadRootCAs(load *wssCALoad) {
	load.roots, load.err = readWSSRootCAs(o.CAFile)
	o.caMu.Lock()
	defer o.caMu.Unlock()
	// Cache only a validated pool. Later dials can retry provisioning failures.
	if load.err == nil {
		o.roots.Store(load.roots)
	}
	o.caPending = nil
	close(load.done)
}

func readWSSRootCAs(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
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
	return roots, nil
}
