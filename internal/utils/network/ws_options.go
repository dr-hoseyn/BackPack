package network

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"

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
	once              sync.Once
	rootsReady        chan struct{}
	roots             *x509.CertPool
	err               error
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
	// The file and system trust store are loaded once per configuration.
	// Callers can stop waiting for filesystem I/O when their dial ends.
	o.once.Do(func() {
		o.rootsReady = make(chan struct{})
		go o.loadRootCAs()
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-o.rootsReady:
		return o.roots, o.err
	}
}

func (o *WSSClientOptions) loadRootCAs() {
	defer close(o.rootsReady)
	pem, err := os.ReadFile(o.CAFile)
	if err != nil {
		o.err = fmt.Errorf("wss: read trusted CA file: %w", err)
		return
	}
	o.roots, err = x509.SystemCertPool()
	if err != nil {
		o.roots = x509.NewCertPool()
	}
	if !o.roots.AppendCertsFromPEM(pem) {
		o.err = errors.New("wss: trusted CA file contains no certificates")
	}
}
