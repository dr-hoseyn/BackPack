// Compiled only via a Go test overlay in the unmodified network package.
package network

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	utls "github.com/refraction-networking/utls"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func s4check(e error) {
	if e != nil {
		panic(e)
	}
}
func s4require(ok bool, msg string) {
	if !ok {
		panic(msg)
	}
}
func s4path(name string) string { return filepath.Join(os.Getenv("S4_PKI"), name) }
func s4one(raw net.Conn, goServer bool, scenario string) (failure error) {
	defer raw.Close()
	defer func() {
		if why := recover(); why != nil {
			failure = fmt.Errorf("%v", why)
		}
	}()
	s4check(raw.SetDeadline(time.Now().Add(15 * time.Second)))
	c := raw
	if strings.HasPrefix(scenario, "handshake_") {
		_, err := io.Copy(io.Discard, raw)
		if err != nil {
			var ne net.Error
			s4require(errors.As(err, &ne) && !ne.Timeout(), "client never closed handshake")
		}
		return nil
	}
	if scenario != "tcp" && !strings.HasPrefix(scenario, "tcp_") && scenario != "truncated_tcp" {
		const token = "public-stage4-fixture"
		negative := scenario == "wrongca" || scenario == "wrongname" || scenario == "expired" || scenario == "alpn"
		var hs error
		var expected, answer string
		var version uint16
		var alpn string
		var nilKey, emptyKey []byte
		if goServer {
			leaf := "valid"
			if scenario == "expired" {
				leaf = "expired"
			}
			cfg, e := ServerTLSConfig(TLSSettings{CertFile: s4path(leaf + ".pem"), KeyFile: s4path(leaf + "-key.pem")}, func(string, ...any) {})
			s4check(e)
			if scenario == "tls12" {
				cfg.MaxVersion = tls.VersionTLS12
			}
			if scenario == "alpn" {
				cfg.NextProtos = []string{"fixture/1"}
			}
			if scenario == "h2_fallback" {
				cfg.NextProtos = []string{"h2"}
			}
			tc := tls.Server(raw, cfg)
			hs = tc.Handshake()
			if hs == nil {
				st := tc.ConnectionState()
				version = st.Version
				alpn = st.NegotiatedProtocol
				want := "test.local"
				if scenario == "ip" {
					want = ""
				}
				s4require(st.ServerName == want, "SNI")
				expected, e = WSSServerProof(&st, token)
				s4check(e)
				answer, e = WSSServerAnswer(&st, token)
				s4check(e)
				nilKey, e = st.ExportKeyingMaterial(WSSBindingLabel, nil, 32)
				s4check(e)
				emptyKey, e = st.ExportKeyingMaterial(WSSBindingLabel, []byte{}, 32)
				s4check(e)
				c = tc
			}
		} else {
			root := "root"
			if scenario == "wrongca" {
				root = "wrong"
			}
			der, err := os.ReadFile(s4path(root + ".der"))
			s4check(err)
			ca, err := x509.ParseCertificate(der)
			s4check(err)
			pool := x509.NewCertPool()
			pool.AddCert(ca)
			name := "test.local"
			if scenario == "wrongname" {
				name = "bad.local"
			} else if scenario == "ip" {
				name = "127.0.0.1"
			}
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			if scenario == "alpn" {
				other := tls.Client(raw, &tls.Config{ServerName: name, RootCAs: pool, MinVersion: tls.VersionTLS13, NextProtos: []string{"fixture/1"}})
				err := other.HandshakeContext(ctx)
				s4require(err != nil && strings.Contains(err.Error(), "application protocol"), "ALPN mismatch was not rejected")
				fmt.Printf("Go rejection %s %v\n", scenario, err)
				return nil
			}
			cfg := &utls.Config{ServerName: name, RootCAs: pool, MinVersion: utls.VersionTLS12}
			tc, err := uTLSClientConn(ctx, raw, name, true, cfg)
			hs = err
			if hs == nil {
				st := tc.ConnectionState()
				version = st.Version
				alpn = st.NegotiatedProtocol
				expected, err = wssClientBinding(tc, token)
				s4check(err)
				nilKey, err = st.ExportKeyingMaterial(WSSBindingLabel, nil, 32)
				s4check(err)
				emptyKey, err = st.ExportKeyingMaterial(WSSBindingLabel, []byte{}, 32)
				s4check(err)
				c = tc
			}
		}
		if negative {
			s4require(hs != nil, "negative handshake accepted")
			if !goServer {
				var invalid x509.CertificateInvalidError
				var unknown x509.UnknownAuthorityError
				var wrong x509.HostnameError
				s4require(errors.As(hs, &invalid) || errors.As(hs, &unknown) || errors.As(hs, &wrong), fmt.Sprintf("not certificate rejection %v", hs))
			}
			fmt.Printf("Go rejection %s %v\n", scenario, hs)
			return nil
		}
		s4check(hs)
		s4check(c.SetDeadline(time.Now().Add(15 * time.Second)))
		s4require(version == tls.VersionTLS13 && scenario != "tls12" || version == tls.VersionTLS12 && scenario == "tls12", "wrong TLS version")
		if scenario == "h2_fallback" {
			s4require(alpn == "", "expected Go HTTP/1.1 fallback")
		} else {
			s4require(alpn == "http/1.1", "wrong ALPN")
		}
		s4require(bytes.Equal(nilKey, emptyKey) == (version == tls.VersionTLS13), "context mismatch")
		got := make([]byte, 64)
		if goServer {
			_, e := io.ReadFull(c, got)
			s4check(e)
			s4require(hmac.Equal(got, []byte(expected)), "wrong client proof")
			_, e = io.WriteString(c, answer)
			s4check(e)
		} else {
			_, e := io.WriteString(c, expected)
			s4check(e)
			_, e = io.ReadFull(c, got)
			s4check(e)
			s4check(checkWSSServer(nilKey, token, "test.local", string(got)))
		}
	}
	switch scenario {
	case "truncated", "truncated_tcp":
		_, e := c.Write([]byte("cut"))
		s4check(e)
		return nil // close underlying TCP without close_notify
	case "read_timeout", "read_cancel", "tcp_cancel":
		_, e := c.Write([]byte{1})
		s4check(e)
		var b [1]byte
		n, e := c.Read(b[:])
		s4require(n == 0 && e != nil, "peer did not cancel")
		if ne, ok := e.(net.Error); ok {
			s4require(!ne.Timeout(), "timeout waiting for cancellation")
		}
		return nil
	case "write_cancel", "tcp_write_cancel":
		time.Sleep(250 * time.Millisecond)
		var b [1]byte
		_, e := io.ReadFull(c, b[:])
		s4check(e)
		s4require(b[0] == 0x37, "expected transfer before cancellation")
		return nil
	}
	n := 2097169
	if scenario == "concurrent" {
		n = 262147
	}
	data := make([]byte, n)
	for i := range data {
		data[i] = byte((i*19 + 5) % 251)
	}
	done := make(chan error, 1)
	go func() {
		frags := []int{1, 2, 7, 31, 255, 4097, 16383, 16384, 16385}
		for pos, j := 0, 0; pos < n; j++ {
			end := min(n, pos+frags[j%len(frags)])
			k, e := c.Write(data[pos:end])
			if e != nil {
				done <- e
				return
			}
			if k == 0 {
				done <- io.ErrShortWrite
				return
			}
			pos += k
		}
		done <- c.(interface{ CloseWrite() error }).CloseWrite()
	}()
	buf := make([]byte, n)
	_, e := io.ReadFull(c, buf)
	s4check(e)
	for i, v := range buf {
		s4require(v == byte((i*17+3)%251), "data mismatch")
	}
	k, e := c.Read(buf[:1])
	s4require(k == 0 && e == io.EOF, fmt.Sprintf("close %d %v", k, e))
	s4check(<-done)
	return nil
}

func TestStage4(t *testing.T) {
	for _, goServer := range []bool{true, false} {
		for _, scenario := range []string{"tcp", "tls12", "tls13", "ip", "concurrent", "wrongname", "wrongca", "expired", "alpn", "h2_fallback", "truncated_tcp", "truncated", "handshake_timeout", "handshake_cancel", "read_timeout", "read_cancel", "tcp_cancel", "write_cancel", "tcp_write_cancel"} {
			if !goServer && scenario == "h2_fallback" {
				continue
			}
			role := "server"
			if goServer {
				role = "client"
			}
			t.Run("Rust_"+role+"_"+scenario, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 22*time.Second)
				defer cancel()
				var l net.Listener
				var addr string
				var e error
				if goServer {
					l, e = net.Listen("tcp4", "127.0.0.1:0")
					if e != nil {
						t.Fatal(e)
					}
					defer l.Close()
					s4check(l.(*net.TCPListener).SetDeadline(time.Now().Add(12 * time.Second)))
					addr = l.Addr().String()
				}
				cmd := exec.CommandContext(ctx, os.Getenv("S4_PEER"), role, scenario, addr)
				var errs bytes.Buffer
				cmd.Stderr = &errs
				stdout, e := cmd.StdoutPipe()
				if e != nil {
					t.Fatal(e)
				}
				if e = cmd.Start(); e != nil {
					t.Fatal(e)
				}
				rd := bufio.NewReader(stdout)
				if !goServer {
					line, e := rd.ReadString('\n')
					if e != nil || !strings.HasPrefix(line, "READY 127.0.0.1:") {
						_ = cmd.Wait()
						t.Fatalf("startup %v %s", e, errs.String())
					}
					addr = strings.TrimSpace(strings.TrimPrefix(line, "READY "))
				}
				k := 1
				if scenario == "concurrent" {
					k = 8
				}
				done := make(chan error, k)
				for i := 0; i < k; i++ {
					var c net.Conn
					if goServer {
						c, e = l.Accept()
					} else {
						c, e = net.DialTimeout("tcp4", addr, 5*time.Second)
					}
					if e != nil {
						done <- e
						continue
					}
					go func() { done <- s4one(c, goServer, scenario) }()
				}
				for i := 0; i < k; i++ {
					if e := <-done; e != nil {
						t.Error(e)
					}
				}
				out, e := io.ReadAll(rd)
				if e != nil {
					t.Error(e)
				}
				if e := cmd.Wait(); e != nil || !strings.Contains(string(out), "PASS "+scenario) {
					t.Errorf("peer %v %s", e, errs.String())
				}
				t.Log(strings.TrimSpace(string(out)))
			})
		}
	}
}
