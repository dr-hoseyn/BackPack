package network

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/backpack/backpack/internal/utils"
	"github.com/xtaci/smux"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type s2Input struct {
	ID, Offer, Pool, Hex, Outcome string
	Pin, Version, Floor           int
}
type s2Corpus struct {
	Negotiation, Parser []s2Input
}

func s2Cases(t *testing.T) s2Corpus {
	var c s2Corpus
	raw, e := os.ReadFile(os.Getenv("S2_VECTORS"))
	auditCheck(t, e)
	auditCheck(t, json.Unmarshal(raw, &c))
	if len(c.Negotiation) < 14 || len(c.Parser) < 14 {
		t.Fatal("truncated corpus")
	}
	return c
}
func TestS2Negotiate(t *testing.T) {
	for _, r := range s2Cases(t).Negotiation {
		t.Run(r.ID, func(t *testing.T) {
			h := http.Header{}
			if r.Offer != "absent" {
				h.Set(WSMuxOfferHeader, r.Offer)
			}
			if r.Pool != "absent" {
				h.Set(WSMuxPoolHeader, r.Pool)
			}
			v, f, e := SelectWSMux(h, r.Pin)
			if (e != nil) != (r.Outcome == "reject") || v != r.Version || f != r.Floor {
				t.Fatal("unexpected negotiation", v, f, e)
			}
		})
	}
}

type s2Reader struct {
	net.Conn
	r   io.Reader
	cap int
}

func (c *s2Reader) Read(b []byte) (int, error)  { return c.r.Read(b[:min(len(b), c.cap)]) }
func (c *s2Reader) Write(b []byte) (int, error) { return len(b), nil }
func (c *s2Reader) Close() error                { return nil }

func TestS2Header(t *testing.T) {
	tail := []byte{0x82, 1, 1, 0x82, 8, 2, 0, 0, 0, 3, 0, 0, 0}
	for _, n := range []int{56, 65535, 65536, 65537} {
		prefix := "HTTP/1.1 101 Switching Protocols\r\nX: "
		h := []byte(prefix + strings.Repeat("x", n-len(prefix)-4) + "\r\n\r\n")
		check := func(split int) {
			src := io.MultiReader(bytes.NewReader(h[:split]), bytes.NewReader(append(bytes.Clone(h[split:]), tail...)))
			stream := muxUpgradeStream(&s2Reader{r: src, cap: 65550})
			buf := make([]byte, n+len(tail))
			_, e := io.ReadFull(stream, buf)
			if n > 65536 {
				if !errors.Is(e, errWSUpgradeHeadersTooLarge) {
					t.Fatal(n, split, e)
				}
			} else if e != nil || !bytes.Equal(buf[:n], h) || !bytes.Equal(buf[n:], tail) {
				t.Fatal("lost 101 tail", n, split, e)
			}
		}
		if n == 56 {
			for i := 0; i <= n; i++ {
				check(i)
			}
		} else {
			for _, i := range []int{0, n - 4, n - 3, n - 2, n - 1, n} {
				check(i)
			}
		}
	}
}
func TestS2Parser(t *testing.T) {
	for _, r := range s2Cases(t).Parser {
		t.Run(r.ID, func(t *testing.T) {
			data, e := hex.DecodeString(r.Hex)
			auditCheck(t, e)
			for _, limit := range []int{1, 2, 7, 8, 65535} {
				c := &s2Reader{r: bytes.NewReader(data), cap: limit}
				cfg := WSMuxSessionConfig(r.Version, MuxSettings{}, true)
				cfg.KeepAliveDisabled = true
				sess, e := smux.Server(c, cfg)
				auditCheck(t, e)
				sess.SetDeadline(time.Now().Add(2 * time.Second))
				x, e := sess.AcceptStream()
				switch r.Outcome {
				case "protocol":
					if !errors.Is(e, smux.ErrInvalidProtocol) {
						t.Fatal("want protocol error", e)
					}
				case "truncated":
					if !errors.Is(e, io.ErrUnexpectedEOF) {
						t.Fatal("want partial frame", e)
					}
				default:
					t.Fatal("unknown fixture")
				}
				if x != nil || sess.NumStreams() != 0 {
					t.Fatal("unexpected stream")
				}
				auditCheck(t, sess.Close())
			}
		})
	}
}

// Keep the peer open after injecting bytes. An EOF racing an accept would make
// the result nondeterministic. The final live stream is a parser barrier.
func TestS2Discard(t *testing.T) {
	for _, version := range []int{1, 2} {
		cfg := WSMuxSessionConfig(version, MuxSettings{}, true)
		cfg.KeepAliveDisabled = true
		a, b := net.Pipe()
		defer b.Close()
		auditCheck(t, b.SetDeadline(time.Now().Add(4*time.Second)))
		session, e := smux.Server(a, cfg)
		auditCheck(t, e)
		defer session.Close()
		session.SetDeadline(time.Now().Add(3 * time.Second))
		send := func(cmd byte, id uint32, v string) {
			auditCheck(t, auditSend(b, append(announcementHeader(byte(version), cmd, len(v), id), v...)))
		}
		send(3, 77, "")
		send(2, 95, "drop")
		send(1, 95, "")
		if version == 2 {
			send(4, 99, string(make([]byte, 8)))
		}
		send(0, 2, "")
		send(0, 2, "")
		send(2, 2, "")
		send(2, 2, "ok")
		send(1, 2, "")
		send(1, 2, "")
		send(2, 2, "lost")
		send(0, 7, "")
		s, e := session.AcceptStream()
		auditCheck(t, e)
		next, e := session.AcceptStream()
		auditCheck(t, e)
		if s.ID() != 2 || next.ID() != 7 || session.NumStreams() != 2 {
			t.Fatal("duplicate/ID handling")
		}
		raw, e := io.ReadAll(s)
		auditCheck(t, e)
		if string(raw) != "ok" {
			t.Fatal("post-FIN leak")
		}
		// Allow the reverse FINs to make progress.
		go io.Copy(io.Discard, b)
		s.Close()
		next.Close()
		if used, _ := session.ReceiveBufferUsage(); used != 0 || session.NumStreams() != 0 {
			t.Fatal("unreclaimed input")
		}
		session.Close()
		b.Close()
	}
}

// A tap observes the smux byte stream on either side of real WS/TLS framing.
// It forwards vector calls to preserve announcement pairing. No plaintext
// outside the synthetic exchange is captured.
type s2Tap struct {
	net.Conn
	mu       sync.Mutex
	tx, rx   bytes.Buffer
	ordinary bool
}

func (c *s2Tap) OrdinaryWSSMux() bool { return c.ordinary }
func (c *s2Tap) Read(b []byte) (int, error) {
	n, e := c.Conn.Read(b)
	c.mu.Lock()
	c.rx.Write(b[:n])
	c.mu.Unlock()
	return n, e
}
func (c *s2Tap) Write(b []byte) (int, error) {
	n, e := c.Conn.Write(b)
	c.mu.Lock()
	c.tx.Write(b[:n])
	c.mu.Unlock()
	return n, e
}
func (c *s2Tap) WriteBuffers(v [][]byte) (int, error) {
	if vec, ok := c.Conn.(interface{ WriteBuffers([][]byte) (int, error) }); ok {
		n, e := vec.WriteBuffers(v)
		if e == nil {
			c.mu.Lock()
			for _, b := range v {
				c.tx.Write(b)
			}
			c.mu.Unlock()
		}
		return n, e
	}
	return c.Write(bytes.Join(v, nil))
}
func (c *s2Tap) snapshot() (string, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return hex.EncodeToString(c.tx.Bytes()), hex.EncodeToString(c.rx.Bytes())
}
func s2EOF(t *testing.T, s *smux.Stream) {
	t.Helper()
	var buf [1]byte
	n, e := s.Read(buf[:])
	if n != 0 || e != io.EOF {
		t.Fatalf("EOF got %d,%v", n, e)
	}
}
func s2Read(t *testing.T, c io.Reader, want []byte) {
	t.Helper()
	b := make([]byte, len(want))
	_, e := io.ReadFull(c, b)
	auditCheck(t, e)
	if !bytes.Equal(b, want) {
		t.Fatal("payload mismatch")
	}
}
func TestS2Trace(t *testing.T) {
	for _, mode := range []string{"framed1", "framed2", "raw1"} {
		t.Run(mode, func(t *testing.T) {
			version := int(mode[len(mode)-1] - '0')
			server, client, _ := announcementPair(t, true, mode != "raw1")
			tx := &s2Tap{Conn: WSMuxAnnouncementStream(server), ordinary: version == 2}
			rx := &s2Tap{Conn: WSMuxStream(client), ordinary: version == 2}
			cfg := WSMuxSessionConfig(version, MuxSettings{MaxStreamBuffer: 262144}, true)
			cfg.KeepAliveDisabled = true
			a, e := smux.Client(tx, cfg)
			auditCheck(t, e)
			defer a.Close()
			b, e := smux.Server(rx, cfg)
			auditCheck(t, e)
			defer b.Close()
			b.SetDeadline(time.Now().Add(4 * time.Second))
			x, e := a.OpenStream()
			auditCheck(t, e)
			x.SetDeadline(time.Now().Add(5 * time.Second))
			auditCheck(t, utils.SendBinaryString(x, "8080"))
			y, e := b.AcceptStream()
			auditCheck(t, e)
			target, e := utils.ReceiveBinaryString(y)
			auditCheck(t, e)
			if x.ID() != 3 || y.ID() != 3 || target != "8080" {
				t.Fatal("stream identity")
			}
			y.SetDeadline(time.Now().Add(5 * time.Second))
			auditCheck(t, auditSend(x, []byte("abc")))
			s2Read(t, y, []byte("abc"))
			if version == 2 {
				payload := bytes.Repeat([]byte{0x5a}, 248)
				auditCheck(t, auditSend(x, payload))
				s2Read(t, y, payload[:247])
				// No advertisement before 257 bytes. The next byte must trigger it.
				if sent, _ := rx.snapshot(); sent != "" {
					t.Fatal("early UPD")
				}
				s2Read(t, y, payload[247:])
				s2Until(t, "UPD observed", func() bool { _, got := tx.snapshot(); return len(got) >= 32 })
			}
			auditCheck(t, x.CloseWrite())
			s2EOF(t, y)
			auditCheck(t, auditSend(y, []byte("reply")))
			s2Read(t, x, []byte("reply"))
			auditCheck(t, y.CloseWrite())
			s2EOF(t, x)
			s2Empty(t, auditPair{a: a, b: b})
			sent, back := tx.snapshot()
			reply, received := rx.snapshot()
			if sent != received || reply != back {
				t.Fatal("mask or framing changed smux bytes")
			}
			fmt.Println("S2TRACE", mode, sent, reply)
			s2End(t, auditPair{a: a, b: b})
		})
	}
}

// Replay the exact stream produced by the opening peer into a fresh Go
// receiver. Use a duplex pipe to keep EOF separate from command boundaries.
func TestS2Replay(t *testing.T) {
	raw, e := os.ReadFile(os.Getenv("S2_EXCHANGES"))
	auditCheck(t, e)
	var file struct {
		Exchanges map[string]struct {
			Version int
			Server  string `json:"server_hex"`
			Client  string `json:"client_hex"`
		}
	}
	auditCheck(t, json.Unmarshal(raw, &file))
	if len(file.Exchanges) != 3 {
		t.Fatal("exchange set")
	}
	for _, mode := range []string{"framed1", "framed2", "raw1"} {
		trace := file.Exchanges[mode]
		data, e := hex.DecodeString(trace.Server)
		auditCheck(t, e)
		for _, step := range []int{1, 2, 3, 4, 5, 6, 7, 8, 32768} {
			a, b := net.Pipe()
			b.SetDeadline(time.Now().Add(4 * time.Second))
			cfg := WSMuxSessionConfig(trace.Version, MuxSettings{}, true)
			cfg.KeepAliveDisabled = true
			sess, e := smux.Server(&s2Tap{Conn: a, ordinary: trace.Version == 2}, cfg)
			auditCheck(t, e)
			sess.SetDeadline(time.Now().Add(4 * time.Second))
			drain := make(chan bool, 1)
			go func() { io.Copy(io.Discard, b); drain <- true }()
			sent := make(chan error, 1)
			go func() {
				for i := 0; i < len(data); i += step {
					if e := auditSend(b, data[i:min(i+step, len(data))]); e != nil {
						sent <- e
						return
					}
				}
				sent <- nil
			}()
			stream, e := sess.AcceptStream()
			auditCheck(t, e)
			stream.SetDeadline(time.Now().Add(4 * time.Second))
			target, e := utils.ReceiveBinaryString(stream)
			auditCheck(t, e)
			if target != "8080" || stream.ID() != 3 {
				t.Fatal("replay header")
			}
			s2Read(t, stream, []byte("abc"))
			if trace.Version == 2 {
				s2Read(t, stream, bytes.Repeat([]byte{0x5a}, 248))
			}
			s2EOF(t, stream)
			auditCheck(t, <-sent)
			auditCheck(t, stream.CloseWrite())
			stream.Close()
			if sess.NumStreams() != 0 {
				t.Fatal("replay retained stream")
			}
			sess.Close()
			b.Close()
			<-drain
			answer, err := hex.DecodeString(trace.Client)
			auditCheck(t, err)
			s2ReplayAnswer(t, trace.Version, step, data, answer)
		}
	}
}

// Replay the accepting peer's UPD, response and FIN into the opening role.
// Confirm the opening prefix too, before releasing the independent answer.
func s2ReplayAnswer(t *testing.T, version, step int, request, answer []byte) {
	a, b := net.Pipe()
	defer b.Close()
	b.SetDeadline(time.Now().Add(4 * time.Second))
	cfg := WSMuxSessionConfig(version, MuxSettings{MaxStreamBuffer: 262144}, true)
	cfg.KeepAliveDisabled = true
	sess, e := smux.Client(&s2Tap{Conn: a, ordinary: version == 2}, cfg)
	auditCheck(t, e)
	defer sess.Close()
	done := make(chan error, 1)
	go func() {
		read := func(want []byte) error {
			got := make([]byte, len(want))
			if _, err := io.ReadFull(b, got); err != nil {
				return err
			}
			if !bytes.Equal(got, want) {
				return errors.New("request prefix changed")
			}
			return nil
		}
		write := func(data []byte) error {
			for i := 0; i < len(data); i += step {
				if err := auditSend(b, data[i:min(i+step, len(data))]); err != nil {
					return err
				}
			}
			return nil
		}
		if err := read(request[:len(request)-8]); err != nil {
			done <- err
			return
		}
		if version == 2 {
			if err := write(answer[:16]); err != nil {
				done <- err
				return
			}
			answer = answer[16:]
		}
		if err := read(request[len(request)-8:]); err != nil {
			done <- err
			return
		}
		done <- write(answer)
	}()
	stream, e := sess.OpenStream()
	auditCheck(t, e)
	stream.SetDeadline(time.Now().Add(4 * time.Second))
	auditCheck(t, utils.SendBinaryString(stream, "8080"))
	auditCheck(t, auditSend(stream, []byte("abc")))
	if version == 2 {
		auditCheck(t, auditSend(stream, bytes.Repeat([]byte{0x5a}, 248)))
	}
	auditCheck(t, stream.CloseWrite())
	s2Read(t, stream, []byte("reply"))
	s2EOF(t, stream)
	auditCheck(t, <-done)
	stream.Close()
	if n, _ := sess.ReceiveBufferUsage(); n != 0 || sess.NumStreams() != 0 {
		t.Fatal("answer replay leaked credit")
	}
}
