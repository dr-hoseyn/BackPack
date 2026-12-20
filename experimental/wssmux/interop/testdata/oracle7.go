// Test-only executable over the unmodified BackPack transport constructors.
package main

import (
	"bufio"
	"context"
	"fmt"
	"github.com/backpack/backpack/config"
	client "github.com/backpack/backpack/internal/client/transport"
	server "github.com/backpack/backpack/internal/server/transport"
	"github.com/backpack/backpack/internal/utils/network"
	"github.com/sirupsen/logrus"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

func val(k string) string { return os.Getenv("W7_" + k) }
func num(k string) int    { n, _ := strconv.Atoi(val(k)); return n }
func main() {
	log := logrus.New()
	log.SetLevel(logrus.ErrorLevel)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wait func()
	var live func() bool
	mode := config.WSSMUX
	if val("MODE") == "ws" {
		mode = config.WSMUX
	}
	hub, token := val("HUB"), val("TOKEN")
	if !strings.HasPrefix(hub, "127.0.0.1:") || token == "" {
		panic("local fixture only")
	}
	if os.Args[1] == "server" {
		s := server.NewWSMuxServer(ctx, &server.WsMuxConfig{BindAddr: hub, Token: token, SimpleAuth: val("MODE") == "simple", TLSCertFile: val("CERT"), TLSKeyFile: val("KEY"), Ports: strings.Split(val("MAP"), ";"), Nodelay: true, KeepAlive: 30 * time.Second, Heartbeat: 10 * time.Second, ChannelSize: 4096, MuxCon: num("PER"), MaxSessions: num("SESSIONS"), MuxVersion: num("VERSION"), Mode: mode, ProxyProtocol: val("PROXY") == "1", MaxConnections: num("LIMIT")}, log)
		s.Start()
		live = s.DataReady
		wait = func() { t, done := context.WithTimeout(context.Background(), 3*time.Second); defer done(); s.Wait(t) }
	} else {
		c := client.NewWSMuxClient(ctx, &client.WsMuxConfig{RemoteAddr: hub, Endpoints: network.NewEndpoints(hub), Token: token, SimpleAuth: val("MODE") == "simple", Nodelay: true, KeepAlive: 30 * time.Second, RetryInterval: time.Second, DialTimeOut: 5 * time.Second, MuxVersion: num("VERSION"), ConnPoolSize: num("POOL"), MaxSessions: num("SESSIONS"), Mode: mode, WSS: &network.WSSClientOptions{ServerName: val("NAME"), HTTP11Only: true, CAFile: val("CA")}}, log)
		c.Start()
		live = c.DataReady
		wait = c.WaitStopped
	}
	fmt.Println("STARTED")
	scan := bufio.NewScanner(os.Stdin)
	for scan.Scan() {
		cmd := scan.Text()
		if cmd == "stop" {
			break
		}
		if cmd == "status" {
			var m runtime.MemStats
			if val("PROFILE") == "1" {
				runtime.ReadMemStats(&m)
			}
			fmt.Printf("STATUS -1 %d -1 -1 -1 -1 %d %d %d\n", map[bool]int{true: 1, false: 0}[live()], runtime.NumGoroutine(), m.Mallocs, m.TotalAlloc)
		}
	}
	cancel()
	wait()
	fmt.Println("STOPPED")
}
