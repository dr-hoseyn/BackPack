package e2e

import (
 "context"
 "encoding/json"
 "fmt"
 "io"
 "net"
 "os"
 "runtime"
 "slices"
 "strconv"
 "sync"
 "sync/atomic"
 "testing"
 "time"

 "github.com/backpack/backpack/internal/client"
 "github.com/backpack/backpack/internal/server"
 "github.com/backpack/backpack/internal/server/transport"
 "github.com/shirou/gopsutil/v4/process"
 "golang.org/x/time/rate"
)

type wanSample struct {
 CPU float64 `json:"cpu_seconds"`
 Allocs uint64 `json:"allocs"`
 Bytes uint64 `json:"allocated_bytes"`
 Heap uint64 `json:"heap_end_bytes"`
 RSS uint64 `json:"peak_rss_bytes"`
 Timers transport.WANTimerSample `json:"timers"`
}
type wanMeter struct {
 self *process.Process
 startCPU float64
 start runtime.MemStats
 stop chan struct{}
 done chan struct{}
 peak uint64
}
func wanStartMeter() *wanMeter {
 s, err := process.NewProcess(int32(os.Getpid())); if err != nil { panic(err) }
 cpu, err := s.Times(); if err != nil { panic(err) }
 m := &wanMeter{self:s,startCPU:cpu.Total(),stop:make(chan struct{}),done:make(chan struct{})}
 runtime.ReadMemStats(&m.start)
 if rss, err := s.MemoryInfo(); err == nil {m.peak=rss.RSS}
 go func() {
   defer close(m.done)
   tick := time.NewTicker(100*time.Millisecond)
   defer tick.Stop()
   for {
     select {
     case <-m.stop: return
     case <-tick.C:
       if rss, err := s.MemoryInfo(); err == nil {m.peak=max(m.peak,rss.RSS)}
     }
   }
 }()
 return m
}
func (m *wanMeter) finish() wanSample {
 close(m.stop); <-m.done
 cpu, err := m.self.Times(); if err != nil {panic(err)}
 var now runtime.MemStats; runtime.ReadMemStats(&now)
 if rss, err := m.self.MemoryInfo(); err == nil {m.peak=max(m.peak,rss.RSS)}
 return wanSample{cpu.Total()-m.startCPU,now.Mallocs-m.start.Mallocs,now.TotalAlloc-m.start.TotalAlloc,now.HeapAlloc,m.peak,transport.WANTimerStats()}
}
func wanPrint(tag string, value any) {
 data,err:=json.Marshal(value); if err!=nil {panic(err)}
 fmt.Printf("%s %s\n",tag,data)
}
func wanEnv(name string) int {
 n,err:=strconv.Atoi(os.Getenv(name)); if err!=nil || n<1 {panic(name)};return n
}
func TestWSMuxWANPeer(t *testing.T) {
 role:=os.Getenv("BP_WAN_ROLE")
 if role=="" {t.Skip("WAN A/B fixture")}
 token:=os.Getenv("BP_WAN_TOKEN")
 ctx,cancel:=context.WithCancel(t.Context());defer cancel()
 if role=="client" {
  ln,err:=net.Listen("tcp","127.0.0.1:0");if err!=nil{t.Fatal(err)}
  defer ln.Close()
  backendDone:=make(chan struct{})
  var meter *wanMeter
  var meterLock sync.Mutex
  var endOnce sync.Once
  go func(){
   for {
    c,err:=ln.Accept();if err!=nil{return}
    go func(c net.Conn){
     defer c.Close()
     var first [1]byte
     if _,err:=io.ReadFull(c,first[:]);err!=nil{return}
     if first[0]==0xfe || first[0]==0xff {
       meterLock.Lock()
       if first[0]==0xfe && meter==nil {meter=wanStartMeter()}
       if first[0]==0xff && meter!=nil {
        endOnce.Do(func(){wanPrint("WAN_CLIENT",meter.finish())})
       }
       meterLock.Unlock()
       c.Write(first[:])
       if first[0]==0xff {time.Sleep(500*time.Millisecond);select {case <-backendDone:default: close(backendDone)}}
       return
     }
     if _,err=c.Write(first[:]);err!=nil{return}
     io.Copy(struct{io.Writer}{c},struct{io.Reader}{c})
    }(c)
   }
  }()
  fmt.Printf("WAN_BACKEND %s\n",ln.Addr())
  cli:=baseClientConfig("wssmux",os.Getenv("BP_WAN_REMOTE"),token,nil)
  // The target address is sent by the server's forwarding mapping.
  cli.ConnectionPool,cli.WSMuxMaxSessions=12,12
  cli.Keepalive=45
  cli.MaxReceiveBuffer,cli.MaxStreamBuffer=32<<20,16<<20
  cli.SO_RCVBUF,cli.SO_SNDBUF=16<<20,16<<20
  go client.NewClient(cli,ctx).Start()
  select{case <-backendDone:case <-time.After(150*time.Second):t.Fatal("did not finish remote workload")}
  return
 }

 port,entry:=wanEnv("BP_WAN_PORT"),wanEnv("BP_WAN_ENTRY")
 backend:=os.Getenv("BP_WAN_BACKEND")
 srv:=baseServerConfig("wssmux",port,entry,backend,token)
 srv.BindAddr=net.JoinHostPort("0.0.0.0",strconv.Itoa(port))
 srv.Ports=[]string{fmt.Sprintf("127.0.0.1:%d=%s",entry,backend)}
 srv.ChannelSize,srv.MuxCon=4096,128
 srv.Keepalive,srv.Heartbeat=45,20
 srv.MaxReceiveBuffer,srv.MaxStreamBuffer=32<<20,16<<20
 srv.SO_RCVBUF,srv.SO_SNDBUF=16<<20,16<<20
 go server.NewServer(srv,ctx).Start()
 tun:=&tunnel{Entry:fmt.Sprintf("127.0.0.1:%d",entry)}
 if err:=tun.waitReady(25*time.Second);err!=nil{t.Fatal(err)}
 count:=wanEnv("BP_WAN_IDLE")
 idles:=make([]net.Conn,count)
 defer func(){for _,c:=range idles{if c!=nil {c.Close()}}}()
 var wg sync.WaitGroup
 failed:=make(chan error,count)
 var next atomic.Int64
 for range 32{
  wg.Go(func(){
   for {
    i:=int(next.Add(1))-1;if i>=count{return}
    c,err:=net.DialTimeout("tcp",tun.Entry,3*time.Second)
    if err!=nil{failed<-err;continue}
    idles[i]=c
    c.SetDeadline(time.Now().Add(10*time.Second))
    _,err=c.Write([]byte{0x61})
    var got [1]byte
    if err==nil{_,err=io.ReadFull(c,got[:])}
    if err!=nil||got[0]!=0x61{failed<-fmt.Errorf("idle %d: %x %v",i,got,err)}
    c.SetDeadline(time.Time{})
   }
  })
 }
 wg.Wait()
 select{case e:=<-failed:t.Fatal(e);default:}
 runtime.GC()
 payload:=randomPayload(t,8<<20)
 payload[0]=0x61
 if err:=tun.roundTrip(payload[:1<<20]);err!=nil{t.Fatal(err)}
 if err:=tun.roundTrip([]byte{0xfe});err!=nil{t.Fatal(err)}
 meter:=wanStartMeter()
 duration:=time.Duration(wanEnv("BP_WAN_SECONDS"))*time.Second
 workers:=wanEnv("BP_WAN_WORKERS")
 offered:=wanEnv("BP_WAN_MBPS")
 limiter:=rate.NewLimiter(rate.Limit(float64(offered)*1e6/8),256<<10)
 started:=time.Now()
 deadline:=started.Add(duration)
 var delivered atomic.Uint64
 errs:=make(chan error,workers)
 for range workers{
  wg.Go(func(){
   for time.Now().Before(deadline){
    if err:=resourceOfferedRoundTrip(tun,payload,limiter);err!=nil{errs<-err;return}
    delivered.Add(uint64(len(payload)))
   }
  })
 }
 probes:=make(chan []float64,4)
 var probeErrors atomic.Uint64
 for range cap(probes){
  go func(){
   var times []float64
   var short [128]byte
   short[0]=0x61
   for time.Now().Before(deadline){
    sent:=time.Now()
    if err:=tun.roundTrip(short[:]);err!=nil{probeErrors.Add(1)}else{
     times=append(times,float64(time.Since(sent))/float64(time.Millisecond))
    }
    time.Sleep(8*time.Millisecond)
   }
   probes<-times
  }()
 }
 wg.Wait()
 secs:=time.Since(started).Seconds()
 var requests []float64
 for range cap(probes){requests=append(requests,<-probes...)}
 local:=meter.finish()
 if err:=tun.roundTrip([]byte{0xff});err!=nil{t.Fatal(err)}
 close(errs)
 for e:=range errs{t.Error(e)}
 if len(requests)==0 {t.Fatal("no successful short requests")}
 slices.Sort(requests)
 sample:=struct{
  Goodput float64 `json:"goodput_mbps"`
  P99 float64 `json:"p99_ms"`
  P50 float64 `json:"p50_ms"`
  Probes int `json:"probes"`
  ProbeErrors uint64 `json:"probe_errors"`
  Bytes uint64 `json:"verified_bytes_each_direction"`
  Seconds float64 `json:"seconds"`
  Idle int `json:"idle_connections"`
  Offered int `json:"offered_mbps"`
  Stats wanSample `json:"server"`
 }{float64(delivered.Load())*8/secs/1e6,requests[(len(requests)*99+99)/100-1],requests[len(requests)/2],len(requests),probeErrors.Load(),delivered.Load(),secs,count,offered,local}
 wanPrint("WAN_RESULT",sample)
}

