"""Apply the same WAN measurement fixture to one checked-out revision."""
from pathlib import Path
import sys

root = Path(sys.argv[1])
resource = root / "internal/e2e/wssmux_resources_test.go"
capacity = root / "internal/e2e/capacity_benchmark_test.go"


def replace_once(text, old, new):
    if text.count(old) != 1:
        raise ValueError(f"Fixture anchor changed: {old}")
    return text.replace(old, new)


text = resource.read_text(encoding="utf-8")
text = replace_once(
    text,
    "tun, _ := resourceTunnel(t)",
    "tun, tunnelPort := resourceTunnel(t)",
)
start = text.index("func resourceIdleConnections")
end = text.index("func TestWSMuxResourceProfile", start)
text = text[:start] + """func resourceIdleConnections(t *testing.T, tun *tunnel, count int) []net.Conn {
    t.Helper()
    connections := make([]net.Conn, count)
    t.Cleanup(func() {
        for _, connection := range connections {
            if connection != nil {
                connection.Close()
            }
        }
    })
    dial := func(index int) error {
        connection, err := net.DialTimeout("tcp", tun.Entry, 5*time.Second)
        if err != nil {
            return err
        }
        connections[index] = connection
        if err := connection.SetDeadline(time.Now().Add(10*time.Second)); err != nil {
            return err
        }
        if _, err := connection.Write([]byte{0x61}); err != nil {
            return err
        }
        var got [1]byte
        if _, err := io.ReadFull(connection, got[:]); err != nil {
            return err
        }
        if got[0] != 0x61 {
            return fmt.Errorf("idle stream returned %x", got)
        }
        return connection.SetDeadline(time.Time{})
    }
    const workers = 16
    results := make(chan error, workers)
    for worker := range workers {
        go func() {
            for index := worker; index < count; index += workers {
                if err := dial(index); err != nil {
                    results <- fmt.Errorf("idle connection %d: %w", index, err)
                    return
                }
            }
            results <- nil
        }()
    }
    var failure error
    for range workers {
        if err := <-results; err != nil && failure == nil {
            failure = err
        }
    }
    if failure != nil {
        t.Fatal(failure)
    }
    return connections
}

""" + text[end:]
text = replace_once(
    text,
    "payload := randomPayload(t, 4<<20)",
    "payload := randomPayload(t, 32<<20)",
)
text = replace_once(
    text,
    "seconds := time.Since(started).Seconds()",
    """seconds := time.Since(started).Seconds()
    output, err := exec.Command("ss", "-Htin", fmt.Sprintf("( sport = :%d or dport = :%d )", tunnelPort, tunnelPort)).CombinedOutput()
    if err != nil {
        t.Fatalf("cannot sample carrier RTT: %v: %s", err, output)
    }
    t.Logf("WAN_CARRIER_RTT %s", output)""",
)
text = replace_once(
    text,
    "sort.Slice(latencies,",
    't.Logf("WAN_PROBES=%d", len(latencies))\n    sort.Slice(latencies,',
)
text = text[:text.index("func setupWSMuxNetem")] + """func setupWSMuxNetem(t *testing.T, tunnelPort int) {
    t.Helper()
    run := func(program string, args ...string) {
        if output, err := exec.Command(program, args...).CombinedOutput(); err != nil {
            t.Fatalf("%s %v: %v: %s", program, args, err, output)
        }
    }
    run("ip", "link", "set", "lo", "mtu", "1500")
    run("ethtool", "-K", "lo", "tso", "off", "gso", "off", "gro", "off")
    run("tc", "qdisc", "add", "dev", "lo", "handle", "ffff:", "ingress")
    for index, portField := range []string{"dport", "sport"} {
        device := fmt.Sprintf("bpifb%d", index)
        run("ip", "link", "add", device, "type", "ifb")
        run("ip", "link", "set", device, "mtu", "1500", "up")
        run("ethtool", "-K", device, "tso", "off", "gso", "off", "gro", "off")
        run("tc", "qdisc", "add", "dev", device, "root", "netem",
            "delay", "75ms", "rate", "800mbit", "limit", "16000")
        run("tc", "filter", "add", "dev", "lo", "protocol", "ip", "parent", "ffff:",
            "prio", "1", "u32", "match", "ip", "protocol", "6", "0xff",
            "match", "ip", portField, strconv.Itoa(tunnelPort), "0xffff",
            "action", "mirred", "egress", "redirect", "dev", device)
    }
}
"""
rtt, workers = map(int, sys.argv[2:4])
if len(sys.argv) > 4:
    text = replace_once(text, '"rate", "800mbit"', f'"rate", "800mbit", "loss", "{sys.argv[4]}"')
text = replace_once(text, '"75ms"', f'"{rtt // 2}ms"')
text = replace_once(text, "const workers = 8", f"const workers = {workers}")
resource.write_text(text, encoding="utf-8")
text = capacity.read_text(encoding="utf-8")
capacity.write_text(
    replace_once(
        text,
        "tun := runPair(t, &cfg.Server, &cfg.Client, entryPort, tunnelPort)",
        """if os.Getenv("BP_RESOURCE_WAN") == "1" {
        setupWSMuxNetem(t, tunnelPort)
    }
    tun := runPair(t, &cfg.Server, &cfg.Client, entryPort, tunnelPort)""",
    ),
    encoding="utf-8",
)
