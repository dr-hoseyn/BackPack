package cmd

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func TestS2Reload(t *testing.T) {
	file := filepath.Join(t.TempDir(), "candidate.toml")
	synctest.Test(t, func(t *testing.T) {
		write := func(s string) {
			if err := os.WriteFile(file, []byte(s), 0600); err != nil {
				t.Fatal(err)
			}
		}
		base := "[client]\nremote_addr='127.0.0.1:12345'\ntransport='wssmux'\ntoken='fixture-private-value-00000000001'\n"
		write(base + "mux_version=1\n")
		current, err := loadConfig(file)
		if err != nil {
			t.Fatal(err)
		}
		applyDefaults(current)
		if err := validateConfig(current); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		changed := make(chan bool, 1)
		go func() {
			next, why := awaitConfigChange(ctx, ctx, file, current)
			changed <- why == wakeConfig && next != nil && next.Client.MuxVersion == 2
		}()
		synctest.Wait()
		for _, invalid := range []string{"[client", base + "mux_framesize=999999\n"} {
			write(invalid)
			time.Sleep(configPollInterval + time.Millisecond)
			synctest.Wait()
			select {
			case <-changed:
				t.Fatal("invalid configuration published")
			default:
			}
		}
		write(base + "mux_version=2\n# accepted\n")
		time.Sleep(configPollInterval + time.Millisecond)
		synctest.Wait()
		select {
		case ok := <-changed:
			if !ok {
				t.Fatal("wrong replacement")
			}
		default:
			t.Fatal("valid replacement did not wake watcher")
		}
		if current.Client.MuxVersion != 1 {
			t.Fatal("old generation mutated")
		}
	})
}
