package tunnelspec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/backpack/backpack/config"
	"github.com/backpack/backpack/internal/utils/network"
)

var ErrSettingsChanged = errors.New("settings changed since the preview; review the latest settings and try again")

// EditPreview contains values safe to show in a terminal or browser. Raw
// configurations and credentials never leave the settings writer.
type EditPreview struct {
	Revision string       `json:"revision"`
	Changes  []ConfigDiff `json:"changes"`
}

type ConfigDiff struct {
	Field  string `json:"field"`
	Before string `json:"before"`
	After  string `json:"after"`
}

func ConfigRevision(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func PreviewChange(before, after []byte) (EditPreview, error) {
	var oldDoc, nextDoc map[string]any
	if _, err := toml.Decode(string(before), &oldDoc); err != nil {
		return EditPreview{}, fmt.Errorf("current config does not parse: %w", err)
	}
	if _, err := toml.Decode(string(after), &nextDoc); err != nil {
		return EditPreview{}, fmt.Errorf("new config does not parse: %w", err)
	}
	client, _ := nextDoc["client"].(map[string]any)
	server, _ := nextDoc["server"].(map[string]any)
	_, hasRoutes := client["wssmux_routes"]
	_, hasClientLimit := client["wsmux_max_sessions"]
	_, hasServerLimit := server["wssmux_max_sessions"]
	_, hasClientHalfClose := client["half_close_timeout"]
	_, hasServerHalfClose := server["half_close_timeout"]
	hasMuxSizing := func(side map[string]any) bool {
		return side["mux_framesize"] != nil || side["mux_recievebuffer"] != nil || side["mux_streambuffer"] != nil
	}
	if hasRoutes || hasClientLimit || hasServerLimit || hasClientHalfClose || hasServerHalfClose ||
		hasMuxSizing(client) || hasMuxSizing(server) {
		var candidate config.Config
		if _, err := toml.Decode(string(after), &candidate); err != nil {
			return EditPreview{}, fmt.Errorf("new config does not parse: %w", err)
		}
		if err := candidate.ValidateWSMuxSessionLimits(); err != nil {
			return EditPreview{}, err
		}
		if err := config.ValidateWSMuxHalfCloseTimeouts(candidate.Server.HalfCloseTimeout, candidate.Client.HalfCloseTimeout); err != nil {
			return EditPreview{}, err
		}
		if err := network.ValidateWSMuxSessionSettings(&candidate); err != nil {
			return EditPreview{}, err
		}
		if hasRoutes {
			if err := candidate.Client.NormalizeEndpoints(); err != nil {
				return EditPreview{}, err
			}
		}
	}

	flatten := func(doc map[string]any) map[string]any {
		out := map[string]any{}
		var walk func(string, map[string]any)
		walk = func(prefix string, values map[string]any) {
			for key, value := range values {
				path := prefix + key
				if nested, ok := value.(map[string]any); ok {
					walk(path+".", nested)
				} else {
					out[path] = value
				}
			}
		}
		walk("", doc)
		return out
	}
	old, next := flatten(oldDoc), flatten(nextDoc)
	keys := map[string]bool{}
	for key := range old {
		keys[key] = true
	}
	for key := range next {
		keys[key] = true
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	out := EditPreview{Revision: ConfigRevision(before), Changes: []ConfigDiff{}}
	for _, key := range ordered {
		if reflect.DeepEqual(old[key], next[key]) {
			continue
		}
		out.Changes = append(out.Changes, ConfigDiff{Field: key, Before: previewValue(key, old[key]), After: previewValue(key, next[key])})
	}
	return out, nil
}

func previewValue(key string, value any) string {
	if value == nil {
		return "Not set"
	}
	// Unknown structured values may contain credentials too. Only scalar lists
	// are displayed; tables and nested records are deliberately summarized.
	key = strings.ToLower(key)
	for _, secret := range []string{"token", "password", "secret", "key", "credential", "proxy", "uuid", "auth", "users"} {
		if strings.Contains(key, secret) {
			return "Hidden value"
		}
	}
	b, err := json.Marshal(value)
	if err != nil {
		return "Changed"
	}
	text := string(b)
	if strings.ContainsAny(text, "{@") || strings.Contains(text, "PRIVATE KEY") {
		return "Hidden value"
	}
	if len(text) > 512 {
		return text[:512] + "…"
	}
	return text
}
