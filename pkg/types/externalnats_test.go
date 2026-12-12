package types

import (
	"strings"
	"testing"
)

func TestExternalNATSConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     *ExternalNATSConfig
		wantErr string
	}{
		{"nil", nil, "cannot be nil"},
		{"no URL", &ExternalNATSConfig{}, "at least one server URL"},
		{"tls URL", &ExternalNATSConfig{URLs: []string{"tls://nats:4222"}}, ""},
		{"nats URL without port", &ExternalNATSConfig{URLs: []string{"nats://nats"}}, ""},
		{"cluster", &ExternalNATSConfig{URLs: []string{"tls://a:4222", "tls://b:4222"}, CredsFile: "/c"}, ""},
		{"http scheme", &ExternalNATSConfig{URLs: []string{"http://nats:4222"}}, "nats:// or tls://"},
		{"no host", &ExternalNATSConfig{URLs: []string{"tls://:4222"}}, "has no host"},
		{"bad URL", &ExternalNATSConfig{URLs: []string{"tls://nats:4222", "tls://a b:%zz"}}, "index 1"},
		{"creds and user", &ExternalNATSConfig{URLs: []string{"tls://n"}, CredsFile: "/c", Username: "u"}, "not both"},
		{"password without user", &ExternalNATSConfig{URLs: []string{"tls://n"}, Password: "p"}, "needs a username"},
		{"user info and creds", &ExternalNATSConfig{URLs: []string{"tls://u:p@n"}, CredsFile: "/c"}, "user info"},
		{"user info alone", &ExternalNATSConfig{URLs: []string{"tls://u:p@n"}}, ""},
		{"cert without key", &ExternalNATSConfig{URLs: []string{"tls://n"}, CertFile: "/c"}, "both a client certificate"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
			}
			if strings.Contains(err.Error(), "u:p@") {
				t.Fatalf("error shows credentials: %v", err)
			}
		})
	}
}

func TestExternalNATSConfig_TLSEnabledAndClone(t *testing.T) {
	for _, tt := range []struct {
		cfg  *ExternalNATSConfig
		want bool
	}{
		{nil, false},
		{&ExternalNATSConfig{URLs: []string{"nats://n"}}, false},
		{&ExternalNATSConfig{URLs: []string{"nats://n", "tls://m"}}, true},
		{&ExternalNATSConfig{URLs: []string{"nats://n"}, RequireTLS: true}, true},
		{&ExternalNATSConfig{URLs: []string{"nats://n"}, CAFile: "/ca"}, true},
		{&ExternalNATSConfig{URLs: []string{"nats://n"}, CertFile: "/c", KeyFile: "/k"}, true},
	} {
		if got := tt.cfg.TLSEnabled(); got != tt.want {
			t.Errorf("TLSEnabled(%+v) = %v, want %v", tt.cfg, got, tt.want)
		}
	}
	var nilCfg *ExternalNATSConfig
	if nilCfg.Clone() != nil {
		t.Error("Clone of nil is not nil")
	}
	orig := &ExternalNATSConfig{URLs: []string{"tls://a"}, CredsFile: "/c"}
	cp := orig.Clone()
	cp.URLs[0] = "tls://b"
	if orig.URLs[0] != "tls://a" || cp.CredsFile != "/c" {
		t.Errorf("Clone shares the URLs: %+v %+v", orig, cp)
	}
}
