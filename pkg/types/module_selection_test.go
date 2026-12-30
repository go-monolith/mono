package types_test

import (
	"context"
	"testing"

	"github.com/go-monolith/mono/pkg/types"
)

type selectionModule struct{ name string }

func (m selectionModule) Name() string                { return m.name }
func (m selectionModule) Start(context.Context) error { return nil }
func (m selectionModule) Stop(context.Context) error  { return nil }

// selectionMiddleware is a middleware module: only the type matters here.
type selectionMiddleware struct{ types.MiddlewareModule }

func (selectionMiddleware) Name() string { return "audit" }

func TestModuleSelection(t *testing.T) {
	tests := []struct {
		name                 string
		sel                  types.ModuleSelection
		enabled, image, user bool
	}{
		{"zero value runs everything", types.ModuleSelection{}, false, true, true},
		{"only", types.ModuleSelection{Only: []string{"image"}}, true, true, false},
		{"except", types.ModuleSelection{Except: []string{"image"}}, true, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.sel.Enabled(); got != tt.enabled {
				t.Errorf("Enabled = %v, want %v", got, tt.enabled)
			}
			for name, want := range map[string]bool{"image": tt.image, "users": tt.user} {
				if got := tt.sel.Selects(name); got != want {
					t.Errorf("Selects(%s) = %v, want %v", name, got, want)
				}
				if got := tt.sel.IsActive(selectionModule{name}); got != want {
					t.Errorf("IsActive(%s) = %v, want %v", name, got, want)
				}
			}
			if !tt.sel.IsActive(selectionMiddleware{}) {
				t.Error("a middleware module must always be active")
			}
		})
	}
}
