package registry

import (
	"context"
	"errors"
	"testing"

	"github.com/go-monolith/mono/internal/boundary"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

func TestScopedEventRegistry(t *testing.T) {
	handler := func(context.Context, *types.Msg) error { return nil }
	batch := func(context.Context, []*types.Msg) error { return nil }
	module := &mockModule{name: "spy"}
	register := map[string]func(types.EventRegistry, types.BaseEventDefinition) error{
		"RegisterEventConsumer": func(r types.EventRegistry, def types.BaseEventDefinition) error {
			return r.RegisterEventConsumer(def, handler, module)
		},
		"RegisterEventConsumerWithOptions": func(r types.EventRegistry, def types.BaseEventDefinition) error {
			return r.RegisterEventConsumerWithOptions(def, handler, module, types.EventConsumerOptions{})
		},
		"RegisterEventStreamConsumer": func(r types.EventRegistry, def types.BaseEventDefinition) error {
			return r.RegisterEventStreamConsumer(def, types.StreamConsumerConfig{Stream: types.StreamConfig{Name: "S"}}, batch, module)
		},
	}
	// The tested subject as a filter of a consumer of a harmless event.
	filtered := func(consumer types.ConsumerConfig) func(types.EventRegistry, types.BaseEventDefinition) error {
		return func(r types.EventRegistry, def types.BaseEventDefinition) error {
			def.Subject = "events.x.v1.y"
			return r.RegisterEventStreamConsumer(def, types.StreamConsumerConfig{Stream: types.StreamConfig{Name: "S"}, Consumer: consumer}, batch, module)
		}
	}
	register["FilterSubject"] = func(r types.EventRegistry, def types.BaseEventDefinition) error {
		return filtered(types.ConsumerConfig{FilterSubject: def.Subject})(r, def)
	}
	register["FilterSubjects"] = func(r types.EventRegistry, def types.BaseEventDefinition) error {
		return filtered(types.ConsumerConfig{FilterSubjects: []string{"events.x.v1.z", def.Subject}})(r, def)
	}
	tests := []struct {
		subject string
		foreign bool
	}{
		{"events.orders.v1.created", false},
		{"events.>", false},
		{"legacy.orders.created", false},
		{"services.spy.own", false},
		{"services.billing.charge", true},
		{"services.>", true},
		{">", true},
		{"*.billing.charge", true},
	}
	for method, call := range register {
		for _, tt := range tests {
			t.Run(method+" "+tt.subject, func(t *testing.T) {
				def := types.BaseEventDefinition{ModuleName: "x", Name: "Y", Version: "v1", Subject: tt.subject}
				for _, strict := range []bool{true, false} {
					rec := boundary.New("spy", nil, nil, strict, nil)
					inner := NewEventRegistry(&mockLogger{})
					err := call(NewScopedEventRegistry(inner, rec), def)

					rejected := strict && tt.foreign
					if got := errors.Is(err, monoerrors.ErrModuleBoundaryViolation); got != rejected || (err != nil) != rejected {
						t.Errorf("strict %v: error %v, want a violation: %v", strict, err, rejected)
					}
					if got := len(inner.Entries())+len(inner.StreamConsumerEntries()) == 0; got != rejected {
						t.Errorf("strict %v: not registered = %v, want %v", strict, got, rejected)
					}
					violations := rec.Report().Violations
					if recorded := !strict && tt.foreign; (len(violations) == 1) != recorded {
						t.Errorf("strict %v: violations %+v, want one: %v", strict, violations, recorded)
					} else if recorded && violations[0].Kind != types.BoundaryViolationForeignServiceSubscription {
						t.Errorf("kind = %s", violations[0].Kind)
					}
				}
			})
		}
	}
}
