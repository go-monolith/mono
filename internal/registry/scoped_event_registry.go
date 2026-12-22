package registry

import (
	"fmt"

	"github.com/go-monolith/mono/internal/boundary"
	"github.com/go-monolith/mono/internal/eventbus"
	"github.com/go-monolith/mono/pkg/types"
)

// scopedEventRegistry is the EventRegistry a module receives in
// RegisterEventConsumers. The framework subscribes a registered consumer on the
// shared event bus, so the subject of its event definition is checked here as
// the module's scoped bus checks a subscription: a definition whose subject is,
// or matches, another module's service subject would let the module read that
// module's requests, and is a foreign-service-subscription violation.
//
// Every other call passes through.
type scopedEventRegistry struct {
	types.EventRegistry
	rec *boundary.Recorder
}

// NewScopedEventRegistry wraps inner for the module whose recorder is rec. In
// strict mode a registration that violates the module's boundaries fails with
// ErrModuleBoundaryViolation; otherwise it is recorded, warned once, and made.
func NewScopedEventRegistry(inner types.EventRegistry, rec *boundary.Recorder) types.EventRegistry {
	return &scopedEventRegistry{EventRegistry: inner, rec: rec}
}

// check validates the subject a consumer of def listens on.
func (r *scopedEventRegistry) check(def types.BaseEventDefinition) error {
	if err := eventbus.CheckSubscribe(r.rec, def.Subject); err != nil {
		return fmt.Errorf("consumer of event %s.%s.%s: %w", def.ModuleName, def.Name, def.Version, err)
	}
	return nil
}

// RegisterEventConsumer checks the subject and registers the consumer.
func (r *scopedEventRegistry) RegisterEventConsumer(eventDef types.BaseEventDefinition, handler types.EventConsumerHandler, module types.Module, queueGroup ...string) error {
	if err := r.check(eventDef); err != nil {
		return err
	}
	return r.EventRegistry.RegisterEventConsumer(eventDef, handler, module, queueGroup...)
}

// RegisterEventConsumerWithOptions checks the subject and registers the consumer.
func (r *scopedEventRegistry) RegisterEventConsumerWithOptions(eventDef types.BaseEventDefinition, handler types.EventConsumerHandler, module types.Module, opts types.EventConsumerOptions) error {
	if err := r.check(eventDef); err != nil {
		return err
	}
	return r.EventRegistry.RegisterEventConsumerWithOptions(eventDef, handler, module, opts)
}

// RegisterEventStreamConsumer checks the subject and registers the consumer.
func (r *scopedEventRegistry) RegisterEventStreamConsumer(eventDef types.BaseEventDefinition, config types.StreamConsumerConfig, handler types.EventStreamConsumerHandler, module types.Module) error {
	if err := r.check(eventDef); err != nil {
		return err
	}
	return r.EventRegistry.RegisterEventStreamConsumer(eventDef, config, handler, module)
}
