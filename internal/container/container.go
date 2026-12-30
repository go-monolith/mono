// Package container provides service container implementation for managing
// and invoking services (channel-based, request-reply, queue groups, stream consumers).
package container

import (
	"context"
	"fmt"
	"sync"
	"time"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// serviceContainer implements types.ServiceContainer with thread-safe service storage.
type serviceContainer struct {
	mu                         sync.RWMutex
	boundModule                types.Module
	services                   map[string]*types.ServiceEntry
	logger                     types.Logger
	eventBus                   types.EventBus              // For RequestReply, QueueGroup, and StreamConsumer services
	queueGroupOptimisticWindow time.Duration               // Optimistic publish window for queue groups (0 = disabled)
	middlewareChain            types.MiddlewareChainRunner // Middleware chain for service registration interception
	routers                    sync.Map                    // *types.ServiceEntry of a channel service -> *RouterState (ChannelRouterRunning)
	jetStream                  jetStreamAvailability       // Whether services that need JetStream can be registered
	idle                       bool                        // The module does not run in this process (types.ModuleSelection)
}

// jetStreamAvailability records what the framework knows about JetStream on
// the server the container's services run on.
type jetStreamAvailability int

const (
	// jetStreamUnknown is the default: nobody told the container, so
	// registrations are not checked (unit tests, the monotest harness).
	jetStreamUnknown jetStreamAvailability = iota
	jetStreamEnabled
	jetStreamDisabled
)

// JetStreamAvailabilitySetter is implemented by the framework's container and
// event registry. The lifecycle tells each container it creates, and the
// event registry, whether JetStream is enabled, so that registering a service
// or event stream consumer that needs it fails at once instead of at stream
// setup after every module started.
type JetStreamAvailabilitySetter interface {
	// SetJetStreamEnabled records whether JetStream is enabled. While it is
	// not, RegisterStreamConsumerService, RegisterCronService and
	// RegisterEventStreamConsumer fail with errors.ErrJetStreamNotEnabled.
	SetJetStreamEnabled(enabled bool)
}

// NewServiceContainer creates a new ServiceContainer instance.
func NewServiceContainer(logger types.Logger) types.ServiceContainer {
	return &serviceContainer{
		services: make(map[string]*types.ServiceEntry),
		logger:   logger,
	}
}

// SetEventBus sets the EventBus for NATS-based services.
// This must be called before registering RequestReply, QueueGroup, or StreamConsumer services.
func (c *serviceContainer) SetEventBus(bus types.EventBus) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.eventBus = bus
}

// JetStreamHint is how the errors about a missing JetStream say to enable it;
// the event registry uses it too, so the messages cannot drift apart.
const JetStreamHint = "enable it with WithJetStreamStorageDir or a jetstream{} block in the NATS config file"

// CheckJetStreamRequired returns an error wrapping
// errors.ErrJetStreamNotEnabled when m implements
// types.JetStreamRequiredModule, needs JetStream and enabled is false. The
// lifecycle and the monotest harness call it before a module, middleware or
// plugin is started.
func CheckJetStreamRequired(m types.Module, enabled bool) error {
	req, ok := m.(types.JetStreamRequiredModule)
	if enabled || !ok || !req.RequiresJetStream() {
		return nil
	}
	return fmt.Errorf("'%s' requires JetStream; %s: %w", m.Name(), JetStreamHint, monoerrors.ErrJetStreamNotEnabled)
}

// SetJetStreamEnabled records whether JetStream is enabled on the server (see
// JetStreamAvailabilitySetter). A container that is never told does not
// check registrations.
func (c *serviceContainer) SetJetStreamEnabled(enabled bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if enabled {
		c.jetStream = jetStreamEnabled
	} else {
		c.jetStream = jetStreamDisabled
	}
}

// MarkIdle records that the bound module does not run in this process, so that
// a lookup of its channel services fails: nobody reads them here.
func (c *serviceContainer) MarkIdle() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.idle = true
}

// SetQueueGroupOptimisticWindow configures the optimistic publish window for queue group services.
// When window > 0, queue group clients will use fire-and-forget publish after a successful ACK.
// When window = 0 (default), all sends use ACK mode.
func (c *serviceContainer) SetQueueGroupOptimisticWindow(window time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queueGroupOptimisticWindow = window
}

// SetMiddlewareChain sets the middleware chain for service registration interception.
// This must be called before registering any services if middleware is needed.
func (c *serviceContainer) SetMiddlewareChain(chain types.MiddlewareChainRunner) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.middlewareChain = chain
}

// BindModule binds this container to a module.
// Must be called before registering any services.
func (c *serviceContainer) BindModule(module types.Module) error {
	if module == nil {
		return monoerrors.WrapInvalidModule(nil, "module cannot be nil")
	}

	moduleName := module.Name()
	if moduleName == "" {
		return monoerrors.WrapInvalidModule(module, "module name cannot be empty")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.boundModule != nil {
		return fmt.Errorf("container already bound to module '%s'", c.boundModule.Name())
	}

	c.boundModule = module
	c.logger.Debug("ServiceContainer bound to module")

	return nil
}

// Has checks if a service with the given name is registered.
func (c *serviceContainer) Has(name string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	_, exists := c.services[name]
	return exists
}

// Unregister removes a service from the container.
func (c *serviceContainer) Unregister(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, exists := c.services[name]
	if !exists {
		if c.boundModule != nil {
			return monoerrors.WrapServiceNotFound(name, c.boundModule.Name())
		}
		return monoerrors.WrapServiceNotFound(name, "<unbound>")
	}

	// Clean up channel services
	// Note: We don't close channels here because:
	// 1. Closing an already-closed channel panics
	// 2. The registering code owns the channel lifecycle
	// 3. Multiple unregister calls or external closes would cause panics
	// The caller is responsible for closing channels they own
	//
	// Router goroutines are managed by the lifecycle manager and will exit when
	// lm.runtimeCtx is cancelled during framework shutdown.

	delete(c.services, name)

	c.logger.Info("Service unregistered",
		"service", name,
		"type", types.FormatServiceType(entry.Type))

	return nil
}

// Entries returns all registered ServiceEntry pointers.
func (c *serviceContainer) Entries() []*types.ServiceEntry {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entries := make([]*types.ServiceEntry, 0, len(c.services))
	for _, entry := range c.services {
		entries = append(entries, entry)
	}

	return entries
}

// RegisterContract implements types.ContractRegistrar: it records def on the
// entry of the already registered service def.Name. The contract must name the
// module this container is bound to and the type the service was registered
// with; otherwise ErrServiceContractMismatch is returned and nothing is
// recorded. Registering the same contract twice is a no-op.
func (c *serviceContainer) RegisterContract(def types.BaseServiceDefinition) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.boundModule == nil {
		return monoerrors.ErrContainerNotBound
	}
	entry, exists := c.services[def.Name]
	if !exists {
		return &monoerrors.ServiceError{
			ServiceName: def.Name, ModuleName: c.boundModule.Name(), ServiceType: def.Type,
			Err: monoerrors.ErrServiceNotFound,
		}
	}
	if def.ModuleName != entry.ModuleName || def.Type != entry.Type {
		return monoerrors.WrapServiceContractMismatch(def, entry.ModuleName, entry.Type)
	}
	contract := def
	entry.Contract = &contract
	return nil
}

// validateServiceName validates that a service name is kebab-case.
func validateServiceName(name string) error {
	if name == "" {
		return fmt.Errorf("service name cannot be empty")
	}

	// Use the same kebab-case validation as subject validation
	// Service names must be kebab-case (lowercase, numbers, hyphens)
	// Check for leading/trailing hyphens or consecutive hyphens
	if name[0] == '-' || name[len(name)-1] == '-' {
		return fmt.Errorf("service name '%s' must be kebab-case (lowercase, numbers, hyphens)", name)
	}

	prevHyphen := false
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			prevHyphen = false
			continue
		}
		if r == '-' {
			if prevHyphen {
				return fmt.Errorf("service name '%s' must be kebab-case (no consecutive hyphens)", name)
			}
			prevHyphen = true
			continue
		}
		return fmt.Errorf("service name '%s' must be kebab-case (lowercase, numbers, hyphens)", name)
	}

	return nil
}

// computeServiceSubject computes the NATS subject for a service.
// Format: services.<module>.<service>
func (c *serviceContainer) computeServiceSubject(serviceName string) (string, error) {
	if c.boundModule == nil {
		return "", monoerrors.ErrContainerNotBound
	}

	subject := types.ServiceSubject(c.boundModule.Name(), serviceName)

	// Validate the computed subject
	if err := monoerrors.ValidateServiceSubject(subject); err != nil {
		return "", err
	}

	return subject, nil
}

// checkDuplicate checks if a service is already registered.
func (c *serviceContainer) checkDuplicate(name string) error {
	if entry, exists := c.services[name]; exists {
		return monoerrors.WrapServiceAlreadyRegistered(name, entry.ModuleName, entry.Type)
	}
	return nil
}

// registerService is a common helper for registering services.
func (c *serviceContainer) registerService(name string, entry *types.ServiceEntry) error {
	c.mu.Lock()

	// Validate container is bound
	if c.boundModule == nil {
		c.mu.Unlock()
		return monoerrors.ErrContainerNotBound
	}

	// Validate EventBus is available for NATS-based services
	if (entry.Type == types.ServiceTypeRequestReply || entry.Type == types.ServiceTypeQueueGroup || entry.Type == types.ServiceTypeCron) && c.eventBus == nil {
		c.mu.Unlock()
		return fmt.Errorf("EventBus must be set before registering %s services", types.FormatServiceType(entry.Type))
	}

	// Fail fast for services that need JetStream when the server has none:
	// otherwise the registration succeeds and Start fails only at stream
	// setup, after every module started, and only once the JetStream ready
	// timeout ran out (the missing JetStream API answers "no responders",
	// which is retried as a cluster still forming).
	if (entry.Type == types.ServiceTypeStreamConsumer || entry.Type == types.ServiceTypeCron) && c.jetStream == jetStreamDisabled {
		c.mu.Unlock()
		return fmt.Errorf("%s service '%s' of module '%s' requires JetStream; %s: %w",
			types.FormatServiceType(entry.Type), name, c.boundModule.Name(), JetStreamHint, monoerrors.ErrJetStreamNotEnabled)
	}

	// Validate service name
	if err := validateServiceName(name); err != nil {
		c.mu.Unlock()
		return err
	}

	// Check for duplicates
	if err := c.checkDuplicate(name); err != nil {
		c.mu.Unlock()
		return err
	}

	// Set common fields
	entry.Name = name
	entry.ModuleName = c.boundModule.Name()
	entry.Created = time.Now()
	chain := c.middlewareChain
	c.mu.Unlock()

	// Run through middleware chain if available. Middleware is code the
	// framework does not own, so it runs without the container's lock: a
	// hook that asked the container anything (Has, Entries) waited for the
	// lock its own caller held.
	if chain != nil {
		// Build ServiceRegistration from entry
		reg := buildServiceRegistration(entry)

		// Run through middleware chain (may wrap handlers, modify config)
		reg = chain.RunServiceRegistration(context.Background(), reg)

		// Apply modifications back to entry
		applyServiceRegistration(entry, reg)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// The name may have been registered while the middleware ran.
	if err := c.checkDuplicate(name); err != nil {
		return err
	}

	// Store service
	c.services[name] = entry

	c.logger.Info("Service registered",
		"service", name,
		"type", types.FormatServiceType(entry.Type))

	return nil
}

// buildServiceRegistration creates a ServiceRegistration from a ServiceEntry.
func buildServiceRegistration(entry *types.ServiceEntry) types.ServiceRegistration {
	return types.ServiceRegistration{
		Type:                 entry.Type,
		Name:                 entry.Name,
		ModuleName:           entry.ModuleName,
		Subject:              entry.Subject,
		RequestHandler:       entry.RequestHandler,
		Options:              entry.Options,
		QueueHandlers:        entry.QueueHandlers,
		StreamHandler:        entry.StreamConsumerHandler,
		StreamConsumerConfig: entry.StreamConsumerConfig,
		InChannel:            entry.InChannel,
		OutChannel:           entry.OutChannel,
		Metadata:             make(map[string]any),
	}
}

// applyServiceRegistration applies modifications from ServiceRegistration back to ServiceEntry.
func applyServiceRegistration(entry *types.ServiceEntry, reg types.ServiceRegistration) {
	// Apply handler modifications (middleware may have wrapped them)
	entry.RequestHandler = reg.RequestHandler

	// Worker pool options: middleware written before they existed rebuilds
	// the registration (or each QGHP pair) without them, which would silently
	// turn an explicit MaxConcurrency 1 into the pooled default. A zero
	// Options coming back is therefore read as "untouched" and the original
	// is kept; a middleware that wants to change them sets a non-zero value.
	if reg.Options != (types.ServiceOptions{}) {
		entry.Options = reg.Options
	}
	for i := range reg.QueueHandlers {
		if reg.QueueHandlers[i].Options != (types.ServiceOptions{}) || i >= len(entry.QueueHandlers) {
			continue
		}
		if original := entry.QueueHandlers[i]; original.QueueGroup == reg.QueueHandlers[i].QueueGroup {
			reg.QueueHandlers[i].Options = original.Options
		}
	}
	entry.QueueHandlers = reg.QueueHandlers
	entry.StreamConsumerHandler = reg.StreamHandler

	// Apply config modifications
	entry.StreamConsumerConfig = reg.StreamConsumerConfig

	// Apply channel modifications (in case middleware changed them)
	entry.InChannel = reg.InChannel
	entry.OutChannel = reg.OutChannel
}
