// Package errors provides error types, sentinel errors, and error wrapping utilities
// for the mono-framework. This package can be safely imported by both pkg/mono
// and internal packages without creating import cycles.
package errors

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-monolith/mono/pkg/types"
)

// Sentinel errors for common error cases
var (
	// ErrModuleNotFound is returned when a module is not registered
	ErrModuleNotFound = errors.New("module not found")

	// ErrServiceNotFound is returned when a service is not registered
	ErrServiceNotFound = errors.New("service not found")

	// ErrModuleAlreadyRegistered is returned when attempting to register a duplicate module
	ErrModuleAlreadyRegistered = errors.New("module already registered")

	// ErrServiceAlreadyRegistered is returned when attempting to register a duplicate service
	ErrServiceAlreadyRegistered = errors.New("service already registered")

	// ErrCircularDependency is returned when a circular dependency is detected
	ErrCircularDependency = errors.New("circular dependency detected")

	// ErrMissingDependency is returned when a required dependency is not registered
	ErrMissingDependency = errors.New("missing dependency")

	// ErrChannelServiceSplit is returned by Start when a module selection
	// separates modules that are connected by a channel service, which works
	// only inside one process.
	ErrChannelServiceSplit = errors.New("module selection: modules connected by a channel service must run in the same process")

	// ErrServiceUnavailable is returned when a service is temporarily unavailable
	ErrServiceUnavailable = errors.New("service unavailable")

	// ErrHandlerPanic is returned when a service or event handler panicked. The
	// framework recovers the panic, logs it with its stack trace and keeps the
	// subscription alive; a request-reply caller receives this error instead of
	// a timeout.
	ErrHandlerPanic = errors.New("handler panic")

	// ErrReplyFailed is returned by a request-reply client when the handler
	// ran but its response could not be sent (larger than the server's
	// maximum payload). Unlike ErrServiceOverloaded, the request was handled:
	// a retry runs the handler again.
	ErrReplyFailed = errors.New("the handler ran but its reply could not be sent")

	// ErrServiceOverloaded is returned when the instance that received a request
	// has every worker of the service busy and its pending queue full
	// (see types.ServiceOptions). The request was not handled; the caller may
	// retry, and with several instances the retry usually lands on another one.
	ErrServiceOverloaded = errors.New("service overloaded")

	// ErrMessageSchedulesNotSupported is returned by Start when a cron service
	// or a stream consumer service with DelayedPublish is registered and the
	// (external) NATS server is older than 2.12, which has no message
	// schedules. Such a server ignores the setting, so the job would never run
	// and the message never arrive. Versions 2.12 and 2.13 have them for
	// delayed messages only: they reject the schedule of a cron service, and
	// Start fails with the server's error.
	ErrMessageSchedulesNotSupported = errors.New("the NATS server does not support message schedules: " +
		"cron services need nats-server 2.14 or later, delayed messages 2.12 or later")

	// ErrDelayedPublishNotEnabled is returned by a publish with a delay
	// (helper.WithDelay, helper.WithDeliverAt), or the cancellation of one,
	// when the service was not registered for it.
	ErrDelayedPublishNotEnabled = errors.New("delayed publish is not enabled: register the stream consumer service with StreamConsumerConfig.DelayedPublish")

	// ErrBatchNotEnabled is returned by an atomic batch publish to a stream
	// that does not allow it.
	ErrBatchNotEnabled = errors.New("atomic batch publish is not enabled: register the stream with StreamConfig.AllowAtomicPublish")

	// ErrBatchAcrossStreams is returned by an atomic batch publish whose
	// subjects belong to more than one stream; nothing was sent.
	ErrBatchAcrossStreams = errors.New("the messages of a batch must belong to one stream")

	// ErrBatchTooLarge is returned by an atomic batch publish with more
	// messages than a batch may have; nothing is stored.
	ErrBatchTooLarge = errors.New("too many messages in a batch")

	// ErrBatchIncomplete is returned by an atomic batch publish when the
	// server did not get every message, or has too many batches in progress;
	// nothing is stored and the batch can be published again.
	ErrBatchIncomplete = errors.New("the server did not get the whole batch")

	// ErrBatchDuplicate is returned by an atomic batch publish when the stream
	// holds a message with one of its message IDs, within the duplicate
	// window. This attempt stored nothing. If the same batch was published
	// before, that attempt stored it.
	ErrBatchDuplicate = errors.New("the stream already holds a message with a message ID of the batch")

	// ErrDelayedMessageNotFound is returned when a delayed message to cancel
	// is not waiting: it was delivered, cancelled or never published.
	ErrDelayedMessageNotFound = errors.New("delayed message not found")

	// ErrJetStreamNotEnabled is returned when a service or consumer that
	// needs JetStream (a stream consumer service, cron service or event
	// stream consumer) is registered while the embedded NATS server runs
	// without it. Enable JetStream with WithJetStreamStorageDir, or a
	// jetstream{} block of a NATS config file. It is also returned by Start
	// for a module or plugin implementing types.JetStreamRequiredModule.
	ErrJetStreamNotEnabled = errors.New("JetStream is not enabled")

	// ErrInvalidConfiguration is returned when configuration validation fails
	ErrInvalidConfiguration = errors.New("invalid configuration")

	// ErrModuleStartFailed is returned when a module fails to start
	ErrModuleStartFailed = errors.New("module start failed")

	// ErrModuleStopFailed is returned when a module fails to stop
	ErrModuleStopFailed = errors.New("module stop failed")

	// ErrModulePanic is returned when a module panics during lifecycle operations
	ErrModulePanic = errors.New("module panic")

	// ErrStopAbandoned is returned when the Stop of a module, middleware
	// module or plugin had not returned shortly after its context ended and
	// the framework went on without it, leaving that Stop running. For a
	// module or a plugin the error also wraps ErrModuleStopFailed; for a
	// middleware module it does not, as for any other error of its Stop.
	// Start returns it while such a Stop is still running.
	ErrStopAbandoned = errors.New("stop abandoned")

	// ErrContainerNotBound is returned when ServiceContainer is not bound to a module
	ErrContainerNotBound = errors.New("container not bound to module")

	// ErrPluginNotFound is returned when a plugin alias is not registered
	ErrPluginNotFound = errors.New("plugin not found")

	// ErrPluginAlreadyRegistered is returned when attempting to register a duplicate plugin alias
	ErrPluginAlreadyRegistered = errors.New("plugin already registered")

	// ErrServiceContractMismatch is returned when a service contract
	// (types.BaseServiceDefinition) does not match the service it refers to:
	// the contract names a different module than the container it is
	// registered on, or a different service type than the one registered or
	// consumed. It is reported at registration or at module start, never on
	// the first call.
	ErrServiceContractMismatch = errors.New("service contract mismatch")

	// ErrModuleBoundaryViolation is returned, when strict module boundaries
	// are enabled (WithStrictModuleBoundaries), by an operation that crosses a
	// boundary the module did not declare: registering on or otherwise
	// mutating a dependency's ServiceContainer, publishing to, requesting
	// or subscribing to the service subject of a module that is not a declared
	// dependency, or, for a ServiceConsumerModule, looking up a dependency
	// service that is not in its ConsumeServices() list. Without strict mode the operation goes through and is
	// recorded in the module's ModuleBoundaryReport instead.
	ErrModuleBoundaryViolation = errors.New("module boundary violation")

	// ErrStreamConfigImmutable is returned by Start when the stream of a
	// stream consumer service or of an event stream consumer is configured
	// with a setting that NATS cannot change on an existing stream: another
	// storage type (StreamConfig.Storage), or a retention policy
	// (StreamConfig.Retention) changed to or from WorkQueuePolicy. It is also
	// returned when two event stream consumer registrations name the same
	// stream and disagree on one of these settings. The error names the
	// stream, what registered it and both values, and wraps the server's
	// error when there is one. The framework never deletes the stream to
	// apply the change: that would lose its messages and the position of
	// every consumer.
	ErrStreamConfigImmutable = errors.New("stream configuration cannot be changed in place")

	// ErrWorkQueueConsumerConflict is returned by Start when a stream
	// consumer service or an event stream consumer needs a consumer on a
	// work-queue stream (StreamConfig.Retention WorkQueuePolicy) that
	// another consumer already covers. Such a stream delivers each message
	// to one consumer, so no two consumers may listen on the same subjects.
	// It is returned before anything is created when two registrations of
	// the application collide (two modules consuming one event, for
	// example), and after the server rejected the consumer when one that
	// already exists is in the way, typically the durable of a module or
	// service that was renamed. The error names the stream, the
	// registrations and the consumers, and wraps the server's error when
	// there is one. The framework never deletes the existing consumer
	// itself: another running version of the application may still use it.
	ErrWorkQueueConsumerConflict = errors.New("work-queue stream consumers overlap")

	// ErrStreamSubjectsOverlap is returned by Start when the stream of a
	// stream consumer service, an event stream consumer or a cron service
	// asks for subjects that another stream already listens on: a subject
	// belongs to one stream for as long as that stream exists. This is what
	// renaming a stream (StreamConfig.Name) with the same subjects, or
	// turning a stream consumer service into a cron service of the same name
	// (or the reverse), amounts to. It is also returned before anything is
	// created when two registrations of the application put overlapping
	// subjects on different streams. The error names the streams, what
	// registered them and the subjects, and wraps the server's error when
	// there is one. The framework never moves the subjects or deletes the
	// other stream: that would lose messages.
	ErrStreamSubjectsOverlap = errors.New("stream subjects overlap with another stream")
)

// ModuleError wraps errors with module context.
// It provides module name and operation information for debugging.
type ModuleError struct {
	ModuleName string
	Operation  string
	Err        error
}

// Error implements the error interface.
func (e *ModuleError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("module '%s': %s failed: %v", e.ModuleName, e.Operation, e.Err)
	}
	return fmt.Sprintf("module '%s': %s failed", e.ModuleName, e.Operation)
}

// Unwrap returns the wrapped error.
func (e *ModuleError) Unwrap() error {
	return e.Err
}

// ServiceError wraps errors with service context.
// It provides service name, module name, and service type information.
type ServiceError struct {
	ServiceName string
	ModuleName  string
	ServiceType types.ServiceType
	Err         error
}

// Error implements the error interface.
func (e *ServiceError) Error() string {
	serviceTypeStr := types.FormatServiceType(e.ServiceType)
	if e.Err != nil {
		return fmt.Sprintf("service '%s' (%s) in module '%s': %v", e.ServiceName, serviceTypeStr, e.ModuleName, e.Err)
	}
	return fmt.Sprintf("service '%s' (%s) in module '%s'", e.ServiceName, serviceTypeStr, e.ModuleName)
}

// Unwrap returns the wrapped error.
func (e *ServiceError) Unwrap() error {
	return e.Err
}

// DependencyError wraps errors with dependency chain context.
// It provides module, dependency, and chain information for debugging circular dependencies.
type DependencyError struct {
	Module     string
	Dependency string
	Chain      []string
	Err        error
}

// Error implements the error interface.
func (e *DependencyError) Error() string {
	chainStr := FormatDependencyChain(e.Chain)
	if e.Err != nil && len(e.Chain) > 0 {
		return fmt.Sprintf("module '%s' depends on '%s': %v (chain: %s)", e.Module, e.Dependency, e.Err, chainStr)
	} else if e.Err != nil {
		return fmt.Sprintf("module '%s' depends on '%s': %v", e.Module, e.Dependency, e.Err)
	} else if len(e.Chain) > 0 {
		return fmt.Sprintf("module '%s' depends on '%s' (chain: %s)", e.Module, e.Dependency, chainStr)
	}
	return fmt.Sprintf("module '%s' depends on '%s'", e.Module, e.Dependency)
}

// Unwrap returns the wrapped error.
func (e *DependencyError) Unwrap() error {
	return e.Err
}

// ConfigurationError wraps errors with configuration context.
// It provides option index, option name, and value information for debugging.
type ConfigurationError struct {
	OptionIndex int
	OptionName  string
	Value       any
	Err         error
}

// Error implements the error interface.
func (e *ConfigurationError) Error() string {
	if e.Err != nil && e.Value != nil {
		return fmt.Sprintf("option %d (%s) failed: %v (value: %v)", e.OptionIndex, e.OptionName, e.Err, e.Value)
	} else if e.Err != nil {
		return fmt.Sprintf("option %d (%s) failed: %v", e.OptionIndex, e.OptionName, e.Err)
	}
	return fmt.Sprintf("option %d (%s) failed", e.OptionIndex, e.OptionName)
}

// Unwrap returns the wrapped error.
func (e *ConfigurationError) Unwrap() error {
	return e.Err
}

// TimeoutError wraps errors with timeout context.
// It provides operation and duration information for debugging timeouts.
type TimeoutError struct {
	Operation string
	Duration  time.Duration
	Err       error
}

// Error implements the error interface.
func (e *TimeoutError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("operation '%s' timed out after %s: %v", e.Operation, e.Duration, e.Err)
	}
	return fmt.Sprintf("operation '%s' timed out after %s", e.Operation, e.Duration)
}

// Unwrap returns the wrapped error.
func (e *TimeoutError) Unwrap() error {
	return e.Err
}

// Timeout reports whether this error represents a timeout.
func (e *TimeoutError) Timeout() bool {
	return true
}

// EventStreamError wraps errors with event stream context.
// It provides stream name, subject, and operation information for debugging stream errors.
// This error type is specifically for JetStream operations where messages need to be
// persisted but the stream is not configured or unavailable.
type EventStreamError struct {
	StreamName string
	Subject    string
	Operation  string
	Err        error
}

// Error implements the error interface.
func (e *EventStreamError) Error() string {
	if e.StreamName != "" && e.Subject != "" {
		if e.Err != nil {
			return fmt.Sprintf("event stream error: operation '%s' failed for stream '%s' on subject '%s': %v", e.Operation, e.StreamName, e.Subject, e.Err)
		}
		return fmt.Sprintf("event stream error: operation '%s' failed for stream '%s' on subject '%s'", e.Operation, e.StreamName, e.Subject)
	} else if e.Subject != "" {
		if e.Err != nil {
			return fmt.Sprintf("event stream error: operation '%s' failed on subject '%s': %v", e.Operation, e.Subject, e.Err)
		}
		return fmt.Sprintf("event stream error: operation '%s' failed on subject '%s'", e.Operation, e.Subject)
	}
	if e.Err != nil {
		return fmt.Sprintf("event stream error: operation '%s' failed: %v", e.Operation, e.Err)
	}
	return fmt.Sprintf("event stream error: operation '%s' failed", e.Operation)
}

// Unwrap returns the wrapped error.
func (e *EventStreamError) Unwrap() error {
	return e.Err
}

// RemoteError represents an error returned from a remote service call.
// It wraps errors that were propagated back from RequestReply handlers.
// This error type indicates the error originated from a remote service,
// not from local code or network issues.
type RemoteError struct {
	Message     string
	ServiceName string
	ModuleName  string
	ErrorType   string
}

// Error implements the error interface.
func (e *RemoteError) Error() string {
	if e.ErrorType != "" {
		return fmt.Sprintf("remote service '%s' (%s): %s (%s)", e.ServiceName, e.ModuleName, e.Message, e.ErrorType)
	}
	return fmt.Sprintf("remote service '%s' (%s): %s", e.ServiceName, e.ModuleName, e.Message)
}

// Unwrap returns nil as RemoteError is a terminal error.
// This method exists for consistency with other error types in the package.
func (e *RemoteError) Unwrap() error {
	return nil
}

// Module Error Constructors

// WrapInvalidModule wraps an error indicating an invalid module.
func WrapInvalidModule(module types.Module, reason string) error {
	moduleName := "<nil>"
	if module != nil {
		moduleName = module.Name()
	}
	return &ModuleError{
		ModuleName: moduleName,
		Operation:  "validate",
		Err:        fmt.Errorf("module validation failed: %s", reason),
	}
}

// WrapModuleNotFound wraps ErrModuleNotFound with module context.
func WrapModuleNotFound(moduleName string) error {
	return &ModuleError{
		ModuleName: moduleName,
		Operation:  "lookup",
		Err:        ErrModuleNotFound,
	}
}

// WrapModuleAlreadyRegistered wraps ErrModuleAlreadyRegistered with module context.
func WrapModuleAlreadyRegistered(moduleName string) error {
	return &ModuleError{
		ModuleName: moduleName,
		Operation:  "register",
		Err:        ErrModuleAlreadyRegistered,
	}
}

// WrapModuleStartFailed wraps module start failures with context.
func WrapModuleStartFailed(moduleName string, err error) error {
	return &ModuleError{
		ModuleName: moduleName,
		Operation:  "start",
		Err:        fmt.Errorf("%w: %w", ErrModuleStartFailed, err),
	}
}

// WrapModuleStopFailed wraps module stop failures with context.
func WrapModuleStopFailed(moduleName string, err error) error {
	return &ModuleError{
		ModuleName: moduleName,
		Operation:  "stop",
		Err:        fmt.Errorf("%w: %w", ErrModuleStopFailed, err),
	}
}

// WrapModulePanic wraps panic recovery with module context.
func WrapModulePanic(moduleName, operation string, panicValue any) error {
	return &ModuleError{
		ModuleName: moduleName,
		Operation:  operation,
		Err:        fmt.Errorf("%w: %v", ErrModulePanic, panicValue),
	}
}

// Plugin Error Constructors

// WrapPluginNotFound wraps ErrPluginNotFound with plugin alias context.
func WrapPluginNotFound(alias string) error {
	return &ModuleError{
		ModuleName: alias,
		Operation:  "lookup",
		Err:        ErrPluginNotFound,
	}
}

// WrapPluginAlreadyRegistered wraps ErrPluginAlreadyRegistered with plugin alias context.
func WrapPluginAlreadyRegistered(alias string) error {
	return &ModuleError{
		ModuleName: alias,
		Operation:  "register",
		Err:        ErrPluginAlreadyRegistered,
	}
}

// WrapPluginStartFailed wraps plugin start failures with context.
func WrapPluginStartFailed(alias string, err error) error {
	return &ModuleError{
		ModuleName: alias,
		Operation:  "start",
		Err:        fmt.Errorf("%w: %w", ErrModuleStartFailed, err),
	}
}

// WrapPluginStopFailed wraps plugin stop failures with context.
func WrapPluginStopFailed(alias string, err error) error {
	return &ModuleError{
		ModuleName: alias,
		Operation:  "stop",
		Err:        fmt.Errorf("%w: %w", ErrModuleStopFailed, err),
	}
}

// Service Error Constructors

// WrapServiceError wraps an error with service context.
func WrapServiceError(serviceName, moduleName string, serviceType types.ServiceType, err error) error {
	return &ServiceError{
		ServiceName: serviceName,
		ModuleName:  moduleName,
		ServiceType: serviceType,
		Err:         err,
	}
}

// WrapServiceNotFound wraps ErrServiceNotFound with service context.
func WrapServiceNotFound(serviceName, moduleName string) error {
	return &ServiceError{
		ServiceName: serviceName,
		ModuleName:  moduleName,
		ServiceType: types.ServiceTypeChannel, // ServiceType unknown at this point
		Err:         ErrServiceNotFound,
	}
}

// WrapServiceAlreadyRegistered wraps ErrServiceAlreadyRegistered with service context.
func WrapServiceAlreadyRegistered(serviceName, moduleName string, serviceType types.ServiceType) error {
	return &ServiceError{
		ServiceName: serviceName,
		ModuleName:  moduleName,
		ServiceType: serviceType,
		Err:         ErrServiceAlreadyRegistered,
	}
}

// WrapServiceUnavailable wraps ErrServiceUnavailable with service context and explicit service type.
func WrapServiceUnavailable(serviceName, moduleName string, serviceType types.ServiceType, err error) error {
	return &ServiceError{
		ServiceName: serviceName,
		ModuleName:  moduleName,
		ServiceType: serviceType,
		Err:         fmt.Errorf("%w: %v", ErrServiceUnavailable, err),
	}
}

// WrapServiceOverloaded wraps ErrServiceOverloaded with service context.
// It is returned by request-reply and queue group clients when the handling
// instance rejected the message because its worker pool and pending queue
// were full.
func WrapServiceOverloaded(serviceName, moduleName string, serviceType types.ServiceType) error {
	return &ServiceError{
		ServiceName: serviceName,
		ModuleName:  moduleName,
		ServiceType: serviceType,
		Err:         ErrServiceOverloaded,
	}
}

// WrapReplyFailed wraps ErrReplyFailed with service context and the reason
// the handling instance gave (empty for none). It is returned by
// request-reply clients when the handling instance reported that the handler
// ran but its response could not be sent.
func WrapReplyFailed(serviceName, moduleName string, serviceType types.ServiceType, reason string) error {
	err := ErrReplyFailed
	if reason != "" {
		err = fmt.Errorf("%w: %s", ErrReplyFailed, reason)
	}
	return &ServiceError{
		ServiceName: serviceName,
		ModuleName:  moduleName,
		ServiceType: serviceType,
		Err:         err,
	}
}

// WrapHandlerPanic wraps ErrHandlerPanic with service context. It is returned
// by request-reply clients when the handling instance reported that the
// handler panicked while processing the request.
func WrapHandlerPanic(serviceName, moduleName string, serviceType types.ServiceType) error {
	return &ServiceError{
		ServiceName: serviceName,
		ModuleName:  moduleName,
		ServiceType: serviceType,
		Err:         ErrHandlerPanic,
	}
}

// Remote Error Constructors

// WrapRemoteError creates a new RemoteError from response headers.
// This is used to wrap errors received from remote RequestReply service handlers.
func WrapRemoteError(serviceName, moduleName, message, errorType string) error {
	return &RemoteError{
		Message:     message,
		ServiceName: serviceName,
		ModuleName:  moduleName,
		ErrorType:   errorType,
	}
}

// Dependency Error Constructors

// WrapMissingDependency wraps ErrMissingDependency with dependency context.
func WrapMissingDependency(module, dependency string) error {
	return &DependencyError{
		Module:     module,
		Dependency: dependency,
		Err:        ErrMissingDependency,
	}
}

// WrapCircularDependency wraps ErrCircularDependency with dependency chain context.
func WrapCircularDependency(chain []string) error {
	if len(chain) < 2 {
		return &DependencyError{
			Err: ErrCircularDependency,
		}
	}
	return &DependencyError{
		Module:     chain[len(chain)-1],
		Dependency: chain[0],
		Chain:      chain,
		Err:        ErrCircularDependency,
	}
}

// Configuration Error Constructors

// WrapInvalidConfiguration wraps ErrInvalidConfiguration with configuration context.
func WrapInvalidConfiguration(optionIndex int, optionName string, value any, reason string) error {
	return &ConfigurationError{
		OptionIndex: optionIndex,
		OptionName:  optionName,
		Value:       value,
		Err:         fmt.Errorf("%w: %s", ErrInvalidConfiguration, reason),
	}
}

// Timeout Error Constructors

// WrapTimeout wraps an error and creates a new TimeoutError with the given context.
func WrapTimeout(operation string, duration time.Duration, err error) error {
	return &TimeoutError{
		Operation: operation,
		Duration:  duration,
		Err:       err,
	}
}

// Event Stream Error Constructors

// WrapEventStreamError wraps an error with event stream context.
// Use this when a JetStream operation fails and you have stream/subject information.
func WrapEventStreamError(streamName, subject, operation string, err error) error {
	return &EventStreamError{
		StreamName: streamName,
		Subject:    subject,
		Operation:  operation,
		Err:        err,
	}
}

// WrapEventStreamNotAvailable wraps an error indicating event stream is not available.
// This is typically used when publishing to a subject that has no configured stream,
// meaning messages cannot be persisted. Similar to "no responders" but for streams.
func WrapEventStreamNotAvailable(subject, operation string, err error) error {
	return &EventStreamError{
		Subject:   subject,
		Operation: operation,
		Err:       fmt.Errorf("stream is not available or no stream configured for subject (messages not persisted): %w", err),
	}
}

// Error Checking Utilities

// IsModuleError reports whether err is a ModuleError.
func IsModuleError(err error) bool {
	var moduleErr *ModuleError
	return errors.As(err, &moduleErr)
}

// IsServiceError reports whether err is a ServiceError.
func IsServiceError(err error) bool {
	var serviceErr *ServiceError
	return errors.As(err, &serviceErr)
}

// IsDependencyError reports whether err is a DependencyError.
func IsDependencyError(err error) bool {
	var depErr *DependencyError
	return errors.As(err, &depErr)
}

// IsConfigurationError reports whether err is a ConfigurationError.
func IsConfigurationError(err error) bool {
	var confErr *ConfigurationError
	return errors.As(err, &confErr)
}

// IsTimeoutError reports whether err is a TimeoutError.
func IsTimeoutError(err error) bool {
	var timeoutErr *TimeoutError
	return errors.As(err, &timeoutErr)
}

// IsEventStreamError reports whether err is an EventStreamError.
func IsEventStreamError(err error) bool {
	var streamErr *EventStreamError
	return errors.As(err, &streamErr)
}

// IsRemoteError reports whether err is a RemoteError.
func IsRemoteError(err error) bool {
	var remoteErr *RemoteError
	return errors.As(err, &remoteErr)
}

// Error Extraction Utilities

// GetServiceError extracts ServiceError from err if present.
func GetServiceError(err error) (*ServiceError, bool) {
	var serviceErr *ServiceError
	ok := errors.As(err, &serviceErr)
	return serviceErr, ok
}

// GetConfigurationError extracts ConfigurationError from err if present.
func GetConfigurationError(err error) (*ConfigurationError, bool) {
	var confErr *ConfigurationError
	ok := errors.As(err, &confErr)
	return confErr, ok
}

// GetEventStreamError extracts EventStreamError from err if present.
func GetEventStreamError(err error) (*EventStreamError, bool) {
	var streamErr *EventStreamError
	ok := errors.As(err, &streamErr)
	return streamErr, ok
}

// GetRemoteError extracts RemoteError from err if present.
func GetRemoteError(err error) (*RemoteError, bool) {
	var remoteErr *RemoteError
	ok := errors.As(err, &remoteErr)
	return remoteErr, ok
}

// Error Aggregation Utilities

// AggregateErrors aggregates an array of errors into a single error.
// Returns nil if the array is empty or all errors are nil. errors.Is and
// errors.As find each of the errors through the result.
func AggregateErrors(errs []error) error {
	var nonNilErrs []error
	for _, err := range errs {
		if err != nil {
			nonNilErrs = append(nonNilErrs, err)
		}
	}

	if len(nonNilErrs) == 0 {
		return nil
	}

	if len(nonNilErrs) == 1 {
		return nonNilErrs[0]
	}

	var sb strings.Builder
	sb.WriteString("multiple errors occurred:\n")
	for i, err := range nonNilErrs {
		fmt.Fprintf(&sb, "  [%d] %v\n", i+1, err)
	}
	return &aggregateError{message: strings.TrimRight(sb.String(), "\n"), errs: nonNilErrs}
}

// aggregateError is the error AggregateErrors makes of several.
type aggregateError struct {
	message string
	errs    []error
}

// Error implements the error interface.
func (e *aggregateError) Error() string { return e.message }

// Unwrap returns the aggregated errors.
func (e *aggregateError) Unwrap() []error { return e.errs }

// Formatting Utilities

// FormatDependencyChain formats a dependency chain for display.
func FormatDependencyChain(chain []string) string {
	if len(chain) == 0 {
		return ""
	}
	return strings.Join(chain, " -> ")
}

// FormatFrameworkState formats a MonoFrameworkState for display.
func FormatFrameworkState(state types.MonoFrameworkState) string {
	switch state {
	case types.StateCreated:
		return "Created"
	case types.StateStarting:
		return "Starting"
	case types.StateRunning:
		return "Running"
	case types.StateStopping:
		return "Stopping"
	case types.StateStopped:
		return "Stopped"
	default:
		return fmt.Sprintf("Unknown(%d)", state)
	}
}

// WrapServiceContractMismatch wraps ErrServiceContractMismatch with the contract
// and the service it was compared with. moduleName and serviceType describe the
// actual service; def is the contract that disagrees with it.
func WrapServiceContractMismatch(def types.BaseServiceDefinition, moduleName string, serviceType types.ServiceType) error {
	return &ServiceError{
		ServiceName: def.Name,
		ModuleName:  moduleName,
		ServiceType: serviceType,
		Err: fmt.Errorf("%w: contract declares %s but the service is %s in module '%s'",
			ErrServiceContractMismatch, def.String(), types.FormatServiceType(serviceType), moduleName),
	}
}

// WrapModuleBoundaryViolation wraps ErrModuleBoundaryViolation with the module
// that crossed the boundary, the kind of crossing, the module whose boundary
// was crossed and, for bus operations, the subject.
func WrapModuleBoundaryViolation(module string, kind types.BoundaryViolationKind, dependency, subject string) error {
	err := fmt.Errorf("%w: %s on module '%s'", ErrModuleBoundaryViolation, kind, dependency)
	if subject != "" {
		err = fmt.Errorf("%w (subject %q)", err, subject)
	}
	return &ModuleError{ModuleName: module, Operation: string(kind), Err: err}
}
