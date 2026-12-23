package container

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// RegisterRequestReplyService registers a request-reply service over NATS.
//
// RequestReply services provide synchronous request-response communication using NATS.
// The handler function is called when a request is received, and the response is sent back to the caller.
//
// Parameters:
//   - name: Service name (must be kebab-case)
//   - handler: Function to process requests and return responses
//   - opts: Optional bounds for the worker pool that runs the handler on this
//     instance (types.WithMaxConcurrency, types.WithMaxPending). Without
//     options the framework defaults apply; see types.ServiceOptions.
//
// The service subject is computed as: services.<module>.<service>
//
// Returns an error if an option is negative.
//
// Example:
//
//	handler := func(ctx context.Context, req *types.Msg) ([]byte, error) {
//	    // Process request
//	    return []byte("response"), nil
//	}
//	err := container.RegisterRequestReplyService("check-stock", handler, types.WithMaxConcurrency(32))
func (c *serviceContainer) RegisterRequestReplyService(name string, handler types.RequestReplyHandler, opts ...types.ServiceOption) error {
	// Validate handler
	if handler == nil {
		return fmt.Errorf("handler cannot be nil for service '%s'", name)
	}

	options := types.ApplyServiceOptions(opts...)
	if err := options.Validate(); err != nil {
		return fmt.Errorf("invalid options for service '%s': %w", name, err)
	}

	// Compute subject
	subject, err := c.computeServiceSubject(name)
	if err != nil {
		return err
	}

	entry := &types.ServiceEntry{
		Type:           types.ServiceTypeRequestReply,
		RequestHandler: handler,
		Options:        options,
		Subject:        subject,
		// Use service name as queue group for "at most one" delivery semantics.
		// This ensures only one instance handles each request when multiple instances are running.
		QueueGroup: name,
	}

	return c.registerService(name, entry)
}

// GetRequestReplyService retrieves a request-reply service client.
//
// Returns a client that can be used to make requests to the service.
// Returns ErrServiceNotFound if the service is not registered.
// Returns an error if the service type is not RequestReply.
//
// Example:
//
//	client, err := container.GetRequestReplyService("check-stock")
//	if err != nil {
//	    return err
//	}
//	response, err := client.Call(ctx, []byte("product-123"))
func (c *serviceContainer) GetRequestReplyService(name string) (types.RequestReplyServiceClient, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, exists := c.services[name]
	if !exists {
		if c.boundModule != nil {
			return nil, monoerrors.WrapServiceNotFound(name, c.boundModule.Name())
		}
		return nil, monoerrors.WrapServiceNotFound(name, "<unbound>")
	}

	if entry.Type != types.ServiceTypeRequestReply {
		return nil, monoerrors.WrapServiceError(name, entry.ModuleName, entry.Type,
			fmt.Errorf("service is not a RequestReply service (type: %s)", types.FormatServiceType(entry.Type)))
	}

	// Validate EventBus is available
	if c.eventBus == nil {
		return nil, monoerrors.WrapServiceError(name, entry.ModuleName, entry.Type,
			fmt.Errorf("EventBus not available (required for RequestReply services)"))
	}

	return &requestReplyClient{
		subject:         entry.Subject,
		eventBus:        c.eventBus,
		timeout:         30 * time.Second, // Default timeout
		middlewareChain: c.middlewareChain,
		serviceName:     name,
		moduleName:      entry.ModuleName,
	}, nil
}

// requestReplyClient implements types.RequestReplyServiceClient
type requestReplyClient struct {
	subject         string
	eventBus        types.EventBus
	timeout         time.Duration
	middlewareChain types.MiddlewareChainRunner
	serviceName     string
	moduleName      string
}

// WaitedSince returns how long a call that ran into its deadline waited,
// for its timeout error. The client's default timeout was reported instead,
// so a call under a 2s context "timed out after 30s".
func WaitedSince(started time.Time) time.Duration {
	return time.Since(started).Round(time.Millisecond)
}

// ensureContextDeadline ensures the context has a deadline, applying the default timeout if needed.
// Returns an error if the deadline is already expired.
func (c *requestReplyClient) ensureContextDeadline(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if deadline, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel := context.WithTimeout(ctx, c.timeout)
		return ctx, cancel, nil
	} else {
		if time.Until(deadline) <= 0 {
			return ctx, nil, monoerrors.WrapTimeout("request-reply", 0, context.DeadlineExceeded)
		}
		return ctx, nil, nil
	}
}

// setDeadlineHeaders copies the context deadline into the Mono-Deadline
// (absolute Unix milliseconds) and Mono-Timeout (remaining milliseconds)
// headers, so the handling instance can run the handler under the caller's
// deadline and skip the request if it has already passed. It runs before the
// outgoing middleware chain, which may read or overwrite the headers; a
// middleware that removes Mono-Deadline and Mono-Timeout opts the request out
// of server-side expiry.
func setDeadlineHeaders(ctx context.Context, msg *types.Msg) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return
	}
	if msg.Header == nil {
		msg.Header = make(types.Header)
	}
	remaining := max(time.Until(deadline).Milliseconds(), 0)

	// Both numbers share one string and both header values one array, which
	// saves two allocations on every call. The values are capped to their one
	// element, so appending to one (Header.Add style) cannot reach the other.
	var buf [40]byte // two int64 in decimal, sign included
	digits := strconv.AppendInt(buf[:0], deadline.UnixMilli(), 10)
	split := len(digits)
	text := string(strconv.AppendInt(digits, remaining, 10))
	values := []string{text[:split], text[split:]}
	msg.Header[types.HeaderDeadline] = values[0:1:1]
	msg.Header[types.HeaderTimeout] = values[1:2:2]
}

// cloneHeader returns a copy of h with its own map and value slices, never
// nil, so neither the headers the client adds nor middleware edits leak into
// the caller's message.
func cloneHeader(h types.Header) types.Header {
	out := make(types.Header, len(h)+2)
	for k, v := range h {
		out[k] = append([]string(nil), v...)
	}
	return out
}

// runMiddleware runs the message through the middleware chain, allowing header injection.
// Returns the potentially modified message.
func (c *requestReplyClient) runMiddleware(ctx context.Context, msg *types.Msg) *types.Msg {
	if c.middlewareChain == nil {
		return msg
	}

	octx := types.OutgoingMessageContext{
		ServiceType: types.ServiceTypeRequestReply,
		ServiceName: c.serviceName,
		ModuleName:  c.moduleName,
		Subject:     c.subject,
		Msg:         msg,
		Ctx:         ctx,
		Metadata:    make(map[string]any),
	}
	octx = c.middlewareChain.RunOutgoingMessage(octx)
	return octx.Msg
}

// Call sends a request payload and waits for a response.
//
// The context can be used to enforce timeouts or cancellation.
// If the context has no deadline, the client's default timeout is applied.
//
// Example:
//
//	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
//	defer cancel()
//	response, err := client.Call(ctx, []byte("request data"))
func (c *requestReplyClient) Call(ctx context.Context, data []byte) (*types.Msg, error) {
	started := time.Now()
	ctx, cancel, err := c.ensureContextDeadline(ctx)
	if err != nil {
		return nil, err
	}
	if cancel != nil {
		defer cancel()
	}

	// Build message to send
	msg := &types.Msg{
		Subject: c.subject,
		Data:    data,
		Header:  make(types.Header),
	}

	// Propagate the caller's deadline, then run through middleware chain to
	// allow header injection
	setDeadlineHeaders(ctx, msg)
	msg = c.runMiddleware(ctx, msg)

	// Make request using EventBus with context and headers
	response, err := c.eventBus.RequestMsgWithContext(ctx, msg)
	if err != nil {
		// Wrap context deadline exceeded errors with timeout error
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, monoerrors.WrapTimeout("request-reply", WaitedSince(started), err)
		}
		return nil, err
	}

	// Check for error response from handler
	if err := c.checkForErrorResponse(response); err != nil {
		return nil, err
	}

	return response, nil
}

// CallMsg sends a raw request message and waits for a response.
//
// This allows sending messages with custom headers and metadata.
// Note: The input message's Subject field is ignored; the client always
// uses the service's registered subject. The input message is not modified.
// If the context has no deadline, the client's default timeout is applied.
//
// Example:
//
//	msg := &types.Msg{
//	    Data: []byte("product-123"),
//	    Header: map[string][]string{"User-ID": {"user-456"}},
//	}
//	response, err := client.CallMsg(ctx, msg)
func (c *requestReplyClient) CallMsg(ctx context.Context, msg *types.Msg) (*types.Msg, error) {
	started := time.Now()
	ctx, cancel, err := c.ensureContextDeadline(ctx)
	if err != nil {
		return nil, err
	}
	if cancel != nil {
		defer cancel()
	}

	// Build full message with service subject and a copy of the input headers
	// (the deadline headers are added to the copy, not to the caller's map)
	fullMsg := &types.Msg{
		Subject: c.subject, // Always use service subject
		Data:    msg.Data,
		Header:  cloneHeader(msg.Header),
	}

	// Propagate the caller's deadline, then run through middleware chain to
	// allow header injection
	setDeadlineHeaders(ctx, fullMsg)
	fullMsg = c.runMiddleware(ctx, fullMsg)

	// Make request using EventBus with context and headers
	response, err := c.eventBus.RequestMsgWithContext(ctx, fullMsg)
	if err != nil {
		// Wrap context deadline exceeded errors with timeout error
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, monoerrors.WrapTimeout("request-reply", WaitedSince(started), err)
		}
		return nil, err
	}

	// Check for error response from handler
	if err := c.checkForErrorResponse(response); err != nil {
		return nil, err
	}

	return response, nil
}

// checkForErrorResponse examines the response message for error headers
// and returns a RemoteError if found. Returns nil if the response does not
// indicate an error. This enables automatic error propagation from
// RequestReply service handlers back to the client.
func (c *requestReplyClient) checkForErrorResponse(response *types.Msg) error {
	if response.Header == nil {
		return nil
	}

	errorValues := response.Header[types.HeaderError]
	if len(errorValues) == 0 || errorValues[0] != "true" {
		return nil
	}

	// Extract error details from headers
	message := "unknown error"
	if msgValues := response.Header[types.HeaderErrorMessage]; len(msgValues) > 0 {
		message = msgValues[0]
	}

	errorType := ""
	if typeValues := response.Header[types.HeaderErrorType]; len(typeValues) > 0 {
		errorType = typeValues[0]
	}

	if err := frameworkErrorResponse(c.serviceName, c.moduleName, types.ServiceTypeRequestReply, errorType, message); err != nil {
		return err
	}

	return monoerrors.WrapRemoteError(c.serviceName, c.moduleName, message, errorType)
}

// frameworkErrorResponse maps the error types the framework itself puts in an
// error response (overloaded, shutting down, a recovered handler panic, a
// response that could not be sent) to
// their sentinel errors. It returns nil for any other error type, which then
// becomes a RemoteError carrying the handler's own message. message is the
// Mono-Error-Message of the response; the reply-failed error keeps it, as it
// says why the response could not be sent.
func frameworkErrorResponse(serviceName, moduleName string, serviceType types.ServiceType, errorType, message string) error {
	switch errorType {
	case types.ErrorTypeOverloaded:
		return monoerrors.WrapServiceOverloaded(serviceName, moduleName, serviceType)
	case types.ErrorTypeShuttingDown:
		return monoerrors.WrapServiceUnavailable(serviceName, moduleName, serviceType,
			fmt.Errorf("the handling instance is shutting down"))
	case types.ErrorTypeHandlerPanic:
		return monoerrors.WrapHandlerPanic(serviceName, moduleName, serviceType)
	case types.ErrorTypeReplyFailed:
		return monoerrors.WrapReplyFailed(serviceName, moduleName, serviceType, message)
	default:
		return nil
	}
}
