package types

import "slices"

// ModuleSelection chooses which registered modules this process runs. It is
// applied at runtime, when the application starts, not when it is built, and
// does not change while the application runs. Every module stays registered in
// every process; the ones not selected are idle: their services and events are
// known here, but they are not started and handle no message. A call to a service of an idle module goes over NATS to
// the process that runs it.
//
// Only and Except are mutually exclusive. The zero value selects every module.
// Middleware modules and plugins always run and are not affected.
type ModuleSelection struct {
	// Only lists the modules to run; all others are idle.
	Only []string
	// Except lists the modules not to run; all others are active.
	Except []string
}

// Enabled reports whether a selection is set.
func (s ModuleSelection) Enabled() bool { return len(s.Only) > 0 || len(s.Except) > 0 }

// Selects reports whether the module called name is to run in this process.
func (s ModuleSelection) Selects(name string) bool {
	if len(s.Only) > 0 {
		return slices.Contains(s.Only, name)
	}
	return !slices.Contains(s.Except, name)
}

// IsActive reports whether module runs in this process: it is selected, or a
// middleware module.
func (s ModuleSelection) IsActive(module Module) bool {
	if !s.Enabled() {
		return true
	}
	if _, ok := module.(MiddlewareModule); ok {
		return true
	}
	return s.Selects(module.Name())
}
