package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-monolith/mono/internal/eventbus"
	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

// ModuleSelector is the optional capability of the lifecycle manager to run
// only some of the registered modules (see types.ModuleSelection).
type ModuleSelector interface {
	SetModuleSelection(sel types.ModuleSelection)
}

// SetModuleSelection chooses the modules this process runs. Must be called
// before Start.
func (lm *lifecycleManager) SetModuleSelection(sel types.ModuleSelection) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.selection = sel
}

// isIdle reports whether name is a registered module this process does not run.
// Plugins and unknown names are never idle.
func (lm *lifecycleManager) isIdle(name string) bool {
	if !lm.selection.Enabled() {
		return false
	}
	module, err := lm.registry.Get(name)
	return err == nil && !lm.selection.IsActive(module)
}

// checkSelection validates the names of the selection against the registry.
func (lm *lifecycleManager) checkSelection() error {
	sel := lm.selection
	if !sel.Enabled() {
		return nil
	}
	if len(sel.Only) > 0 && len(sel.Except) > 0 {
		return fmt.Errorf("%w: a module selection names either the modules to run or the ones to leave out, not both", monoerrors.ErrInvalidConfiguration)
	}
	known := lm.registry.List()
	var unknown []string
	for _, name := range append(slices.Clone(sel.Only), sel.Except...) {
		if !slices.Contains(known, name) {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) > 0 {
		return fmt.Errorf("%w: the module selection names modules that are not registered: %s (registered: %s)",
			monoerrors.ErrInvalidConfiguration, strings.Join(unknown, ", "), strings.Join(known, ", "))
	}
	for _, name := range sel.Except {
		if !lm.isIdle(name) {
			return fmt.Errorf("%w: the module selection leaves out %s, a middleware module, which always runs", monoerrors.ErrInvalidConfiguration, name)
		}
	}
	return nil
}

// guarded runs step for a module and returns a panic of it as an error, and
// forgets the module's boundaries when it fails, as startModule does.
func (lm *lifecycleManager) guarded(name, what string, step func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = monoerrors.WrapModulePanic(name, what, r)
			lm.logger.Error("Module panic during "+what, "module", name, "panic", r, "stack", string(debug.Stack()))
		}
		if err != nil {
			lm.forgetBoundaries(name)
		}
	}()
	return step()
}

// startSelected is step 4 of Start with a module selection. Every module is
// prepared first (container, plugins, dependencies, event bus, services, event
// consumers), so that the services of an idle module can be called and the
// streams are planned from every registration. The channel service rule is
// checked next, before any module's Start runs. Then the active ones start.
func (lm *lifecycleManager) startSelected(ctx context.Context, ordered []types.Module, started *[]string) error {
	var active, idle []string
	for _, module := range ordered {
		if _, ok := module.(types.MiddlewareModule); ok {
			continue
		}
		name := module.Name()
		if lm.selection.IsActive(module) {
			active = append(active, name)
		} else {
			idle = append(idle, name)
		}
	}
	if len(active) == 0 {
		return fmt.Errorf("%w: the module selection leaves no module to run", monoerrors.ErrInvalidConfiguration)
	}
	lm.logger.Info("Module selection", "active", strings.Join(active, ","), "idle", strings.Join(idle, ","))

	for _, module := range ordered {
		if _, ok := module.(types.MiddlewareModule); ok {
			continue
		}
		idle := !lm.selection.IsActive(module)
		if err := lm.guarded(module.Name(), "prepare", func() error { return lm.prepareModule(module, idle) }); err != nil {
			return err
		}
	}
	if err := lm.checkChannelServices(ordered); err != nil {
		return err
	}
	// A channel service of an idle module has nobody reading it: a later
	// lookup (by the host program) fails instead of blocking for good.
	for _, name := range idle {
		if c, ok := lm.containers[name].(interface{ MarkIdle() }); ok {
			c.MarkIdle()
		}
		lm.forgetRecorder(name)
	}
	for _, module := range ordered {
		if _, ok := module.(types.MiddlewareModule); ok || !lm.selection.IsActive(module) {
			continue
		}
		begun := time.Now()
		if err := lm.guarded(module.Name(), "start", func() error { return lm.runModuleStart(ctx, module, begun) }); err != nil {
			return err
		}
		*started = append(*started, module.Name())
		if err := lm.notifyModuleStarted(ctx, module.Name(), time.Since(begun)); err != nil {
			return err
		}
	}
	return nil
}

// forgetRecorder drops the boundary recorder of an idle module, which is not
// reported on; its scoped bus stays.
func (lm *lifecycleManager) forgetRecorder(name string) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	delete(lm.boundaries, name)
}

// checkChannelServices enforces that modules connected by channel services run
// in the same process. Two modules are connected when one declares the other in
// Dependencies() and the other registers a channel service. That covers both
// directions with one test: the provider idle and the consumer active, and the
// reverse. The lookup itself is not needed for it, because a module may make it
// only in Start, which never runs for an idle one, and may ignore its error.
//
// It is therefore strict: a module that depends on a provider for its other
// services alone is held to the rule too. What a lookup observed so far only
// changes the wording.
func (lm *lifecycleManager) checkChannelServices(ordered []types.Module) error {
	parent := make(map[string]string)
	var find func(string) string
	find = func(n string) string {
		if p, ok := parent[n]; ok && p != n {
			parent[n] = find(p)
			return parent[n]
		}
		return n
	}
	modules := make(map[string]types.Module, len(ordered))
	for _, m := range ordered {
		modules[m.Name()] = m
	}
	type link struct{ consumer, text string }
	var links []link
	for _, consumer := range ordered {
		dependent, ok := consumer.(types.DependentModule)
		if !ok {
			continue
		}
		used := make(map[string]bool)
		lm.mu.RLock()
		rec := lm.boundaries[consumer.Name()]
		lm.mu.RUnlock()
		if rec != nil {
			for _, use := range rec.Report().Observed {
				used[use.Module+"/"+use.Service] = true
			}
		}
		for _, dep := range dependent.Dependencies() {
			provider := modules[dep]
			if provider == nil {
				continue
			}
			// Middleware runs in every process, so its channels always do.
			if _, ok := provider.(types.MiddlewareModule); ok {
				continue
			}
			for _, entry := range lm.containers[dep].Entries() {
				if entry.Type != types.ServiceTypeChannel {
					continue
				}
				parent[find(consumer.Name())] = find(dep)
				verb := "depends on " + dep + ", which offers the channel service"
				if used[dep+"/"+entry.Name] {
					verb = "uses the channel service"
				}
				links = append(links, link{consumer.Name(), fmt.Sprintf("%s %s %s/%s", consumer.Name(), verb, dep, entry.Name)})
			}
		}
	}

	groups := make(map[string][]string)
	for name := range modules {
		root := find(name)
		groups[root] = append(groups[root], name)
	}
	var problems []string
	for root, names := range groups {
		sort.Strings(names)
		var active, idle []string
		for _, n := range names {
			if lm.selection.IsActive(modules[n]) {
				active = append(active, n)
			} else {
				idle = append(idle, n)
			}
		}
		if len(active) == 0 || len(idle) == 0 {
			continue
		}
		var why []string
		for _, l := range links {
			if find(l.consumer) == root {
				why = append(why, l.text)
			}
		}
		problems = append(problems, fmt.Sprintf("%s selected without %s (%s)",
			strings.Join(active, ", "), strings.Join(idle, ", "), strings.Join(why, "; ")))
	}
	if len(problems) == 0 {
		return nil
	}
	sort.Strings(problems)
	return fmt.Errorf("%w: %s; select all of them or none", monoerrors.ErrChannelServiceSplit, strings.Join(problems, " | "))
}

// withoutIdleStreams returns durables with every entry on a stream that also
// has an idle consumer marked as migrated, so that the stream is left alone.
func (lm *lifecycleManager) withoutIdleStreams(entries []types.EventStreamConsumerEntry, durables []eventStreamDurable) []eventStreamDurable {
	if !lm.selection.Enabled() {
		return durables
	}
	withIdle := make(map[string]bool)
	for _, e := range entries {
		if e.Module != nil && lm.isIdle(e.Module.Name()) {
			withIdle[e.Config.Stream.Name] = true
		}
	}
	out := slices.Clone(durables)
	for i, e := range entries {
		if withIdle[e.Config.Stream.Name] {
			out[i].migrated = true
		}
	}
	return out
}

// sharedStreamConfig returns the configuration a stream is written with. Within
// one process the registration set up last wins. With a selection each process
// sets up only some of the registrations, so the winner is taken from the plan,
// which is the same everywhere; otherwise the settings would follow whichever
// process started last.
func (lm *lifecycleManager) sharedStreamConfig(own types.StreamConfig) types.StreamConfig {
	planned := lm.streamPlan.Stream(own.Name)
	if !lm.selection.Enabled() || planned == nil || len(planned.Registrations) < 2 {
		return own
	}
	return planned.Registrations[len(planned.Registrations)-1].Stream
}

const (
	// idleStreamTimeout bounds restoreIdleStreams: a start does not depend on
	// it.
	idleStreamTimeout = 15 * time.Second

	// idleStreamAttempt bounds one attempt on one stream. It is short, since a
	// request sent while the routes of a restarted server come up can get lost.
	idleStreamAttempt = 2 * time.Second
)

// StreamSubjectSetter is the part of JetStream that changes the subjects of an
// existing stream and nothing else.
type StreamSubjectSetter interface {
	SetStreamSubjects(ctx context.Context, stream string, subjects []string) error
}

var _ StreamSubjectSetter = (*eventbus.NatsJetStream)(nil)

// idleStreams returns the names of the streams that this process does not
// write, because every registration on them belongs to an idle module.
func (lm *lifecycleManager) idleStreams(services []*types.ServiceEntry, events []types.EventStreamConsumerEntry) []string {
	if !lm.selection.Enabled() {
		return nil
	}
	idle := make(map[string]bool)
	add := func(stream string, isIdle bool) {
		before, seen := idle[stream]
		idle[stream] = isIdle && (before || !seen)
	}
	for _, e := range services {
		if e.Type == types.ServiceTypeStreamConsumer && e.StreamConsumerConfig != nil {
			add(e.StreamConsumerConfig.Stream.Name, lm.isIdle(e.ModuleName))
		}
	}
	for _, e := range events {
		add(e.Config.Stream.Name, e.Module != nil && lm.isIdle(e.Module.Name()))
	}
	var names []string
	for name, isIdle := range idle {
		if isIdle {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// restoreIdleStreams gives the streams that only idle modules consume the
// subjects back that they lack.
//
// While two versions of the application run, a process of the earlier one that
// starts late writes such a stream without the subjects the later one added.
// The processes that run the consumers have started by then and do not write it
// again, so without this step the publishers of the new subjects would fail
// until one of them restarts.
//
// Only the subjects are changed, and only once every consumer of the plan
// exists with its filter: on a stream without them the new messages would reach
// a consumer of the earlier version, or none. A stream that does not exist is
// left to the process that runs its consumers. Failures are warned about, not
// returned.
func (lm *lifecycleManager) restoreIdleStreams(ctx context.Context, services []*types.ServiceEntry, events []types.EventStreamConsumerEntry) {
	names := lm.idleStreams(services, events)
	if len(names) == 0 {
		return
	}
	es, err := lm.eventBus.EventStream()
	if err != nil {
		return // without JetStream there is no stream to restore
	}
	ctx, cancel := context.WithTimeout(ctx, idleStreamTimeout)
	defer cancel()
	for _, name := range names {
		if err := lm.retryJetStream(ctx, "check stream "+name+" of idle modules", func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, idleStreamAttempt)
			defer cancel()
			return lm.restoreStreamSubjects(ctx, es, name)
		}); err != nil {
			lm.logger.Warn("Cannot check that a stream of idle modules stores all their subjects", "stream", name, "error", err)
		}
	}
}

// restoreStreamSubjects is restoreIdleStreams for one stream.
func (lm *lifecycleManager) restoreStreamSubjects(ctx context.Context, es types.EventStream, name string) error {
	setter, ok := es.(StreamSubjectSetter)
	planned := lm.streamPlan.Stream(name)
	if !ok || planned == nil {
		return nil
	}
	stream, err := es.Stream(ctx, name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to look up stream %s: %w", name, err)
	}
	if stream == nil || stream.CachedInfo() == nil {
		return nil
	}
	existing := stream.CachedInfo().Config.Subjects
	var missing []string
	for _, subject := range planned.Subjects {
		if !slices.ContainsFunc(existing, func(s string) bool { return SubjectCovers(s, subject) }) {
			missing = append(missing, subject)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	for _, reg := range planned.Registrations {
		consumer, err := stream.Consumer(ctx, reg.Consumer)
		if err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
			return fmt.Errorf("failed to look up consumer %s on stream %s: %w", reg.Consumer, name, err)
		}
		if err != nil || !hasFilters(consumer, lm.streamPlan.EffectiveFilters(reg)) {
			lm.logger.Warn("A stream does not store all subjects of this version yet: publishing to them fails until a process of this version that runs the consumers has started",
				"stream", name, "missing_subjects", missing, "waiting_for", reg.Owner)
			return nil
		}
	}
	if err := setter.SetStreamSubjects(ctx, name, MinimiseSubjects(append(slices.Clone(existing), missing...))); err != nil {
		return err
	}
	lm.logger.Warn("Restored subjects of a stream that a process of another version had removed", "stream", name, "subjects", missing)
	return nil
}

// hasFilters reports whether consumer has the filters want. Without want any
// consumer does: its stream is not shared, so every message is its own.
func hasFilters(consumer jetstream.Consumer, want []string) bool {
	if len(want) == 0 {
		return true
	}
	info := consumer.CachedInfo()
	return info != nil && slices.Equal(sortedSubjects(consumerFilters(info.Config)), sortedSubjects(want))
}
