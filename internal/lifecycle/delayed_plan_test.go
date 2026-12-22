package lifecycle

import (
	"errors"
	"slices"
	"testing"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

func delayedEntry(name string, delayed bool, stream types.StreamConfig, consumer types.ConsumerConfig) *types.ServiceEntry {
	stream.Name, stream.AllowMsgSchedules = "S", true
	return &types.ServiceEntry{
		Type: types.ServiceTypeStreamConsumer, ModuleName: "m", Name: name,
		StreamConsumerConfig: &types.StreamConsumerConfig{Stream: stream, Consumer: consumer, DelayedPublish: delayed},
	}
}

func TestNewStreamPlan_DelayedPublish(t *testing.T) {
	covering := types.StreamConfig{Subjects: []string{"tasks.>", "tasks.urgent"}}
	plan, err := NewStreamPlan(StreamRegistrations([]*types.ServiceEntry{delayedEntry("a", true, covering, types.ConsumerConfig{})}, nil))
	if err != nil {
		t.Fatal(err)
	}
	if got := plan.Subjects("S", nil); !slices.Equal(got, []string{"tasks.>", "mono.delayed.m.a.*"}) {
		t.Errorf("stream subjects %q", got)
	}
	cfg := plan.FilterConsumer("S", covering.Subjects, types.ConsumerConfig{})
	if cfg.FilterSubject != "tasks.>" || len(cfg.FilterSubjects) != 0 || cfg.Metadata[FilterMetadataKey] != FilterMetadataValue {
		t.Errorf("consumer %+v, want it filtered on tasks.> and marked", cfg)
	}

	one, two := types.StreamConfig{Subjects: []string{"one"}}, types.StreamConfig{Subjects: []string{"two"}}
	interest := types.StreamConfig{Subjects: []string{"two"}, Retention: types.InterestPolicy}
	for name, entries := range map[string][]*types.ServiceEntry{
		"interest retention":               {delayedEntry("a", true, interest, types.ConsumerConfig{})},
		"interest retention from another":  {delayedEntry("a", true, one, types.ConsumerConfig{}), delayedEntry("b", false, interest, types.ConsumerConfig{})},
		"own subjects cover the delayed":   {delayedEntry("a", true, types.StreamConfig{Subjects: []string{">"}}, types.ConsumerConfig{})},
		"another's filter covers them":     {delayedEntry("a", true, one, types.ConsumerConfig{}), delayedEntry("b", false, two, types.ConsumerConfig{FilterSubject: "mono.>"})},
		"another's filter overlaps partly": {delayedEntry("a", true, one, types.ConsumerConfig{}), delayedEntry("b", false, two, types.ConsumerConfig{FilterSubject: "*.delayed.m.a.x"})},
	} {
		if _, err := NewStreamPlan(StreamRegistrations(entries, nil)); !errors.Is(err, monoerrors.ErrInvalidConfiguration) {
			t.Errorf("%s: err = %v, want ErrInvalidConfiguration", name, err)
		}
	}
	if _, err := NewStreamPlan(StreamRegistrations([]*types.ServiceEntry{
		delayedEntry("a", true, one, types.ConsumerConfig{}), delayedEntry("b", true, two, types.ConsumerConfig{}),
	}, nil)); err != nil {
		t.Errorf("two services with delayed messages on one stream: %v", err)
	}
}
