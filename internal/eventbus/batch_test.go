package eventbus

import (
	"errors"
	"strconv"
	"testing"

	"github.com/nats-io/nats.go"

	monoerrors "github.com/go-monolith/mono/pkg/errors"
	"github.com/go-monolith/mono/pkg/types"
)

func TestBatchMessages(t *testing.T) {
	msgs := []*types.Msg{
		{Subject: "a", Data: []byte("1"), Header: types.Header{"Nats-Msg-Id": {"x"}, "Trace": {"t"}}},
		{Subject: "b", Data: []byte("2")},
	}
	batch, err := BatchMessages(msgs, "id-1", 1024)
	if err != nil {
		t.Fatal(err)
	}
	for i, msg := range batch {
		commit := ""
		if i == len(batch)-1 {
			commit = "1"
		}
		if msg.Subject != msgs[i].Subject || string(msg.Data) != string(msgs[i].Data) || msg.Header.Get("Nats-Batch-Id") != "id-1" ||
			msg.Header.Get("Nats-Batch-Sequence") != strconv.Itoa(i+1) || msg.Header.Get("Nats-Batch-Commit") != commit {
			t.Errorf("message %d = %+v", i+1, msg)
		}
	}
	if batch[0].Header.Get("Trace") != "t" || len(msgs[0].Header) != 2 || msgs[1].Header != nil {
		t.Errorf("headers lost, or the caller's modified: %v, %v", batch[0].Header, msgs[0].Header)
	}

	tooMany := make([]*types.Msg, types.MaxBatchMessages+1)
	for i := range tooMany {
		tooMany[i] = &types.Msg{Subject: "a"}
	}
	if _, err := BatchMessages(tooMany[1:], "id", 1024); err != nil {
		t.Errorf("a batch of the largest size: %v", err)
	}
	for name, tc := range map[string]struct {
		msgs []*types.Msg
		want error
	}{
		"empty":                 {nil, monoerrors.ErrInvalidConfiguration},
		"too many":              {tooMany, monoerrors.ErrBatchTooLarge},
		"nil message":           {[]*types.Msg{nil}, monoerrors.ErrInvalidConfiguration},
		"no subject":            {[]*types.Msg{{}}, monoerrors.ErrInvalidConfiguration},
		"batch header":          {[]*types.Msg{{Subject: "a", Header: types.Header{"nats-batch-commit": {"1"}}}}, monoerrors.ErrInvalidConfiguration},
		"same message ID twice": {[]*types.Msg{msgs[0], msgs[1], msgs[0]}, monoerrors.ErrInvalidConfiguration},
		"payload too large":     {[]*types.Msg{msgs[0], {Subject: "a", Data: make([]byte, 1000)}}, nats.ErrMaxPayload},
	} {
		if _, err := BatchMessages(tc.msgs, "id", 1024); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", name, err, tc.want)
		}
	}
}
