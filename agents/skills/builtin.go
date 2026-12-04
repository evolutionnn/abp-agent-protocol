package skills

import (
	"context"
	"time"
)

// Defaults for the built-in skills.
const (
	DefaultTokens      = 50
	DefaultSteps       = 100
	DefaultStepDelayMS = 50
)

// BlobSeed is the seed blob uses for its payload, so a client can rebuild
// the expected bytes with MakePayload(size, kind, BlobSeed).
const BlobSeed = 0xAB9

// Echo returns the request payload unchanged, in a single final update.
// It drives the unary latency, throughput and payload-size experiments, and
// the codec ablation (§4.4).
type Echo struct{}

func (Echo) Name() string        { return "echo" }
func (Echo) Description() string { return "returns the request payload unchanged" }

func (Echo) Run(ctx context.Context, p Params, emit Emit) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	kind := p.DataKind
	if kind == "" {
		kind = Text
	}
	if !kind.Valid() {
		return invalid("unknown data kind %q", kind)
	}
	if len(p.Data) > MaxSize {
		return invalid("data is %d bytes; the limit is %d", len(p.Data), MaxSize)
	}
	return emit(Update{Seq: 1, Progress: 100, Data: p.Data, Kind: kind, Final: true})
}

// Blob returns Size deterministic bytes in a single final update. It drives
// the bulk-transfer, priority and head-of-line experiments (§4.4).
type Blob struct{}

func (Blob) Name() string        { return "blob" }
func (Blob) Description() string { return "returns size deterministic bytes" }

func (Blob) Run(ctx context.Context, p Params, emit Emit) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.Size < 0 || p.Size > MaxSize {
		return invalid("size %d is outside 0..%d", p.Size, MaxSize)
	}
	kind := p.Kind
	if kind == "" {
		kind = Binary
	}
	if !kind.Valid() {
		return invalid("unknown kind %q", kind)
	}
	data := MakePayload(p.Size, kind, BlobSeed)
	return emit(Update{Seq: 1, Progress: 100, Data: data, Kind: kind, Final: true})
}

// Generate is a mock LLM. It streams Tokens text tokens, the first at once
// and then one every TokenDelayMS. It drives the streaming and
// time-to-first-byte experiments (§4.7, Exp 4).
type Generate struct{}

func (Generate) Name() string { return "generate" }
func (Generate) Description() string {
	return "streams tokens from a deterministic mock language model"
}

// vocabulary for Generate. ASCII letters only, so JSON never escapes it.
var vocabulary = [...]string{
	"agent", "binary", "protocol", "stream", "frame", "window", "credit",
	"task", "update", "header", "latency", "throughput", "priority", "push",
	"handshake", "codec", "the", "a", "of", "and", "to", "over", "with", "on",
}

// Token returns the i-th token (0-based) that Generate emits.
func Token(i int) string {
	return vocabulary[(i*7+3)%len(vocabulary)] + " "
}

func (Generate) Run(ctx context.Context, p Params, emit Emit) error {
	n := p.Tokens
	if n == 0 {
		n = DefaultTokens
	}
	if n < 0 || n > MaxTokens {
		return invalid("tokens %d is outside 1..%d", p.Tokens, MaxTokens)
	}
	if p.TokenDelayMS < 0 || p.TokenDelayMS > MaxDelay {
		return invalid("token_delay_ms %d is outside 0..%d", p.TokenDelayMS, MaxDelay)
	}
	delay := time.Duration(p.TokenDelayMS) * time.Millisecond
	for i := 0; i < n; i++ {
		if i > 0 {
			if err := sleep(ctx, delay); err != nil {
				return err
			}
		} else if err := ctx.Err(); err != nil {
			return err
		}
		u := Update{
			Seq:      uint32(i + 1),
			Progress: uint8((i + 1) * 100 / n),
			Data:     []byte(Token(i)),
			Kind:     Text,
			Final:    i == n-1,
		}
		if err := emit(u); err != nil {
			return err
		}
	}
	return nil
}

// Progress is a long-running task that reports its progress and carries no
// payload. It exists to demonstrate cancellation (§4.4): when ctx is
// cancelled, Run stops and returns ctx.Err() without a final update.
type Progress struct{}

func (Progress) Name() string        { return "progress" }
func (Progress) Description() string { return "a long-running task that reports its progress" }

func (Progress) Run(ctx context.Context, p Params, emit Emit) error {
	n := p.Steps
	if n == 0 {
		n = DefaultSteps
	}
	if n < 0 || n > MaxSteps {
		return invalid("steps %d is outside 1..%d", p.Steps, MaxSteps)
	}
	d := p.StepDelayMS
	if d == 0 {
		d = DefaultStepDelayMS
	}
	if d < 0 || d > MaxDelay {
		return invalid("step_delay_ms %d is outside 0..%d", p.StepDelayMS, MaxDelay)
	}
	delay := time.Duration(d) * time.Millisecond
	for i := 1; i <= n; i++ {
		if err := sleep(ctx, delay); err != nil {
			return err
		}
		u := Update{Seq: uint32(i), Progress: uint8(i * 100 / n), Final: i == n}
		if err := emit(u); err != nil {
			return err
		}
	}
	return nil
}

// sleep waits for d or until ctx is done, whichever comes first.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
