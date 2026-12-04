// Package skills holds the protocol-agnostic agent skills that both the ABP
// server and the HTTP baseline serve.
//
// Both stacks call exactly the same code, so the only thing that differs
// between them in a benchmark is the protocol (IMPLEMENTATION_PLAN.md §4.1).
// Every skill is deterministic: the same Params always produce the same
// sequence of Updates, which keeps benchmarks reproducible and lets the
// equivalence tests compare ABP and HTTP output by hash (§5).
//
// A skill does not decide how its output travels. Whether Update.Data goes
// inline in a head frame or as a DATA body (ABP, §3.4), or as a JSON string or
// base64 (HTTP), is the transport's job.
package skills

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

// Kind says whether a payload is text or binary. Transports use it to choose
// a representation: in JSON, text travels as a string and binary as base64.
type Kind string

const (
	// Text payloads contain only ASCII letters, digits and spaces, so JSON
	// never needs to escape them (§3.4).
	Text Kind = "text"
	// Binary payloads are arbitrary bytes.
	Binary Kind = "binary"
)

// Valid reports whether k is a known kind. The zero value is not valid;
// use Params.kind to apply the default.
func (k Kind) Valid() bool { return k == Text || k == Binary }

// Params are the inputs to a skill. Each skill reads only the fields it
// documents; the others are ignored. Zero values select the documented
// defaults.
type Params struct {
	// Size is the payload size in bytes (blob).
	Size int
	// Kind is the payload kind (blob). Default: Binary for blob.
	Kind Kind
	// Data is the request payload (echo).
	Data []byte
	// DataKind is the kind of Data (echo). Default: Text.
	DataKind Kind

	// Tokens is the number of tokens to stream (generate). Default: 50.
	Tokens int
	// TokenDelayMS is the delay between tokens in milliseconds (generate).
	// The first token is sent at once (§4.7, Exp 4).
	TokenDelayMS int

	// Steps is the number of progress steps (progress). Default: 100.
	Steps int
	// StepDelayMS is the delay between steps in milliseconds (progress).
	// Default: 50.
	StepDelayMS int
}

// Update is one partial result of a task. A skill emits one or more of them;
// the last one has Final set.
type Update struct {
	// Seq numbers the updates of one task, starting at 1.
	Seq uint32
	// Progress is a percentage, 0–100.
	Progress uint8
	// Data is the update's payload, if any.
	Data []byte
	// Kind is the kind of Data. It is meaningful only when Data is not empty.
	Kind Kind
	// Final marks the last update of the task.
	Final bool
}

// Emit delivers an update to the transport. It may block, for example on
// flow control. If it returns an error, the skill stops and returns that
// error.
type Emit func(Update) error

// Skill is one capability an agent offers.
type Skill interface {
	// Name is the skill's identifier, as used in TASK_REQUEST.skill and in
	// the HTTP method name "tasks/<name>".
	Name() string
	// Description is a one-line summary for CAPABILITIES.
	Description() string
	// Run executes the skill and emits its updates in order. The last
	// update it emits has Final set, unless Run returns an error. Run
	// returns ctx.Err() if ctx is cancelled first.
	Run(ctx context.Context, p Params, emit Emit) error
}

// ErrInvalidParams is wrapped by errors that report bad Params.
var ErrInvalidParams = errors.New("invalid params")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidParams, fmt.Sprintf(format, args...))
}

// Limits that keep a single request from asking for unbounded work.
const (
	MaxSize   = 64 << 20 // 64 MiB
	MaxTokens = 1 << 20
	MaxSteps  = 1 << 20
	MaxDelay  = 60_000 // ms
)

// Registry maps skill names to skills.
type Registry map[string]Skill

// NewRegistry returns a registry holding the given skills.
func NewRegistry(ss ...Skill) Registry {
	r := make(Registry, len(ss))
	for _, s := range ss {
		r[s.Name()] = s
	}
	return r
}

// Default returns a registry with every built-in skill: echo, generate,
// blob and progress.
func Default() Registry {
	return NewRegistry(Echo{}, Generate{}, Blob{}, Progress{})
}

// Info describes one skill, for CAPABILITIES.
type Info struct {
	Name string
	Desc string
}

// Describe lists the registry's skills, sorted by name.
func (r Registry) Describe() []Info {
	out := make([]Info, 0, len(r))
	for _, s := range r {
		out = append(out, Info{Name: s.Name(), Desc: s.Description()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
