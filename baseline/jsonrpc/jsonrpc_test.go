package jsonrpc

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
)

func TestSSEReader(t *testing.T) {
	long := strings.Repeat("x", 100_000) // longer than the reader's buffer
	in := ": comment\n\n" +
		"data: one\n\n" +
		"event: ignored\r\ndata: two\r\n\r\n" +
		"data: a\ndata: b\n\n" +
		"data: " + long + "\n\n" +
		"data:no-space\n\n"
	r := NewSSEReader(strings.NewReader(in))
	for _, want := range []string{"one", "two", "a\nb", long, "no-space"} {
		got, err := r.Next()
		if err != nil {
			t.Fatalf("want %.10q: %v", want, err)
		}
		if string(got) != want {
			t.Fatalf("got %.20q, want %.20q", got, want)
		}
	}
	if _, err := r.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("at end: %v, want io.EOF", err)
	}
}

func TestAppendSSERoundTrip(t *testing.T) {
	resp := &Response{JSONRPC: Version, ID: new(int64), Result: &Update{Seq: 1, Text: "line1\nline2", Final: true}}
	b, err := AppendSSE(nil, resp)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(b, []byte("\n")) != 2 {
		t.Fatalf("event has raw newlines inside: %q", b)
	}
	got, err := NewSSEReader(bytes.NewReader(b)).Next()
	if err != nil || !bytes.Contains(got, []byte(`line1\nline2`)) {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestParamsRoundTrip(t *testing.T) {
	for _, p := range []skills.Params{
		{Data: []byte("hello"), DataKind: skills.Text, Tokens: 3, TokenDelayMS: 20},
		{Data: []byte{0, 1, 2, 255}, DataKind: skills.Binary, Size: 9, Kind: skills.Binary},
		{Steps: 4, StepDelayMS: 7},
	} {
		got, err := FromSkillParams(p).SkillParams()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Data, p.Data) || got.Tokens != p.Tokens || got.Size != p.Size ||
			got.Steps != p.Steps || got.Kind != p.Kind || (len(p.Data) > 0 && got.DataKind != p.DataKind) {
			t.Errorf("round trip %+v -> %+v", p, got)
		}
	}
	if _, err := (Params{Text: "a", Bin: []byte{1}}).SkillParams(); err == nil {
		t.Error("params with both text and bin were accepted")
	}
}

func TestSkillName(t *testing.T) {
	if s, ok := SkillName("tasks/echo"); !ok || s != "echo" {
		t.Errorf("tasks/echo -> %q %v", s, ok)
	}
	for _, m := range []string{"echo", "tasks/", "other/echo"} {
		if _, ok := SkillName(m); ok {
			t.Errorf("%q accepted", m)
		}
	}
}
