package skills

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func collect(t *testing.T, s Skill, p Params) []Update {
	t.Helper()
	var out []Update
	if err := s.Run(context.Background(), p, func(u Update) error {
		out = append(out, u)
		return nil
	}); err != nil {
		t.Fatalf("%s.Run: %v", s.Name(), err)
	}
	return out
}

func checkSequence(t *testing.T, us []Update) {
	t.Helper()
	if len(us) == 0 {
		t.Fatal("no updates")
	}
	for i, u := range us {
		if u.Seq != uint32(i+1) {
			t.Errorf("update %d: seq %d, want %d", i, u.Seq, i+1)
		}
		if u.Final != (i == len(us)-1) {
			t.Errorf("update %d: final = %v", i, u.Final)
		}
		if u.Progress > 100 {
			t.Errorf("update %d: progress %d", i, u.Progress)
		}
		if i > 0 && u.Progress < us[i-1].Progress {
			t.Errorf("update %d: progress went down", i)
		}
	}
	if last := us[len(us)-1]; last.Progress != 100 {
		t.Errorf("final progress %d, want 100", last.Progress)
	}
}

func TestEcho(t *testing.T) {
	data := MakePayload(1000, Binary, 1)
	us := collect(t, Echo{}, Params{Data: data, DataKind: Binary})
	checkSequence(t, us)
	if len(us) != 1 || !bytes.Equal(us[0].Data, data) || us[0].Kind != Binary {
		t.Fatalf("echo returned %d updates, kind %q", len(us), us[0].Kind)
	}
	us = collect(t, Echo{}, Params{Data: []byte("hi")})
	if us[0].Kind != Text {
		t.Errorf("default kind %q, want text", us[0].Kind)
	}
}

func TestBlob(t *testing.T) {
	for _, size := range []int{0, 1, 7, 8, 64, 16384, 1 << 20} {
		us := collect(t, Blob{}, Params{Size: size})
		checkSequence(t, us)
		if got := len(us[0].Data); got != size {
			t.Errorf("size %d: got %d bytes", size, got)
		}
		if us[0].Kind != Binary {
			t.Errorf("size %d: kind %q", size, us[0].Kind)
		}
		if want := MakePayload(size, Binary, BlobSeed); !bytes.Equal(us[0].Data, want) {
			t.Errorf("size %d: data differs from MakePayload", size)
		}
	}
}

func TestMakePayload(t *testing.T) {
	a := MakePayload(1001, Binary, 42)
	b := MakePayload(1001, Binary, 42)
	c := MakePayload(1001, Binary, 43)
	if !bytes.Equal(a, b) {
		t.Error("same seed gave different bytes")
	}
	if bytes.Equal(a, c) {
		t.Error("different seeds gave the same bytes")
	}
	txt := MakePayload(4096, Text, 7)
	for i, ch := range txt {
		if !strings.ContainsRune(textAlphabet, rune(ch)) {
			t.Fatalf("text byte %d is %q", i, ch)
		}
	}
	if len(MakePayload(0, Text, 1)) != 0 || len(MakePayload(-5, Text, 1)) != 0 {
		t.Error("non-positive sizes should give an empty payload")
	}
}

func TestGenerate(t *testing.T) {
	us := collect(t, Generate{}, Params{Tokens: 10})
	checkSequence(t, us)
	if len(us) != 10 {
		t.Fatalf("got %d tokens, want 10", len(us))
	}
	for i, u := range us {
		if string(u.Data) != Token(i) || u.Kind != Text {
			t.Errorf("token %d = %q (%s), want %q", i, u.Data, u.Kind, Token(i))
		}
	}
	if n := len(collect(t, Generate{}, Params{})); n != DefaultTokens {
		t.Errorf("default tokens %d, want %d", n, DefaultTokens)
	}
}

func TestGenerateFirstTokenAtOnce(t *testing.T) {
	start := time.Now()
	var first time.Duration
	err := Generate{}.Run(context.Background(), Params{Tokens: 3, TokenDelayMS: 30}, func(u Update) error {
		if u.Seq == 1 {
			first = time.Since(start)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if first > 20*time.Millisecond {
		t.Errorf("first token after %v, want immediately", first)
	}
	if total := time.Since(start); total < 60*time.Millisecond {
		t.Errorf("3 tokens with 30 ms delay took %v, want >= 60 ms", total)
	}
}

func TestProgress(t *testing.T) {
	us := collect(t, Progress{}, Params{Steps: 4, StepDelayMS: 1})
	checkSequence(t, us)
	want := []uint8{25, 50, 75, 100}
	for i, u := range us {
		if u.Progress != want[i] || len(u.Data) != 0 {
			t.Errorf("step %d: progress %d, data %d bytes", i, u.Progress, len(u.Data))
		}
	}
}

func TestProgressCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var n int
	err := Progress{}.Run(ctx, Params{Steps: 1000, StepDelayMS: 1}, func(u Update) error {
		n++
		if n == 3 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if n != 3 {
		t.Errorf("emitted %d updates after cancel at 3", n)
	}
}

func TestEmitErrorStopsSkill(t *testing.T) {
	boom := errors.New("boom")
	var n int
	err := Generate{}.Run(context.Background(), Params{Tokens: 10}, func(Update) error {
		n++
		return boom
	})
	if !errors.Is(err, boom) || n != 1 {
		t.Fatalf("err = %v after %d emits", err, n)
	}
}

func TestInvalidParams(t *testing.T) {
	cases := []struct {
		s Skill
		p Params
	}{
		{Blob{}, Params{Size: -1}},
		{Blob{}, Params{Size: MaxSize + 1}},
		{Blob{}, Params{Size: 1, Kind: "png"}},
		{Echo{}, Params{DataKind: "png"}},
		{Generate{}, Params{Tokens: -1}},
		{Generate{}, Params{TokenDelayMS: -1}},
		{Progress{}, Params{Steps: MaxSteps + 1}},
		{Progress{}, Params{StepDelayMS: MaxDelay + 1}},
	}
	for _, c := range cases {
		err := c.s.Run(context.Background(), c.p, func(Update) error { return nil })
		if !errors.Is(err, ErrInvalidParams) {
			t.Errorf("%s %+v: err = %v, want ErrInvalidParams", c.s.Name(), c.p, err)
		}
	}
}

func TestDigest(t *testing.T) {
	p := Params{Tokens: 20}
	a, err := Expected(context.Background(), Generate{}, p)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Expected(context.Background(), Generate{}, p)
	c, _ := Expected(context.Background(), Generate{}, Params{Tokens: 21})
	if a != b {
		t.Error("digest is not deterministic")
	}
	if a == c {
		t.Error("different outputs gave the same digest")
	}
	// Kind is a wire representation detail and must not change the digest.
	d1, d2 := NewDigest(), NewDigest()
	d1.Add(Update{Seq: 1, Data: []byte("x"), Kind: Text, Final: true})
	d2.Add(Update{Seq: 1, Data: []byte("x"), Kind: Binary, Final: true})
	if d1.Sum() != d2.Sum() {
		t.Error("kind changed the digest")
	}
}

func TestRegistry(t *testing.T) {
	r := Default()
	want := []string{"blob", "echo", "generate", "progress"}
	got := r.Describe()
	if len(got) != len(want) {
		t.Fatalf("got %d skills", len(got))
	}
	for i, info := range got {
		if info.Name != want[i] || info.Desc == "" {
			t.Errorf("skill %d = %+v", i, info)
		}
		if r[info.Name] == nil {
			t.Errorf("%s not in registry", info.Name)
		}
	}
}
