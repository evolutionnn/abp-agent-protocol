package frame

// Payload structs of the codec-encoded frames: CAPABILITIES, TASK_REQUEST
// and TASK_UPDATE (§3.2). The codec package encodes them.
//
// With MessagePack they are encoded as arrays, not maps (the `as_array`
// tag): field names never go on the wire, which is the point of ABP's
// compact encoding. Field order is therefore part of the protocol: only
// append new fields at the end. With JSON they are objects, which is what
// the codec ablation compares against (§4.7, Exp 6).
//
// Payload data travels like in the HTTP baseline: text as a string, binary
// as bytes. In JSON, bytes become base64.

// InlineMax is the largest payload sent inline in a head frame (Params or
// the update's Text/Bin). Larger payloads go in a DATA body (§3.4). It leaves
// room for the head's other fields and for JSON's base64 expansion, so an
// inline payload always fits in a 16 KiB frame.
const InlineMax = 8192

// TaskRequest opens a task stream: the sender asks the peer to run a skill.
// It is not flow-controlled (§3.5). If BodyLen > 0, that many bytes of DATA
// follow on the stream.
type TaskRequest struct {
	_msgpack struct{} `msgpack:",as_array"`

	Skill      string `msgpack:"skill" json:"skill"`
	Priority   uint8  `msgpack:"priority" json:"priority"`
	Params     Params `msgpack:"params" json:"params"`
	BodyLen    uint32 `msgpack:"body_len" json:"body_len"`
	DeadlineMS uint32 `msgpack:"deadline_ms" json:"deadline_ms,omitempty"`
}

// Params are a task's inputs. The fields mirror the skills package and the
// HTTP baseline's JSON-RPC params, so both stacks carry the same data.
type Params struct {
	_msgpack struct{} `msgpack:",as_array"`

	Size         uint32 `msgpack:"size" json:"size,omitempty"`
	Kind         string `msgpack:"kind" json:"kind,omitempty"`
	Text         string `msgpack:"text" json:"text,omitempty"`
	Bin          []byte `msgpack:"bin" json:"bin,omitempty"`
	Tokens       uint32 `msgpack:"tokens" json:"tokens,omitempty"`
	TokenDelayMS uint32 `msgpack:"token_delay_ms" json:"token_delay_ms,omitempty"`
	Steps        uint32 `msgpack:"steps" json:"steps,omitempty"`
	StepDelayMS  uint32 `msgpack:"step_delay_ms" json:"step_delay_ms,omitempty"`
}

// TaskUpdate carries a partial or final result on a task stream, or opens a
// push stream when it is the first frame on a new stream (§3.6). It is
// flow-controlled. If BodyLen > 0, that many bytes of DATA follow. The last
// frame of the stream carries END_STREAM.
type TaskUpdate struct {
	_msgpack struct{} `msgpack:",as_array"`

	Seq      uint32 `msgpack:"seq" json:"seq"`
	Progress uint8  `msgpack:"progress" json:"progress"`
	Text     string `msgpack:"text" json:"text,omitempty"`
	Bin      []byte `msgpack:"bin" json:"bin,omitempty"`
	BodyLen  uint32 `msgpack:"body_len" json:"body_len,omitempty"`
	// RelatedStream ties a push to an existing task, e.g. "the result for
	// task 5 is ready". 0 means none.
	RelatedStream uint32 `msgpack:"related_stream" json:"related_stream,omitempty"`
}

// Capabilities lists the skills a side offers. The server sends it right
// after its HELLO.
type Capabilities struct {
	_msgpack struct{} `msgpack:",as_array"`

	Skills []SkillInfo `msgpack:"skills" json:"skills"`
}

// SkillInfo describes one skill in CAPABILITIES.
type SkillInfo struct {
	_msgpack struct{} `msgpack:",as_array"`

	Name         string `msgpack:"name" json:"name"`
	Desc         string `msgpack:"desc" json:"desc"`
	ParamsSchema string `msgpack:"params_schema" json:"params_schema,omitempty"`
}
