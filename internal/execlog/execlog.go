// Package execlog reads the spawns of a Bazel JSON execution log
// (--execution_log_json_file): each spawn's action-cache digest, platform and exit code.
package execlog

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// Property is one platform property of a spawn.
type Property struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Digest is a spawn's action-cache digest.
// protobuf's JSON form writes int64 fields as strings, so SizeBytes accepts both.
type Digest struct {
	Hash             string    `json:"hash"`
	SizeBytes        flexInt64 `json:"sizeBytes"`
	HashFunctionName string    `json:"hashFunctionName"`
}

// Spawn is the part of Bazel's SpawnExec message this tool uses.
type Spawn struct {
	Mnemonic    string    `json:"mnemonic"`
	TargetLabel string    `json:"targetLabel"`
	Runner      string    `json:"runner"`
	ExitCode    int32     `json:"exitCode"`
	Remotable   bool      `json:"remotable"`
	Cacheable   bool      `json:"cacheable"`
	Digest      *Digest   `json:"digest"`
	Platform    *Platform `json:"platform"`
}

// Platform is a spawn's platform.
type Platform struct {
	Properties []Property `json:"properties"`
}

// Properties returns the spawn's platform properties (none when it has no platform).
func (s *Spawn) Properties() []Property {
	if s.Platform == nil {
		return nil
	}
	return s.Platform.Properties
}

// Read calls fn for every spawn in a JSON execution log.
// Bazel writes one JSON object per spawn, one after another; whitespace between them is ignored.
func Read(r io.Reader, fn func(*Spawn) error) error {
	dec := json.NewDecoder(r)
	for n := 1; ; n++ {
		var s Spawn
		err := dec.Decode(&s)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("execution log entry %d: %w", n, err)
		}
		if err := fn(&s); err != nil {
			return err
		}
	}
}

type flexInt64 int64

func (f *flexInt64) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		b = []byte(s)
	}
	v, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return fmt.Errorf("sizeBytes: %w", err)
	}
	*f = flexInt64(v)
	return nil
}

// Int64 returns the value.
func (f flexInt64) Int64() int64 { return int64(f) }
