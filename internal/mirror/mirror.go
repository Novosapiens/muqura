// Package mirror copies action-cache results between "equivalent" platforms.
//
// REAPI puts an action's platform properties into its digest, which is the action-cache key.
// So the same action run on two executor pools (Pool=a, Pool=b) gets two keys, and a result
// on one is a miss on the other. For a property whose values the user declares equivalent
// (they route work but don't change results), Mirror reads each cached result and writes it
// again under the digest the action would have with each other value.
package mirror

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Equivalence names a platform property and the values that are interchangeable for caching.
// The empty value stands for "the property is absent".
type Equivalence struct {
	Property string
	Values   []string
}

// Outcome of mirroring one action to one sibling value.
type Outcome int

const (
	Written       Outcome = iota // the sibling key now holds the result
	AlreadyCached                // the sibling key already had a result; left as is
	WouldWrite                   // dry run: the sibling key is missing a result
)

// Result reports one sibling of one action.
type Result struct {
	Source, Sibling *repb.Digest
	Value           string
	Outcome         Outcome
}

// Skip is returned when an action is not mirrored; Reason says why.
type Skip struct{ Reason string }

func (s *Skip) Error() string { return "skipped: " + s.Reason }

// Mirror talks to one REAPI instance. Only SHA-256 is supported.
type Mirror struct {
	AC       repb.ActionCacheClient
	CAS      repb.ContentAddressableStorageClient
	Instance string
	Eq       Equivalence
	DryRun   bool
}

// Action mirrors the cached result of the action with digest d to every other equivalent value.
func (m *Mirror) Action(ctx context.Context, d *repb.Digest) ([]Result, error) {
	res, err := m.AC.GetActionResult(ctx, &repb.GetActionResultRequest{
		InstanceName: m.Instance, ActionDigest: d, DigestFunction: repb.DigestFunction_SHA256,
	})
	if status.Code(err) == codes.NotFound {
		return nil, &Skip{"no cached result"}
	}
	if err != nil {
		return nil, fmt.Errorf("get result %s: %w", key(d), err)
	}
	if res.GetExitCode() != 0 {
		return nil, &Skip{fmt.Sprintf("exit code %d", res.GetExitCode())}
	}

	action := &repb.Action{}
	if err := m.readProto(ctx, d, action); err != nil {
		return nil, fmt.Errorf("action %s: %w", key(d), err)
	}
	if action.GetDoNotCache() {
		return nil, &Skip{"action is do_not_cache"}
	}
	command := &repb.Command{}
	if err := m.readProto(ctx, action.GetCommandDigest(), command); err != nil {
		return nil, fmt.Errorf("command of %s: %w", key(d), err)
	}

	// Our encoding must reproduce the client's digests exactly, or the sibling keys we compute
	// would not be the ones the client asks for.
	if got := mustDigest(command); !proto.Equal(got, action.GetCommandDigest()) {
		return nil, &Skip{"re-encoded command digest differs from the original"}
	}
	if got := mustDigest(action); !proto.Equal(got, d) {
		return nil, &Skip{"re-encoded action digest differs from the original"}
	}

	current, ok := m.valueOf(action, command)
	if !ok {
		return nil, &Skip{fmt.Sprintf("%s is not one of the equivalent values", m.Eq.Property)}
	}

	var out []Result
	for _, v := range m.Eq.Values {
		if v == current {
			continue
		}
		r, err := m.sibling(ctx, d, action, command, res, v)
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
	return out, nil
}

func (m *Mirror) sibling(ctx context.Context, d *repb.Digest, action *repb.Action, command *repb.Command,
	res *repb.ActionResult, v string) (Result, error) {
	cmd := proto.Clone(command).(*repb.Command)
	if cmd.Platform != nil {
		cmd.Platform = withValue(cmd.Platform, m.Eq.Property, v)
	}
	act := proto.Clone(action).(*repb.Action)
	cmdBlob, cmdDigest := encode(cmd)
	act.CommandDigest = cmdDigest
	if act.Platform != nil {
		act.Platform = withValue(act.Platform, m.Eq.Property, v)
	}
	actBlob, actDigest := encode(act)
	r := Result{Source: d, Sibling: actDigest, Value: v}

	_, err := m.AC.GetActionResult(ctx, &repb.GetActionResultRequest{
		InstanceName: m.Instance, ActionDigest: actDigest, DigestFunction: repb.DigestFunction_SHA256,
	})
	switch {
	case err == nil:
		r.Outcome = AlreadyCached
		return r, nil
	case status.Code(err) != codes.NotFound:
		return r, fmt.Errorf("get result %s: %w", key(actDigest), err)
	}
	if m.DryRun {
		r.Outcome = WouldWrite
		return r, nil
	}

	// REAPI asks that an action and its command are in the CAS before a result is stored for it.
	if err := m.upload(ctx, map[string][]byte{key(cmdDigest): cmdBlob, key(actDigest): actBlob},
		[]*repb.Digest{cmdDigest, actDigest}); err != nil {
		return r, err
	}
	if _, err := m.AC.UpdateActionResult(ctx, &repb.UpdateActionResultRequest{
		InstanceName: m.Instance, ActionDigest: actDigest, ActionResult: res,
		DigestFunction: repb.DigestFunction_SHA256,
	}); err != nil {
		return r, fmt.Errorf("update result %s: %w", key(actDigest), err)
	}
	r.Outcome = Written
	return r, nil
}

// valueOf returns the property's value (Action.platform first, as REAPI v2.2 prefers it),
// and whether that value is one of the equivalent ones.
func (m *Mirror) valueOf(action *repb.Action, command *repb.Command) (string, bool) {
	p := action.GetPlatform()
	if p == nil {
		p = command.GetPlatform()
	}
	v := ""
	for _, prop := range p.GetProperties() {
		if prop.GetName() == m.Eq.Property {
			v = prop.GetValue()
		}
	}
	for _, e := range m.Eq.Values {
		if e == v {
			return v, true
		}
	}
	return v, false
}

// withValue returns a copy of p with the property set to v (removed when v is empty),
// sorted by name as REAPI requires.
func withValue(p *repb.Platform, name, v string) *repb.Platform {
	out := &repb.Platform{}
	for _, prop := range p.GetProperties() {
		if prop.GetName() != name {
			out.Properties = append(out.Properties, proto.Clone(prop).(*repb.Platform_Property))
		}
	}
	if v != "" {
		out.Properties = append(out.Properties, &repb.Platform_Property{Name: name, Value: v})
	}
	sort.SliceStable(out.Properties, func(i, j int) bool {
		a, b := out.Properties[i], out.Properties[j]
		if a.GetName() != b.GetName() {
			return a.GetName() < b.GetName()
		}
		return a.GetValue() < b.GetValue()
	})
	return out
}

func (m *Mirror) readProto(ctx context.Context, d *repb.Digest, msg proto.Message) error {
	resp, err := m.CAS.BatchReadBlobs(ctx, &repb.BatchReadBlobsRequest{
		InstanceName: m.Instance, Digests: []*repb.Digest{d}, DigestFunction: repb.DigestFunction_SHA256,
	})
	if err != nil {
		return fmt.Errorf("read %s: %w", key(d), err)
	}
	for _, r := range resp.GetResponses() {
		if r.GetDigest().GetHash() != d.GetHash() {
			continue
		}
		if c := codes.Code(r.GetStatus().GetCode()); c != codes.OK {
			if c == codes.NotFound {
				return &Skip{"blob " + key(d) + " is not in the CAS"}
			}
			return fmt.Errorf("read %s: %s", key(d), r.GetStatus().GetMessage())
		}
		return proto.Unmarshal(r.GetData(), msg)
	}
	return fmt.Errorf("read %s: not in the response", key(d))
}

func (m *Mirror) upload(ctx context.Context, blobs map[string][]byte, digests []*repb.Digest) error {
	missing, err := m.CAS.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
		InstanceName: m.Instance, BlobDigests: digests, DigestFunction: repb.DigestFunction_SHA256,
	})
	if err != nil {
		return fmt.Errorf("find missing blobs: %w", err)
	}
	if len(missing.GetMissingBlobDigests()) == 0 {
		return nil
	}
	req := &repb.BatchUpdateBlobsRequest{InstanceName: m.Instance, DigestFunction: repb.DigestFunction_SHA256}
	for _, d := range missing.GetMissingBlobDigests() {
		req.Requests = append(req.Requests, &repb.BatchUpdateBlobsRequest_Request{Digest: d, Data: blobs[key(d)]})
	}
	resp, err := m.CAS.BatchUpdateBlobs(ctx, req)
	if err != nil {
		return fmt.Errorf("upload blobs: %w", err)
	}
	var errs []error
	for _, r := range resp.GetResponses() {
		if codes.Code(r.GetStatus().GetCode()) != codes.OK {
			errs = append(errs, fmt.Errorf("upload %s: %s", key(r.GetDigest()), r.GetStatus().GetMessage()))
		}
	}
	return errors.Join(errs...)
}

// encode serialises msg deterministically and returns its bytes and SHA-256 digest.
func encode(msg proto.Message) ([]byte, *repb.Digest) {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		panic(err) // Action and Command always marshal
	}
	sum := sha256.Sum256(b)
	return b, &repb.Digest{Hash: hex.EncodeToString(sum[:]), SizeBytes: int64(len(b))}
}

func mustDigest(msg proto.Message) *repb.Digest {
	_, d := encode(msg)
	return d
}

func key(d *repb.Digest) string { return fmt.Sprintf("%s/%d", d.GetHash(), d.GetSizeBytes()) }
