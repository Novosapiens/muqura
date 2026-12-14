package mirror_test

import (
	"context"
	"errors"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"sync"
	"testing"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/Novosapiens/reapi-cache-mirror/internal/mirror"
)

// server is an in-memory REAPI action cache and CAS.
type server struct {
	repb.UnimplementedActionCacheServer
	repb.UnimplementedContentAddressableStorageServer
	mu  sync.Mutex
	cas map[string][]byte
	ac  map[string]*repb.ActionResult
}

func (s *server) GetActionResult(_ context.Context, r *repb.GetActionResultRequest) (*repb.ActionResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if res, ok := s.ac[r.GetActionDigest().GetHash()]; ok {
		return res, nil
	}
	return nil, status.Error(codes.NotFound, "no result")
}

func (s *server) UpdateActionResult(_ context.Context, r *repb.UpdateActionResultRequest) (*repb.ActionResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ac[r.GetActionDigest().GetHash()] = r.GetActionResult()
	return r.GetActionResult(), nil
}

func (s *server) FindMissingBlobs(_ context.Context, r *repb.FindMissingBlobsRequest) (*repb.FindMissingBlobsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &repb.FindMissingBlobsResponse{}
	for _, d := range r.GetBlobDigests() {
		if _, ok := s.cas[d.GetHash()]; !ok {
			out.MissingBlobDigests = append(out.MissingBlobDigests, d)
		}
	}
	return out, nil
}

func (s *server) BatchUpdateBlobs(_ context.Context, r *repb.BatchUpdateBlobsRequest) (*repb.BatchUpdateBlobsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &repb.BatchUpdateBlobsResponse{}
	for _, q := range r.GetRequests() {
		s.cas[q.GetDigest().GetHash()] = q.GetData()
		out.Responses = append(out.Responses, &repb.BatchUpdateBlobsResponse_Response{Digest: q.GetDigest(), Status: &statuspb.Status{}})
	}
	return out, nil
}

func (s *server) BatchReadBlobs(_ context.Context, r *repb.BatchReadBlobsRequest) (*repb.BatchReadBlobsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &repb.BatchReadBlobsResponse{}
	for _, d := range r.GetDigests() {
		resp := &repb.BatchReadBlobsResponse_Response{Digest: d, Status: &statuspb.Status{}}
		if b, ok := s.cas[d.GetHash()]; ok {
			resp.Data = b
		} else {
			resp.Status = &statuspb.Status{Code: int32(codes.NotFound)}
		}
		out.Responses = append(out.Responses, resp)
	}
	return out, nil
}

func start(t *testing.T) (*server, *mirror.Mirror) {
	t.Helper()
	s := &server{cas: map[string][]byte{}, ac: map[string]*repb.ActionResult{}}
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	repb.RegisterActionCacheServer(g, s)
	repb.RegisterContentAddressableStorageServer(g, s)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	m := &mirror.Mirror{
		AC: repb.NewActionCacheClient(conn), CAS: repb.NewContentAddressableStorageClient(conn),
		Eq: mirror.Equivalence{Property: "Pool", Values: []string{"", "self-hosted"}},
	}
	return s, m
}

// put stores a blob the way a client would, returning its digest.
func put(s *server, msg proto.Message) *repb.Digest {
	b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	sum := sha256.Sum256(b)
	d := &repb.Digest{Hash: hex.EncodeToString(sum[:]), SizeBytes: int64(len(b))}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cas[d.GetHash()] = b
	return d
}

func (s *server) setResult(d *repb.Digest, r *repb.ActionResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setResult(d, r)
}

func (s *server) result(d *repb.Digest) (*repb.ActionResult, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.ac[d.GetHash()]
	return r, ok
}

func (s *server) results() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ac)
}

// clientAction builds the action a client would send for the given platform properties
// (name/value pairs, already sorted), stores it with its command, and returns its digest.
func clientAction(s *server, props ...string) *repb.Digest {
	p := &repb.Platform{}
	for i := 0; i < len(props); i += 2 {
		p.Properties = append(p.Properties, &repb.Platform_Property{Name: props[i], Value: props[i+1]})
	}
	cmd := &repb.Command{Arguments: []string{"run_test.sh"}, OutputPaths: []string{"test.log"}, Platform: p}
	cd := put(s, cmd)
	return put(s, &repb.Action{CommandDigest: cd, InputRootDigest: &repb.Digest{Hash: "00", SizeBytes: 0}, Platform: p})
}

func TestResultCachedOnOnePoolIsAHitOnTheOther(t *testing.T) {
	s, m := start(t)
	hosted := clientAction(s, "OSFamily", "linux", "container-image", "docker://img@sha256:1")
	want := &repb.ActionResult{ExitCode: 0, StdoutRaw: []byte("ok")}
	s.setResult(hosted, want)

	if _, err := m.Action(context.Background(), hosted); err != nil {
		t.Fatal(err)
	}

	self := clientAction(s, "OSFamily", "linux", "Pool", "self-hosted", "container-image", "docker://img@sha256:1")
	got, ok := s.result(self)
	if !ok || !proto.Equal(got, want) {
		t.Fatalf("the self-hosted pool's action has no copy of the result: %v", got)
	}
}

func TestReverseDirectionToo(t *testing.T) {
	s, m := start(t)
	self := clientAction(s, "Pool", "self-hosted")
	s.setResult(self, &repb.ActionResult{})

	if _, err := m.Action(context.Background(), self); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.result(clientAction(s)); !ok {
		t.Fatal("the action without a Pool got no copy")
	}
}

func TestFailedResultIsNotCopied(t *testing.T) {
	s, m := start(t)
	d := clientAction(s)
	s.setResult(d, &repb.ActionResult{ExitCode: 1})

	_, err := m.Action(context.Background(), d)
	var skip *mirror.Skip
	if !errors.As(err, &skip) {
		t.Fatalf("want a skip, got %v", err)
	}
	if _, ok := s.result(clientAction(s, "Pool", "self-hosted")); ok {
		t.Fatal("a failed result was copied")
	}
}

func TestExistingSiblingIsKept(t *testing.T) {
	s, m := start(t)
	d := clientAction(s)
	s.setResult(d, &repb.ActionResult{StdoutRaw: []byte("hosted")})
	sib := clientAction(s, "Pool", "self-hosted")
	own := &repb.ActionResult{StdoutRaw: []byte("self-hosted")}
	s.setResult(sib, own)

	res, err := m.Action(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].Outcome != mirror.AlreadyCached || !keeps(s, sib, own) {
		t.Fatalf("existing sibling result changed: %v", res)
	}
}

func TestDryRunWritesNothing(t *testing.T) {
	s, m := start(t)
	m.DryRun = true
	d := clientAction(s)
	s.setResult(d, &repb.ActionResult{})

	res, err := m.Action(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].Outcome != mirror.WouldWrite || s.results() != 1 {
		t.Fatalf("dry run wrote: %v", res)
	}
}

func TestValueOutsideTheSetIsSkipped(t *testing.T) {
	s, m := start(t)
	d := clientAction(s, "Pool", "gpu")
	s.setResult(d, &repb.ActionResult{})

	_, err := m.Action(context.Background(), d)
	var skip *mirror.Skip
	if !errors.As(err, &skip) || s.results() != 1 {
		t.Fatalf("an action on another pool was mirrored: %v", err)
	}
}

func keeps(s *server, d *repb.Digest, want *repb.ActionResult) bool {
	got, ok := s.result(d)
	return ok && proto.Equal(got, want)
}
