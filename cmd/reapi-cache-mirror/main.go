// Command reapi-cache-mirror copies cached action results between equivalent platforms,
// so an action cached under Pool=a is also a cache hit for Pool=b. See README.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"

	repb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/Novosapiens/reapi-cache-mirror/internal/execlog"
	"github.com/Novosapiens/reapi-cache-mirror/internal/mirror"
)

type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, " ") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "reapi-cache-mirror:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		remote     = flag.String("remote", "", "REAPI endpoint: grpcs://host[:port] or grpc://host[:port]")
		instance   = flag.String("instance_name", "", "REAPI instance name")
		logPath    = flag.String("exec_log", "", "Bazel JSON execution log (--execution_log_json_file)")
		equivalent = flag.String("equivalent", "", "PROPERTY=v1,v2,...: values of a platform property that give the same results; an empty value means the property is absent (e.g. Pool=,self-hosted)")
		dryRun     = flag.Bool("dry_run", false, "report what would be written, write nothing")
		jobs       = flag.Int("jobs", 16, "actions mirrored at once")
		headers    listFlag
		headerEnvs listFlag
	)
	flag.Var(&headers, "remote_header", "NAME=VALUE gRPC header on every call (repeatable)")
	flag.Var(&headerEnvs, "remote_header_env", "NAME=ENV_VAR: header whose value is read from an environment variable, keeping secrets off the command line (repeatable)")
	flag.Parse()

	if *remote == "" || *logPath == "" || *equivalent == "" {
		flag.Usage()
		return errors.New("--remote, --exec_log and --equivalent are required")
	}
	eq, err := parseEquivalence(*equivalent)
	if err != nil {
		return err
	}
	md, err := buildHeaders(headers, headerEnvs)
	if err != nil {
		return err
	}
	conn, err := dial(*remote)
	if err != nil {
		return err
	}
	defer conn.Close()

	digests, err := candidates(*logPath, eq)
	if err != nil {
		return err
	}
	ctx := metadata.NewOutgoingContext(context.Background(), md)
	m := &mirror.Mirror{
		AC: repb.NewActionCacheClient(conn), CAS: repb.NewContentAddressableStorageClient(conn),
		Instance: *instance, Eq: eq, DryRun: *dryRun,
	}
	return mirrorAll(ctx, m, digests, *jobs)
}

func parseEquivalence(s string) (mirror.Equivalence, error) {
	name, vals, ok := strings.Cut(s, "=")
	if !ok || name == "" {
		return mirror.Equivalence{}, fmt.Errorf("--equivalent %q: want PROPERTY=v1,v2", s)
	}
	eq := mirror.Equivalence{Property: name}
	seen := map[string]bool{}
	for _, v := range strings.Split(vals, ",") {
		if !seen[v] {
			seen[v] = true
			eq.Values = append(eq.Values, v)
		}
	}
	if len(eq.Values) < 2 {
		return eq, fmt.Errorf("--equivalent %q: name at least two values", s)
	}
	return eq, nil
}

func buildHeaders(headers, envs []string) (metadata.MD, error) {
	md := metadata.MD{}
	for _, h := range headers {
		k, v, ok := strings.Cut(h, "=")
		if !ok {
			return nil, fmt.Errorf("--remote_header %q: want NAME=VALUE", h)
		}
		md.Append(strings.ToLower(k), v)
	}
	for _, h := range envs {
		k, env, ok := strings.Cut(h, "=")
		if !ok {
			return nil, fmt.Errorf("--remote_header_env %q: want NAME=ENV_VAR", h)
		}
		v, set := os.LookupEnv(env)
		if !set {
			return nil, fmt.Errorf("--remote_header_env %s: %s is not set", k, env)
		}
		md.Append(strings.ToLower(k), v)
	}
	return md, nil
}

func dial(remote string) (*grpc.ClientConn, error) {
	switch {
	case strings.HasPrefix(remote, "grpcs://"):
		return grpc.NewClient(withPort(strings.TrimPrefix(remote, "grpcs://"), "443"),
			grpc.WithTransportCredentials(credentials.NewTLS(nil)))
	case strings.HasPrefix(remote, "grpc://"):
		return grpc.NewClient(withPort(strings.TrimPrefix(remote, "grpc://"), "80"),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	return nil, fmt.Errorf("--remote %q: want grpcs:// or grpc://", remote)
}

func withPort(host, port string) string {
	if strings.Contains(host, ":") {
		return host
	}
	return host + ":" + port
}

// candidates returns the distinct action digests in the log whose spawn succeeded and whose
// platform holds one of the equivalent values. The server's copy of each action is checked again.
func candidates(path string, eq mirror.Equivalence) ([]*repb.Digest, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	seen := map[string]bool{}
	var out []*repb.Digest
	err = execlog.Read(f, func(s *execlog.Spawn) error {
		if s.Digest == nil || s.Digest.Hash == "" || s.ExitCode != 0 {
			return nil
		}
		if h := s.Digest.HashFunctionName; h != "" && h != "SHA-256" {
			return fmt.Errorf("%s: only SHA-256 digests are supported, got %s", s.TargetLabel, h)
		}
		v := ""
		for _, p := range s.Properties() {
			if p.Name == eq.Property {
				v = p.Value
			}
		}
		if !contains(eq.Values, v) || seen[s.Digest.Hash] {
			return nil
		}
		seen[s.Digest.Hash] = true
		out = append(out, &repb.Digest{Hash: s.Digest.Hash, SizeBytes: s.Digest.SizeBytes.Int64()})
		return nil
	})
	return out, err
}

func contains(vs []string, v string) bool {
	for _, x := range vs {
		if x == v {
			return true
		}
	}
	return false
}

func mirrorAll(ctx context.Context, m *mirror.Mirror, digests []*repb.Digest, jobs int) error {
	var (
		mu                                      sync.Mutex
		written, cached, would, skipped, failed int
		wg                                      sync.WaitGroup
		work                                    = make(chan *repb.Digest)
	)
	for i := 0; i < max(jobs, 1); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range work {
				res, err := m.Action(ctx, d)
				mu.Lock()
				var skip *mirror.Skip
				switch {
				case errors.As(err, &skip):
					skipped++
				case err != nil:
					failed++
					fmt.Fprintln(os.Stderr, "error:", err)
				}
				for _, r := range res {
					switch r.Outcome {
					case mirror.Written:
						written++
					case mirror.AlreadyCached:
						cached++
					case mirror.WouldWrite:
						would++
					}
				}
				mu.Unlock()
			}
		}()
	}
	for _, d := range digests {
		work <- d
	}
	close(work)
	wg.Wait()
	fmt.Printf("actions: %d; siblings written: %d, already cached: %d, would write: %d; actions skipped: %d, failed: %d\n",
		len(digests), written, cached, would, skipped, failed)
	if failed > 0 {
		return fmt.Errorf("%d actions failed", failed)
	}
	return nil
}
