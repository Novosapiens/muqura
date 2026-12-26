<p align="center"><img src="logo.svg" width="96" alt="muqura logo"></p>

# muqura

*Mukura* (मुकुर) is a classical Sanskrit word for mirror.

Share Bazel remote cache results between executor pools.

## The problem

Bazel saves each action's result in the remote cache under a key: a hash of the action.
The action includes its platform properties, such as `Pool`, which picks the machines that run it.
So the same test run on two pools has two keys.
A result saved by one pool is a cache miss on the other, even though the result would be identical.

This happens whenever one build sends some work to one pool and some to another, for example BuildBuddy's hosted executors and your own self-hosted executors.

## What this tool does

After a build, it reads Bazel's execution log.
For each action that ran on one of the pools you name and passed, it saves the result again under the key the action would have on each other pool.
The next build then hits the cache whichever pool its action names.

It uses only standard Remote Execution API calls (`GetActionResult`, `BatchReadBlobs`, `FindMissingBlobs`, `BatchUpdateBlobs`, `UpdateActionResult`), so it needs no Bazel patch and no proxy.

## Use

```sh
bazel test //... --execution_log_json_file=/tmp/exec.json
muqura \
  --remote=grpcs://remote.buildbuddy.io \
  --remote_header_env=x-buildbuddy-api-key=BUILDBUDDY_API_KEY \
  --exec_log=/tmp/exec.json \
  --equivalent=Pool=,self-hosted
```

`--equivalent=PROPERTY=v1,v2` names the values that give the same results.
An empty value means the property is absent, which is how actions for a default pool usually look.
`--dry_run` reports what it would write and writes nothing.

## Safety

- Only declare values equivalent when they truly don't change results: same container image, OS, CPU architecture and sandbox.
  Properties other than the one you name stay in the key, so an action on a different image never gets another image's result.
- Only results with exit code 0 are copied, and an existing entry under the sibling key is never overwritten.
- Before computing sibling keys, the tool re-encodes the original action and command and checks it gets the client's digests back; if not, it skips the action.
- Writing to the action cache needs a key that may write to it.
  Run the tool only on trusted builds (for example the main branch), not on builds of untrusted changes.
  A server such as BuildBuddy stores any result such a key writes, without checking it.

## Limits

- SHA-256 digests only.
- Reads the JSON execution log; the compact log is not supported yet.
- A copied result helps the next build, not the one that produced it.

## Status

Early: not yet run against a real server.

## License

Apache 2.0.
