# Cluster engine qualification

The `Qualify TreeDB Engine` workflow qualifies one exact cluster revision against one exact TreeDB engine revision. Dispatch on `main` with the v1 release request JSON as `request`, and select one of these modes.

- `candidate` uses a disposable copy of the cluster source. It adds a local `treedb.dev` replacement pointing at the reviewed engine commit and resolves the candidate module graph there.
- `released` requires the cluster source to already require the requested stable engine version. It verifies the public tag, the downloaded Go module’s origin and checksum, and a tidy module graph with workspace and replacement overrides disabled. The publisher can use this mode after the dependency-update PR merges.

The request’s `cluster_sha` and `consumer_shas.cluster` must equal the GitHub workflow and source commit. The workflow verifies that the requested engine revision is on upstream `main` and checks the policy digest against that checkout before running qualification. A dispatch against a moving branch fails if GitHub starts it on a commit other than the one in the request. Record its actual run ID and attempt for the engine verifier.

The workflow runs the same vet, uncached race suite and pure-Go build as CI. The receipt also requires a successful Go test event from each of the seven named recovery cases in `qualify.py`. Those cases check real multi-process failover and P2P snapshot restore, cloud-hot quorum survival, cloud-cold checkpoint and tail replay, deterministic partition healing and concurrent convergence against a KV history, and disk WAL restart and snapshot recovery. The process-group timeouts contain child processes when a test fails or hangs.

Download the `cluster-engine` artifact for `evidence.json`, module provenance, Go test events, and command logs. Passing runs also include the v1 `receipt.json`. Failed runs retain the available diagnostics. The engine repository’s `.github/release/a/contract.py verify` validates the receipt against the actual GitHub Actions job.

Run the fixture tests from this repository’s root.

```sh
python3 -m unittest discover -s .github/release/e -p 'test_*.py'
```
