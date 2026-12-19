"""Run the release recovery suite against one immutable TreeDB engine revision."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import signal
import subprocess
import sys
import tempfile
import urllib.request

CLUSTER = "tree-db/treedb-cluster"
ENGINE_URL = "https://github.com/tree-db/treedb.git"
ENGINE_COMPARE = "https://api.github.com/repos/tree-db/treedb/compare/"
WORKFLOW_REF = f"{CLUSTER}/.github/workflows/qualify-engine.yml@refs/heads/main"
MODULE = "treedb.dev"
SHA = r"[a-f0-9]{40}"
TAG = r"v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
RECOVERY = {
    ("cluster/node", "TestMultiProcess_ModeA_SelfHostedNoS3_FailoverAndP2PRestore"),
    ("cluster/node", "TestMultiProcess_ModeB_CloudHot_DisaggregatedSafekeeperFailover"),
    ("cluster/node", "TestMultiProcess_ModeC_CloudCold_S3HTTP_CrashRecovery"),
    ("sim", "TestSim_SafekeeperLeaderCrashPartitionReorderAndLinearizability"),
    ("sim", "TestSim_WarmStandbyReplicasConcurrentLinearizableReadsAndInstantFailover"),
    ("loglet/safekeeper", "TestSafekeeper_DiskWAL_EndToEnd_RestartCompactReopen"),
    ("loglet/safekeeper", "TestDiskWALStore_RemoteSnapshotInstallDiscardsDivergentSuffix/"
                         "diskwal_remote_snap_discards_suffix_across_reopen"),
}
REQUIRED_TESTS = {(f"github.com/{CLUSTER}/{package}", test) for package, test in RECOVERY}


class QualificationError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise QualificationError(message)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f"duplicate JSON key: {key}")
        result[key] = value
    return result


def read_request(raw):
    request = json.loads(raw, object_pairs_hook=unique_object)
    require(isinstance(request, dict) and type(request.get("schema_version")) is int
            and request["schema_version"] == 1,
            "unsupported request version")
    for key in ("engine_sha", "cluster_sha"):
        require(isinstance(request.get(key), str) and re.fullmatch(SHA, request[key]),
                f"invalid {key}")
    require(request.get("consumer_shas", {}).get("cluster") == request["cluster_sha"],
            "consumer SHA and cluster SHA differ")
    require(isinstance(request.get("policy_sha256"), str)
            and re.fullmatch(r"[a-f0-9]{64}", request["policy_sha256"]), "invalid policy digest")
    return request


def check_workflow(src, request, env):
    require(env.get("GITHUB_REPOSITORY") == CLUSTER
            and env.get("GITHUB_WORKFLOW_REF") == WORKFLOW_REF
            and env.get("GITHUB_REF") == "refs/heads/main"
            and env.get("GITHUB_EVENT_NAME") == "workflow_dispatch", "unexpected workflow identity")
    cluster = request["cluster_sha"]
    require(env.get("GITHUB_WORKFLOW_SHA") == cluster and env.get("GITHUB_SHA") == cluster,
            "cluster request does not match workflow and source SHA")
    require(git(src, "rev-parse", "HEAD") == cluster, "cluster checkout does not match request")


def git(src, *args):
    return subprocess.check_output(["git", "-C", str(src), *args], text=True, timeout=45).strip()


def check_engine_main(sha):
    headers = {"Accept": "application/vnd.github+json"}
    if os.environ.get("QUALIFICATION_READ_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["QUALIFICATION_READ_TOKEN"]
    request = urllib.request.Request(f"{ENGINE_COMPARE}{sha}...main?per_page=1", headers=headers)
    with urllib.request.urlopen(request, timeout=20) as response:
        compare = json.load(response)
    require(compare.get("status") in {"ahead", "identical"}
            and compare["merge_base_commit"]["sha"] == sha, "engine revision is outside upstream main")


def check_tag(lines, version, sha):
    refs = {}
    for line in lines.splitlines():
        commit, ref = line.split("\t")
        require(ref not in refs and re.fullmatch(SHA, commit), "invalid or duplicate engine tag ref")
        refs[ref] = commit
    ref = f"refs/tags/{version}"
    require(ref in refs and set(refs) <= {ref, f"{ref}^{{}}"}
            and refs.get(f"{ref}^{{}}", refs[ref]) == sha, "engine tag does not resolve to requested SHA")


def prepare(args):
    request = read_request(os.environ["QUALIFICATION_REQUEST"])
    check_workflow(args.cluster, request, os.environ)
    check_engine_main(request["engine_sha"])
    args.request.write_text(json.dumps(request, sort_keys=True) + "\n", encoding="utf-8")
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
        output.write(f"engine_sha={request['engine_sha']}\n")


def check_recovery(log, required_tests):
    events = {case: [] for case in required_tests}
    with log.open(encoding="utf-8") as stream:
        for line in stream:
            if not line.startswith("{"):
                continue
            event = json.loads(line)
            case = event.get("Package"), event.get("Test")
            if case in events and event.get("Action") in {"run", "pass", "skip", "fail"}:
                events[case].append(event["Action"])
    for (package, test), actions in sorted(events.items()):
        require(actions == ["run", "pass"], f"mandatory recovery test {package}/{test}: {actions}")
    return {f"{package}/{test}": "pass" for package, test in sorted(required_tests)}


def go(cwd, env, args, limit, log=None):
    command = ["go", *args]
    print("+", " ".join(command), flush=True)
    if log is None:
        return subprocess.check_output(command, cwd=cwd, env=env, timeout=limit, text=True)
    with log.open("w", encoding="utf-8") as output:
        output.write("+ " + " ".join(command) + "\n")
        output.flush()
        with subprocess.Popen(command, cwd=cwd, env=env, stdout=output, stderr=subprocess.STDOUT,
                              start_new_session=True) as process:
            try:
                status = process.wait(timeout=limit)
            finally:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    require(status == 0, f"{command[1]} failed with status {status}, see {log.name}")


def go_environment():
    env = os.environ.copy()
    for credential in ("GITHUB_TOKEN", "GH_TOKEN", "ACTIONS_RUNTIME_TOKEN", "QUALIFICATION_READ_TOKEN"):
        env.pop(credential, None)
    env.update(GOWORK="off", GOENV="off", GOTOOLCHAIN="local", GOPRIVATE="", GONOPROXY="", GONOSUMDB="",
               GOPROXY="https://proxy.golang.org", GOSUMDB="sum.golang.org")
    return env


def check_module(selected, mode, version, engine):
    require(selected.get("Path") == MODULE, "unresolved TreeDB module")
    replacement = selected.get("Replace")
    if mode == "candidate":
        require(isinstance(replacement, dict) and not replacement.get("Version")
                and replacement.get("Dir") and Path(replacement["Dir"]).resolve() == engine,
                "selected TreeDB replacement is outside pinned checkout")
    else:
        require(replacement is None and selected.get("Version") == version,
                "resolved TreeDB module version or replacement differs from request")


def check_download(downloaded, version, sha):
    origin = downloaded.get("Origin", {})
    require(downloaded.get("Path") == MODULE and downloaded.get("Version") == version
            and downloaded.get("Sum", "").startswith("h1:") and origin.get("Hash") == sha
            and origin.get("VCS") == "git" and origin.get("URL") == ENGINE_URL.removesuffix(".git")
            and origin.get("Ref") == f"refs/tags/{version}",
            "downloaded module origin or checksum differs from pinned engine")


def run_suite(args, request):
    require(git(args.cluster, "rev-parse", "HEAD") == request["cluster_sha"], "wrong cluster checkout")
    require(git(args.engine, "rev-parse", "HEAD") == request["engine_sha"], "wrong engine checkout")
    require(not git(args.engine, "status", "--porcelain", "--untracked-files=normal"), "engine checkout is dirty")
    github = args.engine / ".github"
    policy_sha = hashlib.sha256((github / "release-policy.json").read_bytes()).hexdigest()
    require(policy_sha == request["policy_sha256"], "engine policy bytes do not match request")
    contract = runpy.run_path(str(github / "release" / "a" / "contract.py"))
    contract["check_request"](request, policy_sha)

    args.out.mkdir(parents=True, exist_ok=False)
    evidence = {"mode": args.mode, "tests": {}, "module": {"engine_sha": request["engine_sha"]}}
    tests = evidence["tests"]
    env = go_environment()
    with tempfile.TemporaryDirectory(prefix="treedb-cluster-qualify-") as temp:
        temp = Path(temp)
        work = temp / "cluster"
        work.mkdir()
        scratch = temp / "scratch"
        scratch.mkdir()
        env["TMPDIR"] = str(scratch)
        archive = temp / "cluster.tar"
        with archive.open("wb") as output:
            subprocess.run(["git", "-C", str(args.cluster), "archive", "HEAD"], check=True, stdout=output, timeout=45)
        subprocess.run(["tar", "-xf", str(archive), "-C", str(work)], check=True, timeout=45)
        try:
            module = json.loads(go(work, env, ["mod", "edit", "-json"], 30))
            require(not module.get("Replace"), "cluster source already has a replacement")
            version = request["module_versions"]["engine"]
            if args.mode == "candidate":
                go(work, env, ["mod", "edit", f"-replace={MODULE}={args.engine}"], 30)
                go(work, env, ["mod", "tidy"], 180, args.out / "tidy.log")
            else:
                require(isinstance(version, str) and re.fullmatch(TAG, version), "released mode needs a stable engine tag")
                tag_ref = f"refs/tags/{version}"
                lines = subprocess.check_output(["git", "ls-remote", "--exit-code", ENGINE_URL,
                                                 tag_ref, f"{tag_ref}^{{}}"], text=True, timeout=45)
                check_tag(lines, version, request["engine_sha"])
            # TestMain also builds its child binaries. Keep its module graph read-only.
            env["GOFLAGS"] = (env.get("GOFLAGS", "").strip() + " -mod=readonly").strip()
            selected = json.loads(go(work, env, ["list", "-m", "-json", MODULE], 180))
            check_module(selected, args.mode, version, args.engine)
            evidence["module"]["selected_version"] = selected.get("Version")
            if args.mode == "released":
                go(work, env, ["mod", "tidy", "-diff"], 180, args.out / "tidy.log")
                downloaded = json.loads(go(work, env, ["mod", "download", "-json", f"{MODULE}@{version}"], 180))
                check_download(downloaded, version, request["engine_sha"])
                evidence["module"]["sum"] = downloaded["Sum"]

            go(work, env, ["vet", "-trimpath", "./..."], 720, args.out / "vet.log")
            tests["vet"] = "pass"
            race_log = args.out / "race.jsonl"
            go(work, dict(env, CGO_ENABLED="1"),
               ["test", "-json", "-trimpath", "-race", "-count=1", "-timeout=8m", "./..."], 900, race_log)
            tests["race"] = "pass"
            tests.update(check_recovery(race_log, REQUIRED_TESTS))
            tests["cluster-recovery"] = "pass"
            go(work, dict(env, CGO_ENABLED="0"), ["build", "-trimpath", "./..."], 720, args.out / "build.log")
            tests["pure-go-build"] = "pass"
        except (ValueError, OSError, KeyError, subprocess.SubprocessError) as error:
            evidence["error"] = str(error)
            raise
        finally:
            (args.out / "evidence.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["prepare", "run"])
    parser.add_argument("--request", type=Path, required=True)
    parser.add_argument("--cluster", type=Path, required=True)
    parser.add_argument("--mode", choices=["candidate", "released"])
    parser.add_argument("--engine", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    try:
        args.cluster = args.cluster.resolve()
        if args.command == "prepare":
            prepare(args)
        else:
            require(args.mode and args.engine and args.out, "run requires --mode, --engine and --out")
            args.engine = args.engine.resolve()
            args.out = args.out.resolve()
            request = read_request(args.request.read_text())
            check_workflow(args.cluster, request, os.environ)
            run_suite(args, request)
    except (ValueError, OSError, KeyError, TypeError, AttributeError, subprocess.SubprocessError) as error:
        print(f"cluster qualification: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
