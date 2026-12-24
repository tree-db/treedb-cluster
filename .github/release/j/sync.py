"""Reconcile a qualified engine release without moving an existing tag."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

ENGINE = "tree-db/treedb"
REPO = "tree-db/treedb-distributed"
LEGACY_REPOS = {"v0.1.0": "tree-db/treedb-cluster"}
KEY = "cluster"
SLOTS = ("cluster-engine",)
CONTRACT = "180fc0a998983ecbada3f16d6239fe227afd456b5de6a375a3581f842bdc1bdd"
TAG = r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def stable(tag):
    match = re.fullmatch(TAG, tag)
    require(match, "stable semver required")
    return tuple(map(int, match.groups()))


def patch(last, first):
    if last is None:
        require(stable(first)[0] <= 1, "incompatible Go module major version")
        return first
    major, minor, number = stable(last)
    require(major <= 1, "incompatible Go module major version")
    return f"v{major}.{minor}.{number + 1}"


def plan(enabled, sha, target, actual, expected):
    require(enabled is True, "release held")
    require(target is None or target == sha, "tag collision")
    require(expected and (target or not actual), "invalid publication")
    require(all(expected.get(name) == value and value for name, value in actual.items()),
            "published asset conflict")
    return target is None, sorted(expected.keys() - actual.keys())


def protected(rulesets, app):
    create = fixed = redacted = False
    expected = [{"actor_id":app, "actor_type":"Integration", "bypass_mode":"always"}]
    for rule in rulesets:
        if (rule.get("target") != "tag" or rule.get("enforcement") != "active" or
                rule.get("conditions", {}).get("ref_name") != {"include":["refs/tags/v*"], "exclude":[]}):
            continue
        types = {r["type"] for r in rule["rules"]}
        if "bypass_actors" in rule:
            actors = rule["bypass_actors"]
            create |= ("creation" in types and actors == expected)
            fixed |= {"deletion", "update"} <= types and actors == []
        else:
            # GitHub omits bypass_actors for administration:read tokens; keep
            # strict target/enforcement/conditions/rule checks, require separate
            # creation and immutable rulesets, and verify bypass_actors via the
            # owner/runbook gate.
            require(not ("creation" in types and ({"deletion", "update"} & types)),
                    "combined creation and immutable tag ruleset requires visible bypass_actors")
            redacted = True
            create |= "creation" in types
            fixed |= {"deletion", "update"} <= types
    require(app > 0 and create and fixed, "missing exclusive creation or immutable tag protections")
    if redacted:
        print("Note: ruleset bypass_actors omitted by administration:read token; verify via owner/runbook gate", flush=True)


def command(*args, data=None, cwd=None):
    return subprocess.check_output(args, input=data, timeout=180, cwd=cwd)


def api(repo, path, body=None, optional=False):
    # Only a confirmed 404 can mean absent. Never interpret rate limits as a missing tag.
    args = ["gh", "api", "--hostname", "github.com", f"repos/{repo}/{path}"]
    if body is not None:
        args.extend(["--input", "-"])
    result = subprocess.run(args, input=json.dumps(body).encode() if body is not None else None,
                            stdout=subprocess.PIPE, timeout=60)
    if result.returncode and optional and json.loads(result.stdout).get("status") == "404":
        return None
    result.check_returncode()
    return json.loads(result.stdout)


def target(repo, tag):
    stable(tag)
    ref = api(repo, f"git/ref/tags/{tag}", optional=True)
    if ref is None:
        return None
    require(ref["ref"] == f"refs/tags/{tag}" and ref["object"]["type"] == "commit",
            "unexpected tag type")
    return ref["object"]["sha"]


def releases(repo):
    for page in range(1, 11):
        batch = api(repo, f"releases?per_page=100&page={page}")
        for release in batch:
            if not release["draft"] and not release["prerelease"] and re.fullmatch(TAG, release["tag_name"]):
                yield release
        if len(batch) < 100:
            return
    raise ValueError("release scan exceeds bound")


def asset(repo, release, name):
    files = [f for f in release["assets"] if f["name"] == name]
    require(len(files) == 1 and files[0]["state"] == "uploaded", f"missing asset {name}")
    f = files[0]
    require(0 < f["size"] <= 256 * 1024 * 1024, "invalid asset size")
    content = command("gh", "api", "--hostname", "github.com", "-H", "Accept: application/octet-stream",
                      f"repos/{repo}/releases/assets/{int(f['id'])}")
    require(len(content) == f["size"] and f["digest"] == "sha256:" + sha256(content),
            "release digest mismatch")
    return content


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def guard(repair_tag=None):
    require(os.environ["GITHUB_REPOSITORY"] == REPO and os.environ["GITHUB_REF"] == "refs/heads/main"
            and os.environ["GITHUB_WORKFLOW_SHA"] == os.environ["GITHUB_SHA"], "stale workflow or wrong repository")
    sha = os.environ["GITHUB_SHA"]
    main = api(REPO, "commits/main")["sha"]
    if main != sha:
        require(repair_tag and int(os.environ.get("GITHUB_RUN_ATTEMPT", "1")) > 1
                and target(REPO, repair_tag) == sha
                and api(REPO, f"compare/{sha}...{main}")["merge_base_commit"]["sha"] == sha,
                "main advanced outside a pinned tag repair")
    require(api(REPO, "actions/variables/TREEDB_RELEASE_ENABLED")["value"] == "true", "release held")


def protections(repair_tag):
    guard(repair_tag)
    index = api(REPO, "rulesets?per_page=100")
    require(len(index) < 100, "truncated ruleset listing")
    protected([api(REPO, f"rulesets/{int(r['id'])}") for r in index
               if r["target"] == "tag" and r["source"] == REPO], int(os.environ["WRITER_ID"]))


def verifier(sha, directory):
    require(re.fullmatch("[0-9a-f]{40}", sha), "invalid source")
    def read(path):
        return command("gh", "api", "--hostname", "github.com", "-H",
                       "Accept: application/vnd.github.raw+json",
                       f"repos/{ENGINE}/contents/.github/{path}?ref={sha}")
    code = read("release/a/contract.py")
    require(sha256(code) == CONTRACT, "review and repin upstream contract")
    path = directory / "contract.py"
    path.write_bytes(code)
    import importlib.util
    spec = importlib.util.spec_from_file_location("release_contract", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    policy = read("release-policy.json")
    return module, module.parse_json(policy), sha256(policy)


@contextmanager
def reader():
    previous = os.environ["GH_TOKEN"]
    os.environ["GH_TOKEN"] = os.environ["QUALIFICATION_READ_TOKEN"]
    try:
        yield
    finally:
        os.environ["GH_TOKEN"] = previous


@reader()
def proof(release, directory):
    tag = release["tag_name"]
    sha = target(ENGINE, tag)
    c, policy, digest = verifier(sha, directory)
    bundle = c.parse_json(asset(ENGINE, release, "release-proof.json"))
    original = bundle["request"]
    c.check_request(original, digest)
    require(original["engine_sha"] == sha and original["module_versions"]["engine"] == tag,
            "engine tag and request disagree")
    for phase in ("pre-tag", "post-tag"):
        result = c.verify(policy, phase, original, bundle["runs"], c.GitHub())
        require(result["passed"], str(result["errors"]))
    return c, policy, original, bundle["runs"]["consumer-cold"]


def interrupted(release):
    match = re.fullmatch(r"Qualified against TreeDB (v[0-9]+\.[0-9]+\.[0-9]+)\.", release.get("body") or "")
    return match[1] if match else None


def outstanding(requested):
    if requested:
        stable(requested)
    completed = {}
    previous = None
    for release in releases(REPO):
        tag = release["tag_name"]
        previous = max([previous, tag], key=stable) if previous else tag
        if not any(f["name"] == "release-manifest.json" for f in release["assets"]):
            engine = interrupted(release)
            if engine:
                stable(engine)
                require(engine not in completed, "duplicate partial release")
                completed[engine] = release
            continue
        manifest = json.loads(asset(REPO, release, "release-manifest.json"))
        allowed_repos = {REPO}
        if tag in LEGACY_REPOS:
            allowed_repos.add(LEGACY_REPOS[tag])
        require(manifest["repository"] in allowed_repos and manifest["tag"] == tag
                and manifest["commit"] == target(REPO, tag), "conflicting downstream manifest")
        engine = manifest["request"]["module_versions"]["engine"]
        stable(engine)
        require(engine not in completed, "duplicate downstream release")
        completed[engine] = release
    pending = []
    with reader():
        upstream = list(releases(ENGINE))
    for release in upstream:
        tag = release["tag_name"]
        if requested and tag != requested:
            continue
        if not any(f["name"] == "release-proof.json" for f in release["assets"]):
            require(not requested, "engine qualification missing")
            continue
        if tag in completed:
            # Only a fully populated receipt can terminate reconciliation.
            if any(f["name"] == "publication.json" for f in completed[tag]["assets"]):
                if successful(completed[tag]):
                    continue
        pending.append(release)
    if requested and not pending:
        require(requested in completed, "requested stable engine release unavailable")
    return min(pending, key=lambda r: stable(r["tag_name"]), default=None), previous, completed


def records(release):
    return {f["name"] for f in release["assets"]
            if re.fullmatch(r"publication(?:-[1-9][0-9]*-[1-9][0-9]*)?\.json", f["name"])}


def successful(release):
    for name in sorted(records(release)):
        info = audit(release, name)
        publisher = int(info["publisher"])
        require(name in ("publication.json", f"publication-{publisher}-{info['attempt']}.json"),
                "incorrect recovery identity")
        run = api(REPO, f"actions/runs/{publisher}")
        require(run["head_sha"] == target(REPO, release["tag_name"])
                and run["path"] == ".github/workflows/sync-treedb.yml", "wrong publication source")
        if run["conclusion"] == "success" and run["run_attempt"] == info["attempt"]:
            return True
    return False


def audit(release, name):
    receipt = json.loads(asset(REPO, release, name))
    manifest = asset(REPO, release, "release-manifest.json")
    require(receipt["manifest_sha256"] == sha256(manifest), "unverified release manifest")
    require(set(receipt["assets"]) | records(release) == {f["name"] for f in release["assets"]},
            "incomplete release inventory")
    for name, digest in receipt["assets"].items():
        require(sha256(asset(REPO, release, name)) == digest, "published bytes changed")
    require(receipt["assets"]["release-manifest.json"] == sha256(manifest), "manifest changed")
    return receipt


def version_order(v):
    return (*stable(v.split("-", 1)[0]), "-" not in v)


def pins():
    return {"treedb.dev": "engine"}


def modules(request):
    original = json.loads(command("go", "mod", "edit", "-json"))
    require(not original.get("Replace"), "unexpected replace directive")
    current = {r["Path"]:r["Version"] for r in original["Require"]}
    for module, key in pins().items():
        tag = request["module_versions"][key]
        stable(tag)
        require(version_order(current[module]) <= version_order(tag), "dependency downgrade")
        command("go", "mod", "edit", f"-require={module}@{tag}")
    command("go", "mod", "tidy")
    result = json.loads(command("go", "mod", "edit", "-json"))
    require(not result.get("Replace"), "leaked replacement")
    def fixed(doc):
        return {**doc, "Require": [r for r in doc["Require"] if not r.get("Indirect") and r["Path"] not in pins()]}
    require(fixed(result) == fixed(original), "unrelated direct dependency or module edit")
    command("go", "mod", "tidy", "-diff")
    for module, key in pins().items():
        selected = json.loads(command("go", "list", "-mod=readonly", "-m", "-json", module))
        require(selected["Version"] == request["module_versions"][key] and "Replace" not in selected,
                "unexpected effective version")
    changes = command("git", "status", "--porcelain").decode().splitlines()
    require(all(line in (" M go.mod", " M go.sum") for line in changes), "unexpected worktree change")
    return bool(changes)


def propose(tag):
    branch = f"automation/treedb-{tag}"
    head = f"tree-db:{branch}"
    prs = api(REPO, f"pulls?state=open&head={head}&base=main")
    title = f"Update TreeDB to {tag}"
    if not prs:
        command("git", "switch", "-c", branch)
        command("git", "add", "go.mod", "go.sum")
        command("git", "-c", "user.name=TreeDB sync", "-c", "user.email=sync@treedb.dev",
                "commit", "-m", title)
        payload = command("gh", "auth", "token").strip()
        import base64
        auth = base64.b64encode(b"x-access-token:" + payload).decode()
        env = dict(os.environ, GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="http.https://github.com/.extraheader",
                   GIT_CONFIG_VALUE_0="AUTHORIZATION: basic " + auth)
        prior = api(REPO, f"git/ref/heads/{branch}", optional=True)
        if prior:
            commit = api(REPO, f"git/commits/{prior['object']['sha']}")
            require(commit["tree"]["sha"] == command("git","rev-parse","HEAD^{tree}").decode().strip()
                    and [p["sha"] for p in commit["parents"]] == [os.environ["GITHUB_SHA"]],
                    "unexpected topic branch, review manually")
        else:
            subprocess.run(["git", "push", "origin", f"HEAD:refs/heads/{branch}"], env=env, timeout=120, check=True)
        prs = [api(REPO, "pulls", {"base":"main", "head":branch, "title":title,
                                   "body":"Review the module pins and required CI before merging. Reconciliation resumes on main."})]
    require(len(prs) == 1 and prs[0]["head"]["repo"]["full_name"] == REPO, "ambiguous update PR")
    print("Waiting for reviewed merge", prs[0]["html_url"])
    # Never use the CLI merge fallback, which could merge immediately.
    if os.getenv("REVIEWED_AUTO_MERGE") == "true" and not prs[0].get("auto_merge"):
        require(api(REPO, "branches/main")["protected"], "main must require reviewed updates")
        query = "mutation($id:ID!){enablePullRequestAutoMerge(input:{pullRequestId:$id,mergeMethod:SQUASH}){clientMutationId}}"
        command("gh","api","graphql","-f","query="+query,"-f","id="+prs[0]["node_id"])


def qualify(c, policy, request, prior=None):
    runs = {}
    by_workflow = {}
    for slot in SLOTS:
        workflow = policy["slots"][slot]["workflow"]
        if workflow not in by_workflow:
            if prior:
                run_id = prior[slot]["run_id"]
            else:
                response = api(REPO, f"actions/workflows/{workflow}/dispatches",
                               {"ref":"main", "return_run_details":True,
                                "inputs":{"mode":"released", "request":json.dumps(request)}})
                run_id = response["workflow_run_id"]
            require(c.positive(run_id), "dispatch correlation missing")
            by_workflow[workflow] = run_id
            print(f"https://github.com/{REPO}/actions/runs/{run_id}", flush=True)
        runs[slot] = {"run_id":by_workflow[workflow], "run_attempt":1}
    deadline = time.monotonic() + 2400
    for run_id in by_workflow.values():
        while True:
            status = api(REPO, f"actions/runs/{run_id}")
            require(status["head_sha"] == os.environ["GITHUB_SHA"] and status["run_attempt"] == 1,
                    "qualification source changed")
            if status["status"] == "completed":
                require(status["conclusion"] == "success", "qualification failed")
                break
            require(time.monotonic() < deadline, "qualification timeout")
            time.sleep(30)
    github = c.GitHub()
    for slot, pin in runs.items():
        c.verify_slot(dict(policy["slots"][slot], mode="released", run_conclusions=["success"]),
                      pin, request, slot, github, policy)
    return runs


def snapshot(original, previous, completed):
    r = json.loads(json.dumps(original))
    sha = os.environ["GITHUB_SHA"]
    r["consumer_shas"][KEY] = sha
    r["cluster_sha"] = r["consumer_shas"]["cluster"]
    tag = original["module_versions"]["engine"]
    existing = completed.get(tag)
    r["module_versions"][KEY] = (existing["tag_name"] if existing else
                                  patch(previous, os.environ.get("FIRST_STABLE", "")))
    require(not existing or target(REPO, existing["tag_name"]) == sha, "resume on original commit only")
    return r


def prepare(folder):
    guard()
    engine, previous, completed = outstanding(os.environ.get("ENGINE_TAG", ""))
    if not engine:
        print("No outstanding release")
        return
    c, policy, original, cold = proof(engine, folder)
    request = snapshot(original, previous, completed)
    c.check_request(request, original["policy_sha256"])
    if modules(request):
        guard()
        propose(engine["tag_name"])
        return
    pins = qualify(c, policy, request)
    pins["consumer-cold"] = cold
    guard()
    c.write({"request":request, "runs":pins}, folder / "ready.json")
    with open(os.environ["GITHUB_OUTPUT"], "a") as handle:
        print("ready=true", file=handle)


def publish(folder):
    ready = json.loads((folder / "ready.json").read_bytes())
    request = ready["request"]
    protections(request["module_versions"][KEY])
    engine_tag = request["module_versions"]["engine"]
    engine, previous, completed = outstanding(engine_tag)
    require(engine, "this engine is already published")
    c, policy, original, cold = proof(engine, folder)
    require(request == snapshot(original, previous, completed), "release plan changed")
    runs = qualify(c, policy, request, ready["runs"])
    runs["consumer-cold"] = cold
    require(runs == ready["runs"], "qualification pins changed")
    sha = os.environ["GITHUB_SHA"]
    tag = request["module_versions"][KEY]
    stable(tag)
    result = folder / "result"
    result.mkdir()
    manifest = {"schema_version":1, "request":request, "repository":REPO, "commit":sha, "tag":tag}
    c.write(manifest, result / "release-manifest.json")
    outputs = {p.name:sha256(p.read_bytes()) for p in result.iterdir()}
    publication = {"schema_version":1, "manifest_sha256":outputs["release-manifest.json"],
                   "assets":outputs.copy(), "runs":runs, "publisher":int(os.environ["GITHUB_RUN_ID"]),
                   "attempt":int(os.environ["GITHUB_RUN_ATTEMPT"])}
    metadata = folder / "publication.json"
    existing = api(REPO, f"releases/tags/{tag}", optional=True)
    if existing:
        require(not existing["draft"] and not existing["prerelease"] and interrupted(existing) == engine_tag,
                "release collision")
    if existing and records(existing):
        for record in records(existing):
            require(audit(existing, record)["assets"] == publication["assets"], "prior asset conflict")
            outputs[record] = sha256(asset(REPO, existing, record))
        metadata = folder / f"publication-{publication['publisher']}-{publication['attempt']}.json"
    c.write(publication, metadata)
    outputs[metadata.name] = sha256(metadata.read_bytes())
    actual = {} if not existing else {f["name"]:sha256(asset(REPO, existing, f["name"]))
                                     for f in existing["assets"]}
    create, missing = plan(True, sha, target(REPO, tag), actual, outputs)
    protections(tag)
    if create:
        api(REPO, "git/refs", {"ref":f"refs/tags/{tag}", "sha":sha})
    require(target(REPO, tag) == sha, "tag verification failed")
    if existing is None:
        protections(tag)
        api(REPO, "releases", {"tag_name":tag, "target_commitish":sha, "name":tag,
                              "body":f"Qualified against TreeDB {engine_tag}."})
    verify_proxy(tag, sha)
    for name in sorted(missing, key=lambda n:n == metadata.name):
        protections(tag)
        path = metadata if name == metadata.name else result / name
        command("gh", "release", "upload", tag, str(path), "-R", REPO)
    release = api(REPO, f"releases/tags/{tag}")
    require(not release["draft"] and not release["prerelease"] and target(REPO, tag) == sha,
            "release identity differs")
    audit(release, metadata.name)
    require(asset(REPO, release, metadata.name) == metadata.read_bytes(), "publisher receipt changed")
    c.write(request, folder / "request.json")
    c.write({"mode":"released", "tests":{"release-outputs":"pass"}, "runs":runs,
             "url":release["html_url"]}, result / "evidence.json")
    args = ["receipt", "--request", str(folder / "request.json"), "--tree-sha",
            command("git", "rev-parse", "HEAD^{tree}").decode().strip(), "--slot", KEY + "-release",
            "--out", str(result / "receipt.json")]
    for path in result.iterdir():
        args.extend(["--artifact", str(path)])
    command(sys.executable, "-B", str(folder / "contract.py"), *args)
    print(release["html_url"])


def verify_proxy(tag, sha):
    for delay in (0, 10, 30, 60):
        time.sleep(delay)
        try:
            module = json.loads(command("go", "mod", "download", "-json", f"github.com/{REPO}@{tag}"))
        except subprocess.CalledProcessError:
            continue
        require(module["Version"] == tag and module["Origin"]["Hash"] == sha and module["Sum"],
                "published module mismatch")
        return
    raise ValueError("module unavailable after bounded proxy retries")


if __name__ == "__main__":
    {"prepare":prepare, "publish":publish}[sys.argv[1]](Path(os.environ["RUNNER_TEMP"]))
