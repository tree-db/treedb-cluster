import json
from unittest.mock import patch
import unittest
import sync

A = "a" * 40
B = "b" * 40


class Reconcile(unittest.TestCase):
    def test_repair_after_main_moves(self):
        env = dict(GITHUB_REPOSITORY=sync.REPO, GITHUB_REF="refs/heads/main",
                   GITHUB_SHA=A, GITHUB_WORKFLOW_SHA=A, GITHUB_RUN_ATTEMPT="2")
        responses = {"commits/main": {"sha": B}, f"compare/{A}...{B}": {"merge_base_commit": {"sha": A}},
                     "actions/variables/TREEDB_RELEASE_ENABLED": {"value": "true"}}
        with patch.dict(sync.os.environ, env), patch.object(sync, "api", side_effect=lambda _, p: responses[p]), \
                patch.object(sync, "target", return_value=A) as tag:
            sync.guard("v0.1.0")
            with self.assertRaises(ValueError):
                sync.guard()
            for wrong in (None, B):
                tag.return_value = wrong
                with self.assertRaises(ValueError):
                    sync.guard("v0.1.0")
            tag.return_value = A
            sync.os.environ["GITHUB_RUN_ATTEMPT"] = "1"
            with self.assertRaises(ValueError):
                sync.guard("v0.1.0")

    def test_held_even_on_retry(self):
        for target in (None, A):
            with self.assertRaises(ValueError):
                sync.plan(False, A, target, {}, {"file": A})

    def test_duplicate_and_partial(self):
        assets = {"archive": A, "manifest": B}
        self.assertEqual(sync.plan(True, A, A, assets, assets), (False, []))
        self.assertEqual(sync.plan(True, A, A, {"archive": A}, assets), (False, ["manifest"]))
        self.assertEqual(sync.plan(True, A, None, {}, assets), (True, ["archive", "manifest"]))

    def test_conflicts(self):
        for target, actual in ((B, {}), (A, {"extra": A}), (A, {"asset": B}), (None, {"asset": A})):
            with self.assertRaises(ValueError):
                sync.plan(True, A, target, actual, {"asset": A})

    def test_versions(self):
        self.assertEqual(sync.patch(None, "v0.1.0"), "v0.1.0")
        self.assertEqual(sync.patch("v0.2.9", ""), "v0.2.10")
        for tag in ("v0.1.1-rc1", "v01.2.3", "main", "v0.2.1+build"):
            with self.assertRaises(ValueError):
                sync.stable(tag)
        with self.assertRaises(ValueError):
            sync.patch(None, "")

    def test_protection(self):
        def rule(types, actors):
            return {"target":"tag", "enforcement":"active", "bypass_actors":actors,
                    "conditions":{"ref_name":{"include":["refs/tags/v*"], "exclude":[]}},
                    "rules":[{"type": t} for t in types]}
        writer = [{"actor_type":"Integration", "actor_id":10, "bypass_mode":"always"}]
        create = rule(["creation"], writer)
        fixed = rule(["update","deletion"], [])
        sync.protected([create, fixed], 10)
        for bad in ([create], [fixed], [create, rule(["update","deletion"],writer)],
                    [fixed,rule(["creation"], writer * 2)], [fixed,dict(create,enforcement="evaluate")]):
            with self.assertRaises(ValueError):
                sync.protected(bad, 10)
        redacted_create = {k: v for k, v in create.items() if k != "bypass_actors"}
        redacted_fixed = {k: v for k, v in fixed.items() if k != "bypass_actors"}
        sync.protected([redacted_create, redacted_fixed], 10)
        with self.assertRaises(ValueError):
            sync.protected([redacted_create], 10)
        redacted_combined = {k: v for k, v in rule(["creation", "update", "deletion"], []).items() if k != "bypass_actors"}
        with self.assertRaises(ValueError):
            sync.protected([redacted_combined], 10)

    def test_unfinished_release_reserves_version(self):
        release = {"tag_name":"v0.1.0", "body":"Qualified against TreeDB v0.1.2.", "assets":[]}
        self.assertEqual(sync.interrupted(release), "v0.1.2")
        self.assertIsNone(sync.interrupted(dict(release, body="legacy release")))

    def test_proof_absence_blocks_explicit_version(self):
        from unittest.mock import patch
        release = {"tag_name":"v0.1.1","assets":[]}
        with patch("sync.reader", return_value=__import__("contextlib").nullcontext()), patch("sync.releases", side_effect=[[], [release]]):
            with self.assertRaisesRegex(ValueError, "qualification missing"):
                sync.outstanding("v0.1.1")

    def test_repaired_publication(self):
        from unittest.mock import patch
        release = {"tag_name":"v0.1.0", "assets":[{"name":"publication.json"},{"name":"publication-22-1.json"}]}
        def audit(_, name):
            return {"publisher":11 if name == "publication.json" else 22, "attempt":1}
        def run(_, path):
            return {"head_sha":A, "path":".github/workflows/sync-treedb.yml",
                    "conclusion":"success" if path.endswith("/22") else "failure", "run_attempt":1}
        with patch("sync.audit",side_effect=audit), patch("sync.api",side_effect=run), patch("sync.target",return_value=A):
            self.assertTrue(sync.successful(release))
            release["assets"].pop()
            self.assertFalse(sync.successful(release))

    def test_prerelease_order(self):
        self.assertLess(sync.version_order("v0.1.2-0.123-abc"),sync.version_order("v0.1.2"))
        self.assertGreater(sync.version_order("v0.1.3-0.123-abc"),sync.version_order("v0.1.2"))

    def test_legacy_v010_manifest_repository_grandfathered(self):
        manifest_v010 = json.dumps({
            "repository": "tree-db/treedb-cluster",
            "tag": "v0.1.0",
            "commit": A,
            "request": {"module_versions": {"engine": "v0.1.24"}},
        })
        manifest_v011 = json.dumps({
            "repository": "tree-db/treedb-cluster",
            "tag": "v0.1.1",
            "commit": B,
            "request": {"module_versions": {"engine": "v0.1.25"}},
        })
        rel_v010 = {"tag_name": "v0.1.0", "assets": [{"name": "release-manifest.json"}, {"name": "publication.json"}]}
        rel_v011 = {"tag_name": "v0.1.1", "assets": [{"name": "release-manifest.json"}, {"name": "publication.json"}]}
        with patch("sync.reader", return_value=__import__("contextlib").nullcontext()),                 patch("sync.releases", side_effect=[[rel_v010], []]),                 patch("sync.asset", return_value=manifest_v010),                 patch("sync.target", return_value=A):
            pending, prev, completed = sync.outstanding("")
            self.assertIsNone(pending)
            self.assertEqual(prev, "v0.1.0")
            self.assertIn("v0.1.24", completed)
        with patch("sync.reader", return_value=__import__("contextlib").nullcontext()),                 patch("sync.releases", side_effect=[[rel_v011], []]),                 patch("sync.asset", return_value=manifest_v011),                 patch("sync.target", return_value=B):
            with self.assertRaisesRegex(ValueError, "conflicting downstream manifest"):
                sync.outstanding("")
