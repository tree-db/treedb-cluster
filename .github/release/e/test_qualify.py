import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from qualify import (
    CLUSTER,
    MODULE,
    WORKFLOW_REF,
    QualificationError,
    check_download,
    check_module,
    check_recovery,
    check_tag,
    check_workflow,
    read_request,
)

PACKAGE = f"github.com/{CLUSTER}/loglet/safekeeper"
RESTART = "TestSafekeeper_DiskWAL_EndToEnd_RestartCompactReopen"
REQUIRED = {(PACKAGE, RESTART)}
SHA = "a" * 40
VERSION = "v0.1.23"


class RecoveryTest(unittest.TestCase):
    def results(self, actions):
        events = [{"Package": PACKAGE, "Test": RESTART, "Action": action} for action in actions]
        events.append({"Package": PACKAGE, "Action": "pass"})
        with tempfile.TemporaryDirectory() as scratch:
            log = Path(scratch) / "race.jsonl"
            log.write_text("+ go test -race\n" + "\n".join(map(json.dumps, events)) + "\n")
            return check_recovery(log, REQUIRED)

    def test_green_race_command_with_skipped_restart(self):
        with self.assertRaisesRegex(QualificationError, RESTART):
            self.results(["run", "skip"])

    def test_missing_duplicated_or_failed_recovery_case(self):
        for actions in ([], ["run", "pass", "run", "pass"], ["run", "fail"], ["pass"]):
            with self.subTest(actions=actions), self.assertRaisesRegex(QualificationError, RESTART):
                self.results(actions)

    def test_recovery_pass_requires_run_and_pass_event(self):
        self.assertEqual(self.results(["run", "pass"]), {f"{PACKAGE}/{RESTART}": "pass"})


class PinsTest(unittest.TestCase):
    def setUp(self):
        self.engine = Path("/isolated/engine")
        self.request = {
            "schema_version": 1, "cluster_sha": SHA, "engine_sha": "b" * 40,
            "consumer_shas": {"cluster": SHA}, "policy_sha256": "c" * 64,
        }
        self.env = {
            "GITHUB_REPOSITORY": CLUSTER, "GITHUB_WORKFLOW_REF": WORKFLOW_REF,
            "GITHUB_REF": "refs/heads/main", "GITHUB_EVENT_NAME": "workflow_dispatch",
            "GITHUB_SHA": SHA, "GITHUB_WORKFLOW_SHA": SHA,
        }

    def test_request_rejects_wrong_or_duplicate_cluster_sha(self):
        require_request = dict(self.request, consumer_shas={"cluster": "e" * 40})
        with self.assertRaisesRegex(QualificationError, "consumer SHA"):
            read_request(json.dumps(require_request))
        with self.assertRaisesRegex(QualificationError, "duplicate JSON key"):
            read_request('{"engine_sha":"first","engine_sha":"second"}')

    def test_dispatch_requires_exact_source_and_workflow(self):
        with patch("qualify.git", return_value=SHA):
            check_workflow(Path("cluster"), self.request, self.env)
            for key, wrong in (("GITHUB_REF", "refs/heads/topic"), ("GITHUB_WORKFLOW_SHA", "e" * 40),
                               ("GITHUB_SHA", "e" * 40), ("GITHUB_EVENT_NAME", "pull_request")):
                with self.subTest(key=key), self.assertRaises(QualificationError):
                    check_workflow(Path("cluster"), self.request, dict(self.env, **{key: wrong}))
        with patch("qualify.git", return_value="e" * 40), self.assertRaisesRegex(QualificationError, "checkout"):
            check_workflow(Path("cluster"), self.request, self.env)

    def test_resolved_replacement_is_exact_in_candidate_mode(self):
        selected = {"Path": MODULE, "Version": VERSION, "Replace": {"Dir": str(self.engine)}}
        check_module(selected, "candidate", VERSION, self.engine)
        with self.assertRaisesRegex(QualificationError, "outside pinned checkout"):
            check_module(selected, "candidate", VERSION, Path("/other/engine"))

    def test_released_mode_requires_version_and_no_replacement(self):
        selected = {"Path": MODULE, "Version": VERSION}
        check_module(selected, "released", VERSION, self.engine)
        with self.assertRaisesRegex(QualificationError, "version or replacement"):
            check_module(selected, "released", "v0.1.22", self.engine)
        selected["Replace"] = {"Dir": str(self.engine)}
        with self.assertRaisesRegex(QualificationError, "version or replacement"):
            check_module(selected, "released", VERSION, self.engine)

    def test_lightweight_or_peeled_tag_must_resolve_to_engine(self):
        tag = f"refs/tags/{VERSION}"
        check_tag(f"{SHA}\t{tag}\n", VERSION, SHA)
        check_tag(f"{'d' * 40}\t{tag}\n{SHA}\t{tag}^{{}}\n", VERSION, SHA)
        with self.assertRaisesRegex(QualificationError, "does not resolve"):
            check_tag(f"{SHA}\t{tag}\n{'d' * 40}\t{tag}^{{}}\n", VERSION, SHA)

    def test_proxy_module_must_match_public_tag_and_commit(self):
        downloaded = {
            "Path": MODULE, "Version": VERSION, "Sum": "h1:fixture",
            "Origin": {"VCS": "git", "URL": "https://github.com/tree-db/treedb",
                       "Hash": SHA, "Ref": f"refs/tags/{VERSION}"},
        }
        check_download(downloaded, VERSION, SHA)
        downloaded["Origin"]["Hash"] = "d" * 40
        with self.assertRaisesRegex(QualificationError, "origin or checksum"):
            check_download(downloaded, VERSION, SHA)
