"""Regression tests for the source evidence accepted by release_verify."""

import unittest

from release_verify import MODULE, select_source_ci

SHA = "a" * 40


def example(**fields):
    return {
        "id": 1, "head_sha": SHA, "head_branch": "main",
        "name": "check-build-test", "path": ".github/workflows/ci.yml",
        "repository": {"full_name": MODULE}, "head_repository": {"full_name": MODULE},
        "event": "workflow_dispatch", "actor": {"login": MODULE.split("/")[0]},
        "status": "completed", "conclusion": "success", **fields,
    }


class SourceEvidence(unittest.TestCase):
    def test_main_dispatch_on_fork(self):
        run = example()
        self.assertEqual(select_source_ci([run], SHA), run)

    def test_push_has_priority(self):
        push = example(event="push")
        self.assertEqual(select_source_ci([example(id=2), push], SHA), push)

    def test_never_replace_a_failed_push(self):
        with self.assertRaisesRegex(AssertionError, "incomplete or failed"):
            select_source_ci([example(event="push", conclusion="failure"), example(id=2)], SHA)

    def test_require_latest_result(self):
        for kind in ["push", "workflow_dispatch"]:
            for outcome in [{"status": "in_progress"}, {"conclusion": "failure"},
                            {"conclusion": "cancelled"}]:
                with self.subTest(kind=kind, outcome=outcome):
                    with self.assertRaisesRegex(AssertionError, "incomplete or failed"):
                        select_source_ci([example(event=kind, id=2, **outcome),
                                          example(event=kind)], SHA)

    def test_reject_unrelated_evidence(self):
        for fields in [
            {"head_sha": "b" * 40}, {"head_branch": "experiment"},
            {"name": "verify-published-release"}, {"path": ".github/workflows/copy.yml"},
            {"repository": {"full_name": "other/repo"}}, {"head_repository": None},
            {"head_repository": {"full_name": "other/repo"}}, {"actor": None},
            {"actor": {"login": "other"}}, {"event": "pull_request"},
        ]:
            with self.subTest(fields=fields):
                with self.assertRaisesRegex(AssertionError, "no source CI"):
                    select_source_ci([example(**fields)], SHA)


if __name__ == "__main__":
    unittest.main()
