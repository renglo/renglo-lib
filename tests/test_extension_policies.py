#!/usr/bin/env python3
"""policies_config.json: manifest checks and the extension domain boundary."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth.domain import domain_from_parts  # noqa: E402
from renglo.auth.extension_policies import (  # noqa: E402
    ERROR,
    MANIFEST_NAME,
    WARNING,
    ManifestError,
    build_catalog,
    check_extension,
    check_module,
    errors_in,
    load_manifest,
    main,
    manifest_path_for_workspace,
    validate_manifest,
    validate_statement,
)

WORKSPACE = ROOT.parents[1]


def domain():
    return domain_from_parts(
        "schd",
        handlers=["check_weather", "sync_handlers"],
        blueprints=["schd_jobs", "schd_runs"],
    )


def manifest(*statements, templates=None, types=None):
    body = {
        "policy_templates": templates
        or {"staff": {"description": "Operators", "statements": list(statements)}}
    }
    if types is not None:
        body["types"] = types
    return body


def good(**overrides):
    statement = {
        "sid": "run",
        "effect": "allow",
        "subject": "handler:schd/*",
        "actions": ["handler:run", "handler:result"],
    }
    statement.update(overrides)
    return statement


def messages(problems):
    return [problem.message for problem in problems]


class AcceptedTests(unittest.TestCase):
    def test_a_clean_manifest(self) -> None:
        body = manifest(
            good(),
            {
                "sid": "read",
                "effect": "allow",
                "subject": "collection:schd/schd_*",
                "actions": ["collection:query", "collection:get"],
            },
            {
                "effect": "deny",
                "subject": "collection:schd/schd_runs",
                "actions": ["collection:delete"],
            },
            {"effect": "allow", "subject": "extension:schd", "actions": ["extension:access"]},
        )
        self.assertEqual(validate_manifest(body, domain()), [])

    def test_no_manifest_is_valid(self) -> None:
        self.assertEqual(validate_manifest(None, domain()), [])

    def test_empty_manifest_is_valid(self) -> None:
        self.assertEqual(validate_manifest({}, domain()), [])

    def test_type_wildcard_action(self) -> None:
        self.assertEqual(validate_manifest(manifest(good(actions=["handler:*"])), domain()), [])

    def test_deny_is_allowed_in_templates(self) -> None:
        self.assertEqual(
            validate_manifest(manifest(good(effect="deny", actions=["handler:schedule"])), domain()),
            [],
        )


class BoundaryTests(unittest.TestCase):
    def check(self, **overrides):
        return errors_in(validate_manifest(manifest(good(**overrides)), domain()))

    def test_another_extensions_handler(self) -> None:
        self.assertTrue(self.check(subject="handler:data/batch_handler"))

    def test_every_handler(self) -> None:
        self.assertTrue(self.check(subject="handler:*"))

    def test_every_collection(self) -> None:
        self.assertTrue(self.check(subject="collection:*", actions=["collection:get"]))

    def test_a_collection_of_another_extension(self) -> None:
        self.assertTrue(self.check(subject="collection:data/data_onboardings", actions=["collection:get"]))

    def test_a_collection_the_extension_does_not_ship(self) -> None:
        self.assertTrue(self.check(subject="collection:schd/data_onboardings", actions=["collection:get"]))

    def test_every_collection_of_its_own_is_fine(self) -> None:
        self.assertEqual(self.check(subject="collection:schd/*", actions=["collection:get"]), [])

    def test_the_platform_coordinate_is_not_an_extension(self) -> None:
        self.assertTrue(self.check(subject="collection:_platform/sys_threads", actions=["collection:get"]))

    def test_platform_types_on_its_own_objects(self) -> None:
        # An extension uses the platform for its own stuff: a rule that only
        # affects its handlers, jobs that run its handlers, and so on.
        body = manifest(
            {"effect": "allow", "subject": "job:schd/*", "actions": ["job:list", "job:pause", "job:resume"]},
            {"effect": "allow", "subject": "activity:schd/*", "actions": ["activity:list"]},
            {"effect": "allow", "subject": "heartbeat:schd/*", "actions": ["heartbeat:list"]},
            {"effect": "allow", "subject": "rule:schd/nightly", "actions": ["rule:create", "rule:delete"]},
            {"effect": "allow", "subject": "graph:schd/follows", "actions": ["graph:read"]},
            {"effect": "allow", "subject": "vector:schd/person", "actions": ["vector:read", "vector:write"]},
            {"effect": "allow", "subject": "timeseries:schd/temperature", "actions": ["timeseries:read"]},
            {"effect": "allow", "subject": "thread:schd/person/*", "actions": ["thread:list"]},
            {"effect": "deny", "subject": "rule:schd/*", "actions": ["rule:delete"]},
        )
        self.assertEqual(validate_manifest(body, domain()), [])

    def test_platform_types_on_the_objects_of_somebody_else(self) -> None:
        for subject, action in (
            ("job:data/*", "job:pause"),
            ("rule:data/nightly", "rule:create"),
            ("graph:data/follows", "graph:read"),
            ("vector:data/person", "vector:read"),
            ("thread:data/person/p1", "thread:list"),
        ):
            with self.subTest(subject=subject):
                self.assertTrue(self.check(subject=subject, actions=[action]))

    def test_platform_types_on_everything(self) -> None:
        for subject, action in (
            ("job:*", "job:list"),
            ("rule:*", "rule:delete"),
            ("graph:*", "graph:read"),
            ("vector:*", "vector:manage"),
            ("thread:*", "thread:list"),
            ("job:_platform/*", "job:list"),
        ):
            with self.subTest(subject=subject):
                self.assertTrue(self.check(subject=subject, actions=[action]))

    def test_a_job_of_another_extension_is_refused_for_every_extension(self) -> None:
        other = domain_from_parts("data", blueprints=["data_onboardings"])
        body = manifest({"effect": "allow", "subject": "job:schd/*", "actions": ["job:pause"]})
        self.assertTrue(errors_in(validate_manifest(body, other)))

    def test_access_to_a_different_extension(self) -> None:
        self.assertTrue(self.check(subject="extension:data", actions=["extension:access"]))

    def test_a_template_never_names_an_org_or_portfolio(self) -> None:
        self.assertTrue(
            self.check(subject="irn:res:collection:p1:o1:schd/schd_jobs", actions=["collection:get"])
        )
        self.assertTrue(self.check(org="o1"))
        self.assertTrue(self.check(portfolio="p1"))

    def test_a_deny_is_bound_by_the_same_domain(self) -> None:
        self.assertTrue(self.check(effect="deny", subject="handler:data/*"))


class StatementRuleTests(unittest.TestCase):
    def check(self, statement):
        return validate_statement(statement, "s", build_catalog("schd", None)[0], domain())

    def test_bad_effect(self) -> None:
        self.assertTrue(errors_in(self.check(good(effect="permit"))))
        statement = good()
        del statement["effect"]
        self.assertTrue(errors_in(self.check(statement)))

    def test_missing_subject_and_actions(self) -> None:
        statement = good()
        del statement["subject"]
        self.assertTrue(errors_in(self.check(statement)))
        self.assertTrue(errors_in(self.check(good(actions=[]))))
        self.assertTrue(errors_in(self.check(good(actions="handler:run"))))

    def test_unknown_key(self) -> None:
        self.assertTrue(errors_in(self.check(good(resource="x"))))

    def test_global_wildcard_action_is_refused(self) -> None:
        found = messages(errors_in(self.check(good(actions=["*"]))))
        self.assertTrue(any("not allowed in a template" in text for text in found))

    def test_unknown_action_and_type(self) -> None:
        self.assertTrue(errors_in(self.check(good(actions=["handler:launch"]))))
        self.assertTrue(errors_in(self.check(good(actions=["spaceship:go"]))))

    def test_action_of_another_type(self) -> None:
        found = messages(errors_in(self.check(good(actions=["collection:get"]))))
        self.assertTrue(any("does not belong to subject type" in text for text in found))

    def test_bad_shape(self) -> None:
        self.assertTrue(errors_in(self.check(good(subject="handler:schd"))))

    def test_malformed_subject(self) -> None:
        self.assertTrue(errors_in(self.check(good(subject="nonsense"))))

    def test_not_an_object(self) -> None:
        self.assertTrue(errors_in(self.check("handler:run")))

    def test_document_statement_is_accepted_with_a_warning(self) -> None:
        problems = self.check(good(subject="document:schd/schd_jobs/abc", actions=["document:get"]))
        self.assertEqual(errors_in(problems), [])
        self.assertEqual([problem.level for problem in problems], [WARNING])
        self.assertIn("not enforced yet", problems[0].message)


class TemplateRuleTests(unittest.TestCase):
    def test_empty_template(self) -> None:
        body = manifest(templates={"staff": {"statements": []}})
        self.assertTrue(errors_in(validate_manifest(body, domain())))

    def test_bad_template_name(self) -> None:
        body = manifest(templates={"Staff Member": {"statements": [good()]}})
        self.assertTrue(errors_in(validate_manifest(body, domain())))

    def test_duplicate_sid(self) -> None:
        body = manifest(good(), good())
        found = messages(errors_in(validate_manifest(body, domain())))
        self.assertTrue(any("duplicate sid" in text for text in found))

    def test_unknown_manifest_key(self) -> None:
        body = manifest(good())
        body["roles"] = []
        self.assertTrue(errors_in(validate_manifest(body, domain())))

    def test_problem_path_names_the_statement(self) -> None:
        body = manifest(good(), good(sid="two", subject="handler:*"))
        problems = errors_in(validate_manifest(body, domain()))
        self.assertEqual(problems[0].path, "policy_templates.staff.statements[1]")


class DeclaredTypeTests(unittest.TestCase):
    TYPES = {
        "campaign": {
            "description": "A campaign",
            "path": ["campaign"],
            "actions": {"launch": "Start", "stop": "Stop"},
        }
    }

    def test_type_is_named_with_the_handle(self) -> None:
        catalog, problems = build_catalog("schd", {"types": self.TYPES})
        self.assertEqual(problems, [])
        self.assertIn("schd.campaign", catalog)
        self.assertIsNone(catalog.check_action("schd.campaign:launch"))

    def test_template_may_grant_on_its_own_type(self) -> None:
        body = manifest(
            {"effect": "allow", "subject": "schd.campaign:*", "actions": ["schd.campaign:launch"]},
            types=self.TYPES,
        )
        self.assertEqual(validate_manifest(body, domain()), [])

    def test_template_cannot_grant_on_another_extensions_type(self) -> None:
        body = manifest(
            {"effect": "allow", "subject": "data.campaign:*", "actions": ["data.campaign:launch"]},
            types=self.TYPES,
        )
        self.assertTrue(errors_in(validate_manifest(body, domain())))

    def test_type_cannot_shadow_a_core_type(self) -> None:
        # "handler" declared locally becomes "schd.handler", never core "handler".
        types = {"handler": {"path": ["h"], "actions": {"run": "r"}}}
        catalog, problems = build_catalog("schd", {"types": types})
        self.assertEqual(problems, [])
        self.assertIn("schd.handler", catalog)
        self.assertEqual(sorted(catalog.get("handler").actions), ["check", "result", "run", "schedule"])

    def test_bad_declarations(self) -> None:
        for name, spec in (
            ("Bad Name", {"path": ["a"], "actions": {"go": "g"}}),
            ("a", "not an object"),
            ("a", {"path": [], "actions": {"go": "g"}}),
            ("a", {"path": ["a"], "actions": {}}),
            ("a", {"path": ["a"], "actions": {"Go!": "g"}}),
            ("a", {"path": ["a"], "actions": {"go": "g"}, "extra": 1}),
            ("a", {"path": ["a", "a"], "actions": {"go": "g"}}),
        ):
            with self.subTest(name=name, spec=spec):
                _, problems = build_catalog("schd", {"types": {name: spec}})
                self.assertTrue(problems)


class FileTests(unittest.TestCase):
    def test_load_missing_returns_none(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            self.assertIsNone(load_manifest(Path(raw) / MANIFEST_NAME))

    def test_load_reads_json(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / MANIFEST_NAME
            path.write_text(json.dumps(manifest(good())), encoding="utf-8")
            loaded = load_manifest(path)
        self.assertIn("staff", loaded["policy_templates"])

    def test_load_bad_json_raises(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / MANIFEST_NAME
            path.write_text("{", encoding="utf-8")
            with self.assertRaises(ManifestError):
                load_manifest(path)

    def test_load_non_object_raises(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / MANIFEST_NAME
            path.write_text("[]", encoding="utf-8")
            with self.assertRaises(ManifestError):
                load_manifest(path)


def write_extension(root: Path, policies, blueprints=("schd_jobs",)):
    """A checkout: root/package/{handle}/... and root/blueprints/."""
    handle = root.name
    package = root / "package" / handle
    (package / "handlers").mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "handlers" / "__init__.py").write_text("", encoding="utf-8")
    (package / "handlers" / "run_job.py").write_text("", encoding="utf-8")
    (root / "blueprints").mkdir()
    (root / "package" / "handlers_config.json").write_text(
        json.dumps({"handlers": {"run_job": f"{handle}.handlers.run_job.RunJob"}}), encoding="utf-8"
    )
    for name in blueprints:
        (root / "blueprints" / f"{name}.json").write_text(
            json.dumps({"handle": "irma", "name": name, "fields": []}), encoding="utf-8"
        )
    if policies is not None:
        text = policies if isinstance(policies, str) else json.dumps(policies)
        manifest_path_for_workspace(root).write_text(text, encoding="utf-8")


class CheckExtensionTests(unittest.TestCase):
    def test_valid_checkout(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw) / "schd"
            write_extension(root, manifest(good()))
            self.assertEqual(check_extension(root), [])

    def test_checkout_without_a_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw) / "schd"
            write_extension(root, None)
            self.assertEqual(check_extension(root), [])

    def test_blueprints_come_from_the_folder(self) -> None:
        body = manifest(
            {"effect": "allow", "subject": "collection:schd/schd_runs", "actions": ["collection:get"]}
        )
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw) / "schd"
            write_extension(root, body, blueprints=("schd_jobs",))
            self.assertTrue(errors_in(check_extension(root)))
            second = Path(raw) / "schd2" / "schd"
            write_extension(second, body, blueprints=("schd_jobs", "schd_runs"))
            self.assertEqual(check_extension(second), [])

    def test_unreadable_manifest_is_reported_not_raised(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw) / "schd"
            write_extension(root, "{")
            problems = check_extension(root)
            self.assertEqual([problem.level for problem in problems], [ERROR])

    def test_check_module_finds_the_extension_from_a_handler_file(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw) / "schd"
            write_extension(root, manifest(good(subject="handler:data/*")))
            handler = root / "package" / "schd" / "handlers" / "run_job.py"
            problems = check_module(str(handler))
            self.assertTrue(errors_in(problems))

    def test_check_module_accepts_a_good_extension(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw) / "schd"
            write_extension(root, manifest(good()))
            handler = root / "package" / "schd" / "handlers" / "run_job.py"
            self.assertEqual(check_module(str(handler)), [])

    def test_check_module_without_a_package_checks_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            lonely = Path(raw) / "x.py"
            lonely.write_text("", encoding="utf-8")
            self.assertEqual(check_module(str(lonely)), [])

    def test_main_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            ok = Path(raw) / "schd"
            write_extension(ok, manifest(good()))
            bad = Path(raw) / "bad" / "schd"
            write_extension(bad, manifest(good(subject="handler:*")))
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main([str(ok)]), 0)
                self.assertEqual(main([str(bad)]), 1)
                self.assertEqual(main([]), 2)


class ShippedExtensionTests(unittest.TestCase):
    """Every extension in the workspace must pass. A missing manifest is fine."""

    def test_every_workspace_extension(self) -> None:
        extensions = WORKSPACE / "extensions"
        if not extensions.is_dir():
            self.skipTest("workspace checkout not present")
        for root in sorted(path for path in extensions.iterdir() if path.is_dir()):
            if not (root / "package" / "handlers_config.json").is_file():
                continue
            with self.subTest(extension=root.name):
                self.assertEqual(errors_in(check_extension(root)), [])


if __name__ == "__main__":
    unittest.main()
