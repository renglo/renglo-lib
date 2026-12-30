"""Finding an extension's policy manifest, and the install-time check that blocks."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth import extension_policies as ep  # noqa: E402
from renglo.blueprint import extension_blueprints as eb  # noqa: E402

GOOD = {
    "policy_templates": {
        "staff": {
            "statements": [
                {"effect": "allow", "subject": "handler:schd/*", "actions": ["handler:run"]}
            ]
        }
    }
}
BAD = {
    "policy_templates": {
        "rogue": {
            "statements": [
                {"effect": "allow", "subject": "handler:data/*", "actions": ["handler:run"]}
            ]
        }
    }
}
BLUEPRINT = {"name": "schd_jobs", "version": "1.0.0", "fields": []}


def write(path: Path, content) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content if isinstance(content, str) else json.dumps(content))
    return path


def wheel_layout(root: Path, manifest=GOOD) -> Path:
    """site-packages/schd with the manifest and blueprints staged inside."""
    package = root / "site" / "schd"
    write(package / "__init__.py", "")
    write(package / "handlers" / "__init__.py", "")
    write(package / "blueprints" / "schd_jobs.json", BLUEPRINT)
    if manifest is not None:
        write(package / "policies_config.json", manifest)
    return package / "__init__.py"


def checkout_layout(root: Path, manifest=GOOD) -> Path:
    """extensions/schd with the manifest beside handlers_config.json."""
    base = root / "extensions" / "schd"
    write(base / "blueprints" / "schd_jobs.json", BLUEPRINT)
    write(base / "package" / "schd" / "__init__.py", "")
    write(base / "package" / "handlers_config.json", {"handlers": {"run_job": {}}})
    if manifest is not None:
        write(base / "package" / "policies_config.json", manifest)
    return base / "package" / "schd" / "__init__.py"


class LocateTests(unittest.TestCase):
    def test_a_checkout_names_the_extension_by_its_import_package(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = checkout_layout(Path(raw).resolve())
            found = ep.locate_from_module(str(module))
            self.assertEqual(found.handle, "schd")
            self.assertEqual(found.manifest_path, module.parents[1] / "policies_config.json")
            self.assertEqual(found.handlers_config, module.parents[1] / "handlers_config.json")

    def test_a_wheel_names_the_extension_by_the_package_that_holds_the_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = wheel_layout(Path(raw).resolve())
            found = ep.locate_from_module(str(module))
            self.assertEqual(found.handle, "schd")
            self.assertEqual(found.manifest_path, module.parent / "policies_config.json")

    def test_a_deep_module_still_finds_it(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = wheel_layout(Path(raw).resolve())
            deep = module.parent / "handlers" / "main.py"
            write(deep, "")
            self.assertEqual(ep.locate_from_module(str(deep)).handle, "schd")

    def test_nothing_to_find(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = wheel_layout(Path(raw).resolve(), manifest=None)
            self.assertIsNone(ep.locate_from_module(str(module)))

    def test_the_manifest_is_read_with_its_domain_and_templates(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = wheel_layout(Path(raw).resolve())
            loaded = ep.load_located(ep.locate_from_module(str(module)))
            self.assertEqual(loaded.handle, "schd")
            self.assertEqual(loaded.template_names(), ["staff"])
            self.assertEqual(loaded.template("staff"), GOOD["policy_templates"]["staff"])
            self.assertIsNone(loaded.template("nope"))
            self.assertEqual(loaded.domain.blueprints, frozenset({"schd_jobs"}))

    def test_a_checkout_reads_its_handlers_into_the_domain(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = checkout_layout(Path(raw).resolve())
            loaded = ep.load_located(ep.locate_from_module(str(module)))
            self.assertEqual(loaded.domain.handlers, frozenset({"run_job"}))

    def test_load_extension_finds_an_importable_package_by_name(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = wheel_layout(Path(raw).resolve())
            sys.path.insert(0, str(module.parents[1]))
            self.addCleanup(sys.path.remove, str(module.parents[1]))
            self.addCleanup(sys.modules.pop, "schd", None)
            loaded = ep.load_extension("schd")
            self.assertEqual(loaded.template_names(), ["staff"])
            self.assertIsNone(ep.load_extension("not_installed_anywhere"))

    def test_the_digest_changes_with_the_template(self) -> None:
        one = ep.template_digest(GOOD["policy_templates"]["staff"])
        two = ep.template_digest(BAD["policy_templates"]["rogue"])
        self.assertEqual(len(one), 12)
        self.assertNotEqual(one, two)
        self.assertEqual(one, ep.template_digest(json.loads(json.dumps(GOOD["policy_templates"]["staff"]))))


class CheckModuleTests(unittest.TestCase):
    def test_a_good_manifest_has_no_problems_in_either_layout(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw).resolve()
            self.assertEqual(ep.check_module(str(wheel_layout(root))), [])
            self.assertEqual(ep.check_module(str(checkout_layout(root))), [])

    def test_a_template_outside_the_extension_is_an_error_in_the_wheel_layout(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            problems = ep.check_module(str(wheel_layout(Path(raw).resolve(), manifest=BAD)))
            self.assertEqual(len(problems), 1)
            self.assertIn("outside extension 'schd'", str(problems[0]))

    def test_a_broken_file_is_an_error_not_an_exception(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = wheel_layout(Path(raw).resolve(), manifest=None)
            write(module.parent / "policies_config.json", "{ nope")
            problems = ep.check_module(str(module))
            self.assertEqual(len(problems), 1)
            self.assertEqual(problems[0].level, "error")


class InstallGateTests(unittest.TestCase):
    def ensure(self, module: Path):
        controller = MagicMock()
        controller.BPM.get_blueprint.return_value = {"success": False}
        controller.BPM.put_blueprint.side_effect = lambda item: {"success": True, "irn": item["irn"]}
        with patch("renglo.blueprint.blueprint_controller.BlueprintController", return_value=controller):
            with patch.object(eb, "_declared_dependencies", return_value=("schd", [])):
                result = eb.ensure_extension_blueprints({}, module_file=str(module))
        return result, controller

    def test_a_good_manifest_installs(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            result, controller = self.ensure(wheel_layout(Path(raw).resolve()))
            self.assertTrue(result["success"], result)
            self.assertEqual(result["output"]["policies"], [])
            stored = controller.BPM.put_blueprint.call_args.args[0]
            self.assertEqual(stored["extension"], "schd")

    def test_a_policy_error_blocks_the_install(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            result, _controller = self.ensure(wheel_layout(Path(raw).resolve(), manifest=BAD))
            self.assertFalse(result["success"])
            failed = result["output"]["failed"]
            self.assertTrue(any(line.startswith("policies_config.json:") and "outside extension" in line for line in failed))
            self.assertTrue(result["output"]["policies"])

    def test_a_warning_alone_does_not_block(self) -> None:
        warning = ep.Problem("policy_templates.x", "just a note", ep.WARNING)
        with tempfile.TemporaryDirectory() as raw:
            with patch.object(ep, "check_module", return_value=[warning]):
                result, _controller = self.ensure(wheel_layout(Path(raw).resolve()))
            self.assertTrue(result["success"], result)
            self.assertEqual(result["output"]["policies"], ["[warning] policy_templates.x: just a note"])

    def test_a_checker_that_crashes_does_not_block(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            with patch.object(ep, "check_module", side_effect=RuntimeError("bug")):
                result, _controller = self.ensure(wheel_layout(Path(raw).resolve()))
            self.assertTrue(result["success"], result)
            self.assertIn("did not run", result["output"]["policies"][0])


class InstalledBlueprintOwnerTests(unittest.TestCase):
    def test_the_installed_index_carries_the_extension_and_the_lookup_uses_it(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            module = wheel_layout(Path(raw).resolve())
            second = Path(raw).resolve() / "site" / "data"
            write(second / "__init__.py", "")
            write(second / "blueprints" / "notes.json", {"name": "notes", "version": "1.0.0"})
            write(second / "blueprints" / "twice.json", {"name": "schd_jobs", "version": "1.0.0"})
            dirs = [module.parent / "blueprints", second / "blueprints"]
            index = eb.collect_blueprint_documents(dirs)
            self.assertEqual(index[("irma", "notes")]["extension"], "data")
            eb.clear_installed_blueprint_cache()
            self.addCleanup(eb.clear_installed_blueprint_cache)
            with patch.object(eb, "_iter_blueprint_dirs", return_value=dirs):
                self.assertEqual(eb.blueprint_extension("notes"), "data")
                # two extensions ship schd_jobs: the owner is unknown
                self.assertEqual(eb.blueprint_extensions("schd_jobs"), {"schd", "data"})
                self.assertIsNone(eb.blueprint_extension("schd_jobs"))
                self.assertIsNone(eb.blueprint_extension("missing"))

    def test_a_file_that_declares_its_own_extension_keeps_it_in_the_index(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            base = Path(raw).resolve() / "site" / "schd"
            write(base / "blueprints" / "a.json", {"name": "a", "extension": "schd"})
            index = eb.collect_blueprint_documents([base / "blueprints"])
            self.assertEqual(index[("irma", "a")]["extension"], "schd")


if __name__ == "__main__":
    unittest.main()
