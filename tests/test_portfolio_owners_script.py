"""The operator script classifies ownership from rel rows, not owner_id."""

from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


def _load():
    path = Path(__file__).resolve().parents[1] / "scripts" / "portfolio_owners.py"
    spec = importlib.util.spec_from_file_location("portfolio_owners", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


owners = _load()


class PortfolioOwnerScriptTests(unittest.TestCase):
    def test_forward_row_is_the_owner_and_owner_id_is_not(self):
        forward, reverse = owners.owner_sides([
            {"index": "irn:rel:user:portfolio:user-1:*", "rel": "port-1"},
            {"index": "irn:rel:portfolio:user:port-2:*", "rel": "user-9"},
            {"index": "irn:rel:user:team:portfolio:user-1:*", "rel": "team-1"},
        ])
        portfolios = [
            {"_id": "port-1", "name": "Owned", "owner_id": "", "status": "active"},
            {"_id": "port-2", "name": "Reverse only", "owner_id": "user-9", "status": "active"},
            {"_id": "port-3", "name": "Label only", "owner_id": "user-1", "status": "active"},
            {"_id": "port-4", "name": "Gone", "owner_id": "", "status": "deleted"},
            {"_id": "bad:id", "name": "Bad", "status": "active"},
        ]
        missing = owners.portfolios_without_owner(portfolios, forward)
        self.assertEqual(
            [item["_id"] for item in missing],
            ["port-2", "port-3", "bad:id"],
        )
        self.assertEqual(forward["port-1"], {"user-1"})
        self.assertEqual(reverse["port-2"], {"user-9"})
        self.assertNotIn("team-1", forward)

    def test_keys_reject_a_partition_break_and_name_both_rows(self):
        self.assertFalse(owners.key_ok("user:1"))
        self.assertFalse(owners.key_ok(" user-1"))
        self.assertTrue(owners.key_ok("user-1"))
        forward, reverse = owners.ownership_keys("user-1", "port-1")
        self.assertEqual(forward, ("irn:rel:user:portfolio:user-1:*", "port-1"))
        self.assertEqual(reverse, ("irn:rel:portfolio:user:port-1:*", "user-1"))


if __name__ == "__main__":
    unittest.main()
