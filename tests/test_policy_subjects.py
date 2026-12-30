#!/usr/bin/env python3
"""Subjects: parsing both spellings, shape checks, and matching."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from renglo.auth.actions import core_catalog  # noqa: E402
from renglo.auth.subjects import (  # noqa: E402
    Subject,
    SubjectError,
    build_subject,
    check_shape,
    parse_subject,
    subject_matches,
)


def request(type_name, *path, portfolio="p1", org="o1"):
    return build_subject(type_name, *path, portfolio=portfolio, org=org)


class ParseTests(unittest.TestCase):
    def test_org_free(self) -> None:
        subject = parse_subject("handler:schd/run_job")
        self.assertEqual(subject, Subject("handler", ("schd", "run_job")))
        self.assertFalse(subject.is_instance)
        self.assertEqual(str(subject), "handler:schd/run_job")

    def test_instance_irn(self) -> None:
        subject = parse_subject("irn:res:document:p1:o1:schd/schd_jobs/abc")
        self.assertEqual(subject.type, "document")
        self.assertEqual(subject.path, ("schd", "schd_jobs", "abc"))
        self.assertEqual((subject.portfolio, subject.org), ("p1", "o1"))
        self.assertEqual(str(subject), "irn:res:document:p1:o1:schd/schd_jobs/abc")

    def test_round_trip(self) -> None:
        for text in (
            "collection:schd/schd_jobs",
            "handler:schd/*",
            "irn:res:collection:p1:_all:schd/schd_jobs",
            "irn:res:collection:*:*:schd/schd_*",
            "acme.campaign:summer",
        ):
            with self.subTest(text=text):
                self.assertEqual(str(parse_subject(text)), text)

    def test_rejects_malformed(self) -> None:
        for text in (
            "", "   ", "schd_jobs", "handler:", "handler:a//b", "handler:/a",
            "Handler:a", "handler:a b", "irn:res:handler:p1:o1",
            "irn:res:handler:p1:o1:", "handler:a:b",
        ):
            with self.subTest(text=text):
                with self.assertRaises(SubjectError):
                    parse_subject(text)

    def test_build_needs_portfolio_and_org_together(self) -> None:
        with self.assertRaises(SubjectError):
            build_subject("handler", "a", "b", portfolio="p1")


class ShapeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.catalog = core_catalog()

    def shape(self, text):
        return check_shape(parse_subject(text), self.catalog)

    def test_valid_shapes(self) -> None:
        for text in (
            "handler:schd/run_job",
            "handler:schd/run_job/step",   # handler is open ended
            "handler:schd/*",
            "handler:*",
            "collection:schd/schd_jobs",
            "collection:schd/*",
            "collection:*",
            "file:schd/schd_jobs/report.pdf",
            "file:schd/schd_jobs/dir/report.pdf",  # file is open ended
            "document:schd/schd_jobs/abc",
            "job:schd/j1",
            "graph:schd/follows",
            "thread:schd/person/p1",
            "extension:schd",
        ):
            with self.subTest(text=text):
                self.assertIsNone(self.shape(text))

    def test_invalid_shapes(self) -> None:
        for text in (
            "handler:schd",                 # too short
            "collection:schd",              # the blueprint name is missing
            "collection:schd/schd_jobs/extra",   # collection is not open ended
            "collection:schd/schd_jobs/*",  # star beyond the declared path
            "document:schd/schd_jobs",      # too short
            "job:schd",                     # the job is missing
            "extension:a/b",
        ):
            with self.subTest(text=text):
                self.assertIsNotNone(self.shape(text))

    def test_unknown_type(self) -> None:
        self.assertIn("Unknown object type", self.shape("spaceship:x"))


class MatchTests(unittest.TestCase):
    def match(self, pattern, target):
        return subject_matches(parse_subject(pattern), target)

    def test_exact(self) -> None:
        self.assertTrue(self.match("handler:schd/run_job", request("handler", "schd", "run_job")))
        self.assertFalse(self.match("handler:schd/run_job", request("handler", "schd", "other")))

    def test_trailing_star_matches_one_or_more_segments(self) -> None:
        self.assertTrue(self.match("handler:schd/*", request("handler", "schd", "run_job")))
        self.assertTrue(self.match("handler:schd/*", request("handler", "schd", "run_job", "step")))
        self.assertFalse(self.match("handler:schd/*", request("handler", "schd")))
        self.assertFalse(self.match("handler:schd/*", request("handler", "other", "run_job")))

    def test_star_inside_a_segment_does_not_cross_segments(self) -> None:
        self.assertTrue(self.match("collection:schd/schd_*", request("collection", "schd", "schd_jobs")))
        self.assertFalse(self.match("collection:schd/schd_*", request("collection", "schd", "notes")))
        self.assertFalse(self.match("collection:schd/schd_*", request("collection", "data", "schd_jobs")))
        self.assertTrue(self.match("handler:s*/run", request("handler", "schd", "run")))
        self.assertFalse(self.match("handler:s*/run", request("handler", "schd", "x", "run")))

    def test_collection_star_matches_any_collection(self) -> None:
        self.assertTrue(self.match("collection:*", request("collection", "data", "anything")))
        self.assertTrue(self.match("collection:schd/*", request("collection", "schd", "anything")))
        self.assertFalse(self.match("collection:schd/*", request("collection", "data", "anything")))

    def test_the_same_blueprint_name_in_two_extensions(self) -> None:
        pattern = "collection:schd/notes"
        self.assertTrue(self.match(pattern, request("collection", "schd", "notes")))
        self.assertFalse(self.match(pattern, request("collection", "data", "notes")))

    def test_types_must_be_equal(self) -> None:
        self.assertFalse(self.match("collection:schd/schd_jobs", request("search", "schd", "schd_jobs")))

    def test_without_a_trailing_star_lengths_must_agree(self) -> None:
        self.assertFalse(self.match("handler:schd/run", request("handler", "schd", "run", "x")))
        self.assertFalse(self.match("handler:schd/run/x", request("handler", "schd", "run")))

    def test_org_free_pattern_matches_any_org(self) -> None:
        pattern = "collection:schd/schd_jobs"
        self.assertTrue(self.match(pattern, request("collection", "schd", "schd_jobs", org="o1")))
        self.assertTrue(self.match(pattern, request("collection", "schd", "schd_jobs", org="o2", portfolio="p2")))

    def test_instance_pattern_is_bound_to_its_org(self) -> None:
        pattern = "irn:res:document:p1:o1:schd/schd_jobs/abc"
        self.assertTrue(self.match(pattern, request("document", "schd", "schd_jobs", "abc")))
        self.assertFalse(self.match(pattern, request("document", "schd", "schd_jobs", "abc", org="o2")))
        self.assertFalse(self.match(pattern, request("document", "schd", "schd_jobs", "abc", portfolio="p2")))

    def test_instance_pattern_with_wildcard_scope(self) -> None:
        pattern = "irn:res:collection:p1:*:schd/schd_jobs"
        self.assertTrue(self.match(pattern, request("collection", "schd", "schd_jobs", org="o9")))
        self.assertFalse(self.match(pattern, request("collection", "schd", "schd_jobs", portfolio="p2")))

    def test_instance_pattern_never_matches_an_org_free_target(self) -> None:
        target = parse_subject("document:schd/schd_jobs/abc")
        self.assertFalse(subject_matches(parse_subject("irn:res:document:p1:o1:schd/schd_jobs/abc"), target))

    def test_a_request_for_every_object_needs_a_blanket_grant(self) -> None:
        # Listing has no single object, so the request names "all of them".
        # Only a statement that itself covers everything may allow it.
        # A list scoped to one extension asks for all of that extension's jobs.
        target = request("job", "schd", "*")
        self.assertTrue(self.match("job:*", target))
        self.assertTrue(self.match("job:schd/*", target))
        self.assertFalse(self.match("job:schd/j1", target))
        self.assertFalse(self.match("job:schd/j*", target))
        self.assertFalse(self.match("job:data/*", target))
        listing = request("thread", "schd", "person", "*")
        self.assertTrue(self.match("thread:schd/person/*", listing))
        self.assertFalse(self.match("thread:schd/person/p1", listing))

    def test_pseudo_org(self) -> None:
        pattern = "irn:res:collection:p1:_all:schd/schd_jobs"
        self.assertTrue(self.match(pattern, request("collection", "schd", "schd_jobs", org="_all")))
        self.assertFalse(self.match(pattern, request("collection", "schd", "schd_jobs", org="o1")))


if __name__ == "__main__":
    unittest.main()
