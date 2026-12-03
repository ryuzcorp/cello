#!/usr/bin/env python3
"""s3bench accounting edge cases. Run: python3 -m unittest test_accounting"""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from count import classify, is_workload, summarize
from stored import inventory


def rec(method, key, query="", status=200):
    return {"method": method, "path": "/bkt/" + key if key else "/bkt/",
            "query": query, "status": status, "bytes_in": 0, "bytes_out": 0}


FIXTURE = [
    rec("PUT", "cells/a/ltx/1"),  # 0 Class A, workload
    rec("GET", "cells/a/ltx/1"),  # 1 Class B, workload
    rec("DELETE", "cells/a/ltx/1", "", 204),  # 2 free, workload
    rec("GET", "", "list-type=2&prefix=cells%2Fa%2Fltx%2F"),  # 3 LIST workload
    rec("GET", "", "list-type=20&prefix=cells/a/ltx/"),  # 4 not a listing
    rec("PUT", "nodes/n0.json", "", 403),  # 5 auth failure, unbilled
    rec("PUT", "v1/do/agents/a1/log/1"),  # 6 Class A, workload
    rec("GET", "v1/alarms", "", 200),  # 7 loose alarms: B, not workload
]


class FakeS3:
    def __init__(self, pages):
        self._pages, self.requests = list(pages), []
    def list_objects_v2(self, **kwargs):
        self.requests.append(kwargs)
        return self._pages.pop(0)


class AccountingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fd, cls.path = tempfile.mkstemp(suffix=".jsonl")
        cls.off = []
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            for record in FIXTURE:
                cls.off.append(handle.tell())
                handle.write(json.dumps(record) + "\n")
        cls.end = os.path.getsize(cls.path)

    @classmethod
    def tearDownClass(cls):
        os.unlink(cls.path)

    def test_billing(self):
        whole = summarize(self.path)
        self.assertEqual(whole["total"], 8)
        self.assertEqual(whole["all"],
                         {"class_a": 3, "class_b": 3, "free": 1,
                          "auth_failed": 1})
        # Record 5 (403) bills nothing; record 7 is Class B, not workload.
        self.assertEqual(whole["workload"],
                         {"class_a": 3, "class_b": 1, "free": 1,
                          "auth_failed": 0})
        self.assertEqual(whole["families"], {
            "PUT cells/*/ltx": 1, "GET cells/*/ltx": 1,
            "DELETE cells/*/ltx": 1, "LIST cells/*/ltx": 1, "GET bucket/": 1,
            "PUT nodes/": 1, "PUT v1/do/*/log": 1, "GET v1/alarms": 1})
        self.assertEqual(whole["statuses"], {"200": 6, "204": 1, "403": 1})
        # A bulk delete stays POST, unlike a free single-key DELETE.
        self.assertEqual(classify(rec("POST", "", "delete="))[0], "POST")

    def test_list_detection(self):
        prefix = "prefix=cells%2Fa%2Fltx%2F"
        for key, query, method, want in [
                ("", "list-type=2&" + prefix, "LIST", "cells/a/ltx/"),
                ("", prefix + "&list-type=2", "LIST", "cells/a/ltx/"),
                ("", "list-type=2", "LIST", ""),
                ("", "list-type=20&" + prefix, "GET", ""),
                ("", "xlist-type=2&" + prefix, "GET", ""),
                ("", "foo=list-type=2", "GET", ""),
                ("", "prefix=list-type%3D2", "GET", ""),
                ("", "list-type=2&prefix=cells%2Fa%2Bb%2Fltx%2F",
                 "LIST", "cells/a+b/ltx/"),
                ("", "list-type=2&prefix=cells%2Fmy+agent%2Fltx%2F",
                 "LIST", "cells/my agent/ltx/"),
                ("cells/a+b/ltx/1", "", "GET", "cells/a+b/ltx/1"),
                ("cells/a/ltx/1", "prefix=nodes/", "GET", "cells/a/ltx/1")]:
            with self.subTest(query=query or key):
                self.assertEqual(classify(rec("GET", key, query))[:2],
                                 (method, want))

    def test_scope(self):
        for key, want in [
                ("cells/a/ltx/1", True), ("cells/a/own.json", True),
                ("log/n0/bundle/e1.ltxb", True), ("wake/waker.json", True),
                ("v1/do/agents/a1/log/1", True),
                ("v1/do/agents/a1/snapshot/2", True),
                ("v1/do/agents/a1/leader.json", True),
                ("v1/alarms/next", True),
                ("nodes/n0.json", False), ("fleet/capacity-v1.json", False),
                ("deploy/current.json", False), ("bundles/round-9", False),
                ("v1/alarms", False), ("", False)]:
            with self.subTest(key=key):
                self.assertEqual(is_workload(key), want)

    def test_windows(self):
        whole = summarize(self.path)
        first = summarize(self.path, self.off[0], self.off[4])
        self.assertEqual(first["total"], 4)
        self.assertEqual(first["all"],
                         {"class_a": 2, "class_b": 1, "free": 1,
                          "auth_failed": 0})
        # An end inside record 4 drops it; the next window reclaims it.
        cut = summarize(self.path, self.off[0], self.off[4] + 5)
        tail = summarize(self.path, self.off[4], self.end)
        self.assertEqual((cut["total"], tail["total"]), (4, 4))
        self.assertEqual(cut["total"] + tail["total"], whole["total"])
        self.assertEqual(summarize(self.path, self.off[2] + 5)["total"], 5)

    def test_inventory_pages(self):
        fake = FakeS3([
            {"Contents": [{"Key": "cells/a/ltx/1", "Size": 100},
                           {"Key": "cells/a/own.json", "Size": 10}],
             "IsTruncated": True, "NextContinuationToken": "t1"},
            {"Contents": [{"Key": "cells/b/ltx/2", "Size": 200}],
             "IsTruncated": False}])
        self.assertEqual(inventory(fake, "bkt", "cells/"), {
            "objects": 3, "bytes": 310, "families": {
                "cells/*/ltx": {"objects": 2, "bytes": 300},
                "cells/*/own.json": {"objects": 1, "bytes": 10}}})
        self.assertEqual(fake.requests[0]["Prefix"], "cells/")
        self.assertEqual(fake.requests[1]["ContinuationToken"], "t1")
        self.assertEqual(inventory(FakeS3([{"IsTruncated": False}]), "bkt"),
                         {"objects": 0, "bytes": 0, "families": {}})


if __name__ == "__main__":
    unittest.main()
