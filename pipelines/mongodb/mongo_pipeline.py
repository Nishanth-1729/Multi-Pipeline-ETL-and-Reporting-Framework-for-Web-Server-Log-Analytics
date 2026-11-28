"""
MongoDB pipeline: NASA HTTP log ETL + Q1/Q2/Q3 (rules: docs/parsing_spec.md).

The controller inserts the *unchanged* raw lines batch by batch into ``raw_logs`` as
``{b: <batch_id>, line: <raw line>}``. Everything after that - parsing, cleaning,
batch statistics and the three queries - runs inside MongoDB's aggregation framework
($regexFind, $group, $topN, ...). Python only submits the pipelines and collects the
(small) result sets for the MySQL loader.
"""
from __future__ import annotations

from bson.int64 import Int64
from pymongo import MongoClient

LINE_RE = (r'^(\S+) \S+ \S+ \[(\d{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/(\d{4})'
           r':(\d{2}):(\d{2}):(\d{2}) ([+-]\d{4})\] "(.*)" (\d{3}) (\d+|-)\s*$')
REQUEST_RE = r'^\s*(\S+)(?:\s+(\S+))?(?:\s+(\S+))?.*$'

MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
MONTH_NUMS = ["01", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11", "12"]

RAW = "raw_logs"
TAGGED = "tagged_logs"


def _cap(i: int) -> dict:
    return {"$arrayElemAt": ["$c", i]}


def _is_str(expr) -> dict:
    return {"$eq": [{"$type": expr}, "string"]}


# Stage 1: parse every raw line (valid flag + structured fields) into tagged_logs.
PARSE_PIPELINE = [
    {"$project": {"_id": 0, "b": 1,
                  "m": {"$regexFind": {"input": "$line", "regex": LINE_RE}}}},
    {"$project": {"b": 1, "valid": {"$ne": ["$m", None]}, "c": "$m.captures"}},
    {"$addFields": {
        "host": _cap(0),
        "dd": _cap(1), "mon": _cap(2), "yyyy": _cap(3),
        "hh": _cap(4), "mi": _cap(5), "ss": _cap(6),
        "tz": _cap(7),
        "rq": {"$regexFind": {"input": _cap(8), "regex": REQUEST_RE}},
        "status_s": _cap(9), "bytes_s": _cap(10),
    }},
    {"$addFields": {
        "t1": {"$arrayElemAt": ["$rq.captures", 0]},
        "t2": {"$arrayElemAt": ["$rq.captures", 1]},
        "t3": {"$arrayElemAt": ["$rq.captures", 2]},
        "log_date": {"$concat": [
            "$yyyy", "-",
            {"$arrayElemAt": [MONTH_NUMS, {"$indexOfArray": [MONTH_NAMES, "$mon"]}]},
            "-", "$dd"]},
    }},
    {"$project": {
        "b": 1, "valid": 1, "host": 1, "tz": 1, "log_date": 1,
        "log_ts": {"$concat": ["$log_date", " ", "$hh", ":", "$mi", ":", "$ss"]},
        "log_hour": {"$toInt": "$hh"},
        "http_method": {"$cond": [_is_str("$t2"), "$t1", ""]},
        "resource_path": {"$cond": [_is_str("$t2"), "$t2",
                                    {"$cond": [_is_str("$t1"), "$t1", ""]}]},
        "protocol_version": {"$cond": [_is_str("$t3"), "$t3", ""]},
        "status_code": {"$toInt": "$status_s"},
        "bytes": {"$cond": [{"$eq": ["$bytes_s", "-"]}, Int64(0), {"$toLong": "$bytes_s"}]},
    }},
    {"$addFields": {"is_err": {"$cond": [
        {"$and": [{"$gte": ["$status_code", 400]}, {"$lte": ["$status_code", 599]}]}, 1, 0]}}},
    {"$out": TAGGED},
]

STATS_PIPELINE = [
    {"$group": {"_id": "$b", "total": {"$sum": 1},
                "malformed": {"$sum": {"$cond": ["$valid", 0, 1]}}}},
    {"$sort": {"_id": 1}},
]


def _q1(by_batch: bool) -> list:
    key = {"d": "$log_date", "s": "$status_code"}
    if by_batch:
        key["b"] = "$b"
    return [
        {"$match": {"valid": True}},
        {"$group": {"_id": key, "cnt": {"$sum": 1}, "bytes": {"$sum": "$bytes"}}},
    ]


def _q2(by_batch: bool) -> list:
    k1 = {"p": "$resource_path", "h": "$host"}
    k2 = {"p": "$_id.p"}
    if by_batch:
        k1["b"] = "$b"
        k2["b"] = "$_id.b"
    return [
        {"$match": {"valid": True}},
        # distinct (resource, host) pairs first, then count the hosts per resource
        {"$group": {"_id": k1, "cnt": {"$sum": 1}, "bytes": {"$sum": "$bytes"}}},
        {"$group": {"_id": k2, "cnt": {"$sum": "$cnt"}, "bytes": {"$sum": "$bytes"},
                    "hosts": {"$sum": 1}}},
        {"$group": {"_id": "$_id.b" if by_batch else None,
                    "top": {"$topN": {"n": 20,
                                      "sortBy": {"cnt": -1, "_id.p": 1},
                                      "output": {"p": "$_id.p", "cnt": "$cnt",
                                                 "bytes": "$bytes", "hosts": "$hosts"}}}}},
        {"$unwind": "$top"},
    ]


def _q3(by_batch: bool) -> list:
    k1 = {"d": "$log_date", "hr": "$log_hour", "h": "$host"}
    k2 = {"d": "$_id.d", "hr": "$_id.hr"}
    if by_batch:
        k1["b"] = "$b"
        k2["b"] = "$_id.b"
    return [
        {"$match": {"valid": True}},
        {"$group": {"_id": k1, "total": {"$sum": 1}, "err": {"$sum": "$is_err"}}},
        {"$group": {"_id": k2, "total": {"$sum": "$total"}, "err": {"$sum": "$err"},
                    "err_hosts": {"$sum": {"$cond": [{"$gt": ["$err", 0]}, 1, 0]}}}},
        {"$project": {"total": 1, "err": 1, "err_hosts": 1,
                      "rate": {"$divide": ["$err", "$total"]}}},
    ]


class MongoPipeline:
    def __init__(self, uri: str, database: str):
        self.client = MongoClient(uri)
        self.db = self.client[database]

    def ping(self) -> None:
        self.client.admin.command("ping")

    def reset(self) -> None:
        self.db[RAW].drop()
        self.db[TAGGED].drop()

    def load_batch(self, batch_id: int, lines: list[str], chunk: int = 20000) -> None:
        coll = self.db[RAW]
        for i in range(0, len(lines), chunk):
            coll.insert_many([{"b": batch_id, "line": s} for s in lines[i:i + chunk]], ordered=False)

    def _agg(self, coll: str, pipeline: list) -> list:
        return list(self.db[coll].aggregate(pipeline, allowDiskUse=True))

    def run_queries(self) -> dict:
        """Runs parsing + all queries inside MongoDB; returns rows in the common output layout."""
        self._agg(RAW, PARSE_PIPELINE)

        stats = [[d["_id"], d["total"], d["malformed"]] for d in self._agg(TAGGED, STATS_PIPELINE)]

        q1 = []
        for by_batch in (False, True):
            for d in self._agg(TAGGED, _q1(by_batch)):
                k = d["_id"]
                q1.append(["BATCH" if by_batch else "FINAL", k.get("b", 0), k["d"], k["s"],
                           d["cnt"], d["bytes"]])
        q2 = []
        for by_batch in (False, True):
            for d in self._agg(TAGGED, _q2(by_batch)):
                t = d["top"]
                q2.append(["BATCH" if by_batch else "FINAL", d["_id"] if by_batch else 0,
                           t["p"], t["cnt"], t["bytes"], t["hosts"]])
        q3 = []
        for by_batch in (False, True):
            for d in self._agg(TAGGED, _q3(by_batch)):
                k = d["_id"]
                q3.append(["BATCH" if by_batch else "FINAL", k.get("b", 0), k["d"], k["hr"],
                           d["err"], d["total"], d["rate"], d["err_hosts"]])
        return {"stats": stats, "q1": q1, "q2": q2, "q3": q3}
