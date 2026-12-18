"""Collectors of openly published error reports, for `remediator eval public --dataset corpus`.

    python -m remediator.public_eval.collect so|jira|github --out DIR [--max N]

Each writes one JSON line per item to DIR/<source>.jsonl with its URL, licence, author
credit and the raw text. Nothing is written inside the repository and nothing collected
is ever committed: DIR is the data directory (docs/evaluation.md).

Manners: one request at a time, a pause between requests, the API's own `backoff`
honoured, a descriptive user agent with no personal details, no login and no key. Stack
Exchange's anonymous quota is 300 requests a day; the collector stops when it is used.
Sources: Stack Overflow's official API (content CC BY-SA, per-item `content_license`),
Apache's public JIRA REST API (Apache Software Foundation projects; text is the
contributors' contributions to ASF projects, licensed under the Apache License 2.0), and
GitHub issues through the public REST API (no explicit licence on issue text: kept for
local research evaluation only, never redistributed).
"""
from __future__ import annotations

import argparse
import gzip
import json
import pathlib
import subprocess
import sys
import time
import urllib.parse
import urllib.request

UA = "job-remediator-eval/0.1 (open-source research, reads public Q&A; no login)"
SO_TAGS = ("apache-spark", "pyspark", "airflow", "apache-airflow", "apache-iceberg",
           "spark-submit", "kubernetes", "apache-spark-sql", "hadoop", "yarn")
PAUSE_S = 1.2


def _get(url: str) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=60) as r:
        raw = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
    return json.loads(raw)


# ----------------------------------------------------------------- Stack Overflow

def stack_overflow(out: pathlib.Path, max_items: int = 6000, pages_per_tag: int = 10) -> int:
    """Questions with an accepted answer, by tag, newest first per tag. Two requests per
    page of 100: the questions, then their accepted answers."""
    base = "https://api.stackexchange.com/2.3"
    seen, n, remaining = set(), 0, 300
    with open(out / "so.jsonl", "a", encoding="utf-8") as f:
        for tag in SO_TAGS:
            for page in range(1, pages_per_tag + 1):
                if n >= max_items or remaining < 4:
                    return n
                q = _get(f"{base}/search/advanced?" + urllib.parse.urlencode(
                    {"page": page, "pagesize": 100, "order": "desc", "sort": "votes",
                     "tagged": tag, "accepted": "True", "site": "stackoverflow",
                     "filter": "withbody"}))
                remaining = q.get("quota_remaining", remaining)
                time.sleep(PAUSE_S + q.get("backoff", 0))
                items = [i for i in q.get("items", []) if i["question_id"] not in seen
                         and i.get("accepted_answer_id")]
                if items:
                    ids = ";".join(str(i["accepted_answer_id"]) for i in items)
                    a = _get(f"{base}/answers/{ids}?" + urllib.parse.urlencode(
                        {"site": "stackoverflow", "filter": "withbody", "pagesize": 100}))
                    remaining = a.get("quota_remaining", remaining)
                    time.sleep(PAUSE_S + a.get("backoff", 0))
                    ans = {x["answer_id"]: x for x in a.get("items", [])}
                    for i in items:
                        x = ans.get(i["accepted_answer_id"])
                        if not x:
                            continue
                        seen.add(i["question_id"])
                        f.write(json.dumps({
                            "source": "stackoverflow", "id": f"so-{i['question_id']}",
                            "url": i["link"], "license": i.get("content_license", "CC BY-SA"),
                            "author": (i.get("owner") or {}).get("display_name"),
                            "answer_author": (x.get("owner") or {}).get("display_name"),
                            "created": i["creation_date"], "tags": i.get("tags"),
                            "title": i["title"], "body_html": i["body"],
                            "answer_html": x["body"]}) + "\n")
                        n += 1
                if not q.get("has_more"):
                    break
    return n


# ----------------------------------------------------------------- Apache JIRA

def jira(out: pathlib.Path, max_items: int = 3000, projects=("SPARK",)) -> int:
    """Fixed bugs whose text names an exception, newest first. Fields: summary,
    description, resolution, components, the comments."""
    base = "https://issues.apache.org/jira/rest/api/2/search"
    n = 0
    with open(out / "jira.jsonl", "a", encoding="utf-8") as f:
        for proj in projects:
            start = 0
            while n < max_items:
                jql = (f'project = {proj} AND issuetype = Bug AND resolution = Fixed '
                       f'AND text ~ "Exception" ORDER BY created DESC')
                d = _get(base + "?" + urllib.parse.urlencode({
                    "jql": jql, "startAt": start, "maxResults": 100,
                    "fields": "summary,description,resolution,created,components,comment,fixVersions"}))
                time.sleep(PAUSE_S)
                for i in d.get("issues", []):
                    fl = i["fields"]
                    f.write(json.dumps({
                        "source": f"jira-{proj.lower()}", "id": i["key"],
                        "url": f"https://issues.apache.org/jira/browse/{i['key']}",
                        "license": "Apache-2.0 (ASF project contribution)",
                        "created": fl["created"], "title": fl["summary"],
                        "description": fl.get("description") or "",
                        "resolution": (fl.get("resolution") or {}).get("name"),
                        "components": [c["name"] for c in fl.get("components") or []],
                        "comments": [c["body"] for c in
                                     (fl.get("comment") or {}).get("comments", [])[-6:]]}) + "\n")
                    n += 1
                start += 100
                if start >= d.get("total", 0) or not d.get("issues"):
                    break
    return n


# ----------------------------------------------------------------- GitHub issues

def github(out: pathlib.Path, max_items: int = 1500,
           repos=("apache/airflow", "apache/iceberg", "apache/iceberg-python",
                  "kubeflow/spark-operator")) -> int:
    """Closed issues (not pull requests) that carry a code block, through the `gh` CLI's
    unauthenticated-looking REST calls (it only supplies the rate limit)."""
    n = 0
    with open(out / "github.jsonl", "a", encoding="utf-8") as f:
        for repo in repos:
            for page in range(1, 16):
                if n >= max_items:
                    return n
                p = subprocess.run(
                    ["gh", "api", f"repos/{repo}/issues?state=closed&per_page=100&page={page}"
                     f"&sort=created&direction=desc"], capture_output=True, text=True)
                time.sleep(0.8)
                if p.returncode:
                    break
                batch = json.loads(p.stdout)
                for i in batch:
                    if "pull_request" in i or "```" not in (i.get("body") or ""):
                        continue
                    f.write(json.dumps({
                        "source": f"github-{repo}", "id": f"gh-{repo}#{i['number']}",
                        "url": i["html_url"], "license": "none stated (public issue text)",
                        "author": (i.get("user") or {}).get("login"),
                        "created": i["created_at"], "title": i["title"], "body": i["body"],
                        "labels": [x["name"] for x in i.get("labels", [])],
                        "state_reason": i.get("state_reason"), "comments": i.get("comments")}) + "\n")
                    n += 1
                if len(batch) < 100:
                    break
    return n


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("source", choices=("so", "jira", "github"))
    ap.add_argument("--out", required=True)
    ap.add_argument("--max", type=int, default=None)
    a = ap.parse_args(argv)
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    fn = {"so": stack_overflow, "jira": jira, "github": github}[a.source]
    n = fn(out, a.max) if a.max else fn(out)
    print(f"{a.source}: {n} items written to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
