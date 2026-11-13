#!/usr/bin/env python3
"""Read-only audit scanner. Writes maps under .local/audit/. Never commits them."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / ".local" / "audit"
SCAN_GO = Path(__file__).resolve().parent / "scan.go"
VERIFICATION = ROOT / "docs" / "protocol" / "verification.md"
ARCHIVE = ROOT / "docs" / "archive"

SCAN_ORDER = [
    "internal/protocol",
    "internal/causal",
    "internal/storage",
    "internal/mesh",
    "indexus",
    "internal/adapter",
    "internal/modelcheck",
    "internal/testoracle",
    "internal/testkit",
    "internal/simulation",
    "cmd",
]

PACKAGE_META = {
    "internal/protocol": {
        "role": "correctness kernel",
        "owns": "V_active, handoff state, capacity reservations",
        "must_not_know": "HTTP, filesystem, EC2, Node, peer.Contact",
        "invariants": "ID-1 OWN-1 TOPO-1 PLAN-1 HOT-1 HOT-2 REG-1 CAP-1 MOVE-1 HND-* MIR-1 ACT-1 DAG-1 HIER-1 FWD-* AUTO-* EXP-1",
        "forbidden": (
            "github.com/indexus/go-indexus-core/indexus",
            "github.com/indexus/go-indexus-core/internal/adapter",
        ),
    },
    "internal/causal": {
        "role": "certified topology CRDT and authority algebra",
        "owns": "causal frontiers, activations, regions and placement chains",
        "must_not_know": "Node, HTTP, filesystem",
        "invariants": "CRDT-* AUTH-* OWN-1 MOVE-1",
        "forbidden": ("github.com/indexus/go-indexus-core/indexus", "github.com/indexus/go-indexus-core/internal/adapter"),
    },
    "internal/mesh": {
        "role": "distributed causal serving protocol",
        "owns": "anti-entropy, forwarding, handoff recovery and local rebase",
        "must_not_know": "HTTP encoding or a second XOR ownership law",
        "invariants": "CRDT-* AUTH-* ROUTE-1 HND-* MIR-1",
        "forbidden": ("github.com/indexus/go-indexus-core/indexus", "github.com/indexus/go-indexus-core/internal/adapter"),
    },
    "internal/storage": {
        "role": "durable local authority and owner-data integration",
        "owns": "disk grants, fences, receipts, staging and reservations",
        "must_not_know": "Node, HTTP, a second XOR ownership law",
        "invariants": "TOPO-1 CAP-1 HND-* MUT-* GC-1 REC-1 SCALE-WIRE-1",
        "forbidden": (
            "github.com/indexus/go-indexus-core/indexus",
            "github.com/indexus/go-indexus-core/internal/adapter",
        ),
    },
    "indexus": {
        "role": "concrete Node runtime",
        "owns": "items, zones, membership, process autoscale, local storage wiring",
        "must_not_know": "a second Owner() implementation",
        "invariants": "WRITE-1 READ-1 NODE-TOPO-1 NODE-OWN-1 SCALE-WIRE-1 PLAN-2",
        "forbidden": (),
    },
    "internal/modelcheck": {
        "role": "independent state machine searching for an illegal sequence",
        "owns": "tiny world (donor, joiner, handoff phase, acked writes)",
        "must_not_know": "HTTP, throughput, realistic datasets",
        "invariants": "OWN-1 CAP-1 HND-2 HND-3",
        "forbidden": ("github.com/indexus/go-indexus-core/internal/adapter",),
    },
    "internal/testoracle": {
        "role": "slow independent XOR argmin",
        "owns": "reference distances only",
        "must_not_know": "protocol, indexus, production packages",
        "invariants": "used to check OWN-1 and PLAN-1",
        "forbidden": (
            "github.com/indexus/go-indexus-core/internal/protocol",
            "github.com/indexus/go-indexus-core/indexus",
        ),
    },
    "internal/testkit": {
        "role": "shared test support; holds no protocol rule",
        "owns": "RequireLong, RequireSoak, Seed, DumpSeedOnFailure",
        "must_not_know": "production imports of this package",
        "invariants": "none",
        "forbidden": (),
    },
    "internal/simulation": {
        "role": "disk-backed convergence tests and legacy simulation fixtures",
        "owns": "fake network, joins, partitions",
        "must_not_know": "it is not a proof",
        "invariants": "fails the run if a kernel invariant breaks",
        "forbidden": (),
    },
}

ADAPTER_PREFIX = "internal/adapter"
CMD_PREFIX = "cmd/"
TOOLS_PREFIX = "tools/"

LEGACY_TERMS = [
    ("StaticOwner", "R2"),
    ("VSet", "R2"),
    ("ownsLocation", "R1"),
    ("load-split", "R2"),
    ("load split", "R2"),
    ("delegatedCover", "R1"),
    ("Ready()", "R1"),
    ("XORBytes", "R2"),
]

AMBIGUOUS_NAMES = {
    "find": ("RENAME", "R0", "resolveOwnerContact"),
    "add": ("RENAME", "R0", "applyLocalInsert"),
    "deleteOp": ("RENAME", "R0", "applyLocalDelete"),
    "ownsLocation": ("RENAME", "R1", "hasLocalTreeCoverage"),
    "delegatedCover": ("RENAME", "R1", "delegatedChildCover"),
}

R2_CLOSED = (
    "root insert XOR (NODE-OWN-1)",
    "deleteOp XOR (NODE-OWN-1)",
    "TopologyStore.Current() clone (TOPO-1)",
    "legacy spawn fallback removed (PLAN-2)",
    "parent start on PREPARED (DAG-1)",
)


def run(cmd, cwd=None):
    return subprocess.check_output(cmd, cwd=cwd or ROOT, text=True).strip()


def baseline_header(data, extra=None):
    pkgs = data["packages"]
    files = data["files"]
    syms = [s for s in data["symbols"] if not s["test"]]
    methods = sum(1 for s in syms if s["method"])
    exports = sum(len(p["exports"]) for p in pkgs)
    prod = sum(p["prod_loc"] for p in pkgs)
    test = sum(p["test_loc"] for p in pkgs)
    lines = [
        f"commit: {extra['sha']}",
        f"go: {extra['go']}",
        f"generated: {extra['when']}",
        f"packages: {len(pkgs)}",
        f"go files: {len(files)}",
        f"production LOC: {prod}",
        f"test LOC: {test}",
        f"functions: {len(syms)}",
        f"methods: {methods}",
        f"exports: {exports}",
    ]
    return "\n".join(f"- {l}" for l in lines)


def parse_verification():
    ids = []
    tests_by_id = {}
    if not VERIFICATION.exists():
        return ids, tests_by_id
    for line in VERIFICATION.read_text().splitlines():
        if not line.startswith("| ") or line.startswith("| ID ") or line.startswith("| ---"):
            continue
        cols = [c.strip() for c in line.strip("|").split("|")]
        if len(cols) < 3:
            continue
        iid = cols[0]
        if not re.match(r"^[A-Z]+(?:-[A-Z]+)*-\d+$", iid):
            continue
        if iid not in ids:
            ids.append(iid)
        tests_col = cols[3] if len(cols) >= 4 else " ".join(cols[1:])
        names = re.findall(r"`((?:Test|Fuzz)[A-Za-z0-9_]+)`", tests_col)
        if not names:
            names = re.findall(r"`((?:Test|Fuzz)[A-Za-z0-9_]+)`", " ".join(cols))
        tests_by_id[iid] = list(dict.fromkeys(tests_by_id.get(iid, []) + names))
    return ids, tests_by_id


def compact_id(iid):
    return iid.replace("-", "")


def test_invariant(name, doc, ids, tests_by_id=None):
    blob = name + " " + (doc or "")
    if tests_by_id:
        for iid, names in tests_by_id.items():
            if name in names:
                return iid
    for iid in sorted(ids, key=len, reverse=True):
        compact = compact_id(iid)
        if re.search(rf"(?:Test|Fuzz|Benchmark){compact}_", name):
            return iid
        if iid in blob:
            return iid
    return ""


def test_level(t, file_text_hint=""):
    pkg = t["package"]
    name = t["name"]
    path = t["file"]
    if "modelcheck" in pkg:
        return "modelcheck"
    if "Soak" in name or "soak" in path:
        return "soak"
    if "Long" in name or "_long_" in path or "long_skip" in path:
        return "long"
    if name.startswith("Fuzz") or "property" in path or "fuzz" in path:
        return "property"
    if "simulation" in pkg or name.startswith("TestNODE") or "wiring" in path:
        return "integration"
    return "unit"


def pkg_meta(path):
    if path in PACKAGE_META:
        return PACKAGE_META[path]
    if path.startswith(ADAPTER_PREFIX):
        return {
            "role": "transport / persistence adapter",
            "owns": "bytes on the wire or disk",
            "must_not_know": "Owner, XOR, capacity, HotTrie, handoff decision",
            "invariants": "none of the kernel rules",
            "forbidden": (),
        }
    if path.startswith(TOOLS_PREFIX):
        return {
            "role": "offline or benchmark tool, not shipped",
            "owns": "flags, local files",
            "must_not_know": "nothing in production imports it",
            "invariants": "none",
            "forbidden": (),
        }
    if path.startswith(CMD_PREFIX) or path.startswith("cmd"):
        return {
            "role": "process entry",
            "owns": "flags, wiring",
            "must_not_know": "protocol mathematics",
            "invariants": "none",
            "forbidden": (),
        }
    return {
        "role": "",
        "owns": "",
        "must_not_know": "",
        "invariants": "",
        "forbidden": (),
    }


def order_key(path):
    for i, prefix in enumerate(SCAN_ORDER):
        if path == prefix or path.startswith(prefix + "/") or path.startswith(prefix):
            return (i, path)
    return (len(SCAN_ORDER), path)


def forbidden_hits(pkg):
    meta = pkg_meta(pkg["path"])
    bad = []
    for imp in pkg["imports"]:
        for pref in meta["forbidden"]:
            if imp == pref or imp.startswith(pref + "/"):
                bad.append(imp)
    return bad


def scan_archive():
    hits = []
    if not ARCHIVE.exists():
        return hits
    for path in ARCHIVE.rglob("*"):
        if not path.is_file():
            continue
        if path.suffix.lower() not in {".md", ".txt", ".go"}:
            continue
        try:
            text = path.read_text(errors="ignore")
        except OSError:
            continue
        rel = path.relative_to(ROOT).as_posix()
        for i, line in enumerate(text.splitlines(), 1):
            for term, klass in LEGACY_TERMS:
                if term in line:
                    hits.append(
                        {
                            "kind": term,
                            "file": rel,
                            "line": i,
                            "snippet": line.strip()[:160],
                            "class": klass,
                        }
                    )
    return hits


def write(path, title, header, body):
    path.write_text(
        f"# {title}\n\nGenerated. Not a spec. Not committed.\n\n"
        f"## Baseline\n\n{header}\n\n{body}\n"
    )


def md_table(headers, rows):
    if not rows:
        return "_none_\n"
    line = "| " + " | ".join(headers) + " |"
    sep = "| " + " | ".join("---" for _ in headers) + " |"
    out = [line, sep]
    for row in rows:
        out.append("| " + " | ".join(str(c).replace("|", "/") for c in row) + " |")
    return "\n".join(out) + "\n"


def packages_md(data):
    rows = []
    notes = []
    pkgs = sorted(data["packages"], key=lambda p: order_key(p["path"]))
    for p in pkgs:
        meta = pkg_meta(p["path"])
        role = p.get("role_comment") or meta["role"]
        bad = forbidden_hits(p)
        flag = "OK"
        if bad:
            flag = "IMPORT"
            notes.append(f"- `{p['path']}` imports forbidden {', '.join('`'+b+'`' for b in bad)}")
        if p["prod_loc"] > 400:
            flag = "LOC" if flag == "OK" else flag + "+LOC"
            notes.append(f"- `{p['path']}` production LOC {p['prod_loc']} > 400")
        rows.append(
            [
                p["path"],
                p["name"],
                role[:80],
                p["prod_loc"],
                p["test_loc"],
                len(p["exports"]),
                len(p["files"]),
                flag,
            ]
        )
    body = ["## Packages\n", md_table(
        ["path", "name", "role", "prod LOC", "test LOC", "exports", "files", "flag"],
        rows,
    )]
    large_files = [
        f
        for f in data["files"]
        if not f["test"] and f["loc"] > 400
    ]
    large_files.sort(key=lambda f: -f["loc"])
    if notes:
        body += ["\n## Role mismatches\n", "\n".join(notes), "\n"]
    if large_files:
        body += [
            "\n## Production files > 400 LOC\n",
            md_table(
                ["file", "package", "LOC"],
                [[f["path"], f["package"], f["loc"]] for f in large_files],
            ),
            "\n",
        ]
    body.append("\n## Detail\n")
    for p in pkgs:
        meta = pkg_meta(p["path"])
        body.append(f"### `{p['path']}`\n")
        body.append(f"- Role: {p.get('role_comment') or meta['role']}")
        body.append(f"- Owns: {meta['owns']}")
        body.append(f"- Must not know: {meta['must_not_know']}")
        body.append(f"- Invariants: {meta['invariants']}")
        body.append(f"- Production LOC: {p['prod_loc']}; test LOC: {p['test_loc']}")
        body.append(f"- Export funcs {p['export_funcs']}, types {p['export_types']}, methods {p['export_methods']}, fields {p['export_fields']}")
        imps = ", ".join(f"`{i}`" for i in p["imports"][:40])
        if len(p["imports"]) > 40:
            imps += f" … +{len(p['imports'])-40}"
        body.append(f"- Imports: {imps or '(none)'}")
        body.append(f"- Files: {', '.join(f'`{f}`' for f in p['files'])}")
        body.append("")
    return "\n".join(body)


def symbols_md(data):
    flagged = [s for s in data["symbols"] if s["review"] and not s["test"]]
    flagged.sort(key=lambda s: (-s["loc"], s["id"]))
    rows = []
    for s in flagged:
        rows.append(
            [
                s["id"],
                s["class"],
                s["loc"],
                s["nesting"],
                s["branches"],
                s["params"],
                s["callee_count"],
                " ".join(s["review"]),
            ]
        )
    body = [
        "## Review flags\n",
        md_table(
            ["symbol", "class", "LOC", "nest", "br", "params", "callees", "flags"],
            rows,
        ),
        "\nTriggers are not CI failures. They ask: can this be simpler?\n",
        "\n## All production symbols\n",
    ]
    prod = [s for s in data["symbols"] if not s["test"]]
    prod.sort(key=lambda s: (order_key(s["package"]), s["id"]))
    body.append(
        md_table(
            ["symbol", "class", "LOC", "nest", "br", "params", "callees", "file"],
            [
                [
                    s["id"],
                    s["class"],
                    s["loc"],
                    s["nesting"],
                    s["branches"],
                    s["params"],
                    s["callee_count"],
                    f"{s['file']}:{s['line']}",
                ]
                for s in prod
            ],
        )
    )
    return "".join(p if p.endswith("\n") else p + "\n" for p in body)


def calls_md(data):
    by_from = defaultdict(list)
    for e in data["calls"]:
        if e["from"].endswith("_test.go"):
            continue
        by_from[e["from"]].append(e["to"])
    rows = []
    for src in sorted(by_from, key=lambda k: (order_key(k.split(".")[0]), k)):
        tos = sorted(set(by_from[src]))
        if len(tos) > 12:
            shown = ", ".join(f"`{t}`" for t in tos[:12]) + f" … +{len(tos)-12}"
        else:
            shown = ", ".join(f"`{t}`" for t in tos)
        rows.append([src, len(tos), shown])
    return "## Direct AST call edges\n\n" + md_table(["from", "n", "to"], rows)


def state_writes_md(data):
    by_kind = defaultdict(list)
    for h in data["state_writes"]:
        by_kind[h["kind"]].append(h)
    body = ["Writers of `V_active` / `.Active`, reservations, `Freeze`, `CAS`, `insert`, `deleteOp`.\n"]
    for kind in sorted(by_kind):
        body.append(f"\n## `{kind}` ({len(by_kind[kind])})\n")
        rows = [
            [h["symbol"], f"{h['file']}:{h['line']}", h["snippet"]]
            for h in by_kind[kind]
        ]
        body.append(md_table(["symbol", "loc", "expr"], rows))
        writers = {h["symbol"] for h in by_kind[kind]}
        if len(writers) >= 10:
            body.append(f"\n**Red signal:** {len(writers)} distinct writers.\n")
    return "".join(body)


def errors_md(data):
    er = data["errors"]
    body = []
    for title, key in (
        ("Constructed errors", "defined"),
        ("errors.Is / errors.As", "is_as"),
        ("Text matching on err.Error()", "text_match"),
        ("Ignored errors (`_`)", "ignored"),
        ("panic sites", "panics"),
    ):
        hits = er.get(key) or []
        body.append(f"## {title} ({len(hits)})\n")
        body.append(
            md_table(
                ["symbol", "loc", "kind"],
                [[h["symbol"], f"{h['file']}:{h['line']}", h.get("kind") or h.get("snippet", "")] for h in hits],
            )
        )
        body.append("\n")
    if er.get("text_match"):
        body.append("Text matching is forbidden by the cleanup contract (`errors.Is` / `errors.As` only).\n")
    if er.get("panics"):
        body.append("Each `panic` must be audited. A network or data error must not become a panic.\n")
    return "".join(body)


def logs_md(data):
    by_level = defaultdict(list)
    for h in data["logs"]:
        by_level[h["level"]].append(h)
    body = []
    for level in ("DEBUG", "INFO", "WARN", "ERROR"):
        hits = by_level.get(level, [])
        body.append(f"## {level} ({len(hits)})\n")
        body.append(
            md_table(
                ["package", "symbol", "loc", "message"],
                [
                    [h["package"], h["symbol"], f"{h['file']}:{h['line']}", (h["message"] or "")[:80]]
                    for h in hits
                ],
            )
        )
        body.append("\n")
    proto_logs = [h for h in data["logs"] if h["package"] == "internal/protocol"]
    if proto_logs:
        body.append(f"Kernel log calls: {len(proto_logs)}. The kernel should return `error` and not log it.\n")
    return "".join(body)


def tests_md(data, ids, tests_by_id):
    rows = []
    covered = set()
    for t in data["tests"]:
        iid = test_invariant(t["name"], t.get("doc", ""), ids, tests_by_id)
        if iid:
            covered.add(iid)
        rows.append([t["name"], t["package"], f"{t['file']}:{t['line']}", iid or "—"])
    missing = [iid for iid in ids if iid not in covered]
    body = [
        "## Tests joined to verification IDs\n",
        md_table(["test", "package", "loc", "invariant"], rows),
        "\n## Invariants without a matching Test* name\n",
    ]
    if missing:
        body.append("\n".join(f"- `{iid}` (verification lists: {', '.join(f'`{x}`' for x in tests_by_id.get(iid, [])) or 'none'})" for iid in missing))
        body.append("\n")
    else:
        body.append("_every verification ID appears in at least one test name or doc_\n")
    return "".join(p + ("" if p.endswith("\n") else "\n") for p in body)


def legacy_md(data, archive_hits):
    body = [
        "Archive text is a hint, not a spec. Hits in current Go are what matter.\n",
        "\n## Closed R2 (already done; do not re-implement in a cleanup PR)\n",
        "\n".join(f"- {x}" for x in R2_CLOSED),
        "\n\n## Current Go hits\n",
    ]
    rows = [
        [h["kind"], h.get("class", ""), h["symbol"], f"{h['file']}:{h['line']}"]
        for h in data["legacy"]
    ]
    body.append(md_table(["name", "class", "symbol", "loc"], rows))
    body.append("\n## Archive mentions (residue detector)\n")
    arows = [
        [h["kind"], h["class"], f"{h['file']}:{h['line']}", h["snippet"][:100]]
        for h in archive_hits[:200]
    ]
    body.append(md_table(["name", "class", "loc", "snippet"], arows))
    if len(archive_hits) > 200:
        body.append(f"\n… {len(archive_hits) - 200} more archive lines\n")
    return "".join(body)


def candidates_md(data):
    called = defaultdict(int)
    for e in data["calls"]:
        called[e["to"].split(".")[-1]] += 1
    cands = []
    for s in data["symbols"]:
        if s["test"]:
            continue
        verdict, klass, rank, reason = score_symbol(s, called)
        if verdict == "KEEP" and rank == "LOW" and not s["review"]:
            continue
        cands.append((rank, s, verdict, klass, reason))

    for iface in data.get("interfaces", []):
        if iface["methods"] > 5:
            cands.append(
                (
                    "MEDIUM",
                    {
                        "id": f"{iface['package']}.{iface['name']}",
                        "file": iface["file"],
                        "line": iface["line"],
                        "class": "INTERFACE",
                        "loc": iface["methods"],
                    },
                    "SPLIT",
                    "R1",
                    f"interface has {iface['methods']} methods",
                )
            )

    for f in data["files"]:
        if not f["test"] and f["loc"] > 400:
            cands.append((
                "MEDIUM",
                {"id": f["path"], "file": f["path"], "line": 1,
                 "class": "FILE", "loc": f["loc"]},
                "SPLIT", "R1",
                f"file production LOC {f['loc']} > 400 (review cohesion before splitting)",
            ))

    rank_n = {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
    cands.sort(key=lambda x: (rank_n.get(x[0], 9), -x[1].get("loc", 0), x[1]["id"]))

    # Always keep a LOW KEEP note for short kernel math so the map is honest.
    kernel_keep = [
        s
        for s in data["symbols"]
        if s["package"] == "internal/protocol"
        and not s["test"]
        and s["class"] == "PURE"
        and s["loc"] <= 40
        and not s["review"]
    ]
    body = [
        "Accept this list before any rename or merge. Kernel math that is already short is KEEP / LOW.\n",
        "\n## Ranked\n",
        md_table(
            ["rank", "verdict", "class", "symbol", "fn class", "LOC", "reason"],
            [
                [rank, verdict, klass, s["id"], s.get("class", ""), s.get("loc", ""), reason]
                for rank, s, verdict, klass, reason in cands
            ],
        ),
        f"\n## Kernel math kept ({len(kernel_keep)} short PURE symbols)\n",
        ", ".join(f"`{s['id']}`" for s in kernel_keep[:40]),
        "\n" if kernel_keep else "_none_\n",
    ]
    return "".join(body)


def score_symbol(s, called):
    name = s["name"]
    if name in AMBIGUOUS_NAMES:
        verdict, klass, target = AMBIGUOUS_NAMES[name]
        return verdict, klass, "HIGH", f"ambiguous; candidate `{target}`"
    if s["class"] == "DEAD":
        return "DELETE", "R0", "HIGH", "unexported and no direct AST caller"
    if s["class"] == "COMPATIBILITY":
        return "DELETE", "R2", "HIGH", "compatibility / legacy scale helper — not a cleanup if behaviour changes"
    if s["loc"] <= 5 and s["callee_count"] == 1 and not s["exported"]:
        return "INLINE", "R0", "HIGH", "trivial wrapper"
    if s["review"] and s["class"] == "ORCHESTRATION":
        return "SPLIT", "R1", "MEDIUM", "orchestration trips a review trigger"
    if s["review"] and s["package"] == "internal/protocol":
        return "KEEP", "R1", "LOW", "kernel function flagged; do not improve the math"
    if s["review"]:
        return "SPLIT", "R1", "MEDIUM", "review trigger"
    if s["package"] == "internal/protocol" and s["class"] in {"PURE", "STATE_TRANSITION"}:
        return "KEEP", "R0", "LOW", "kernel math / transition"
    return "KEEP", "R0", "LOW", ""


def coverage_md(data, ids, tests_by_id):
    by_id = defaultdict(list)
    rows_src = []
    for t in data["tests"]:
        iid = test_invariant(t["name"], t.get("doc", ""), ids, tests_by_id)
        level = test_level(t)
        by_id[iid or "—"].append(t)
        rows_src.append((t, iid, level))

    body = [
        "One readable test per rule, plus at most one wider exploration.\n",
        "\n## Per test\n",
    ]
    rows = []
    for t, iid, level in rows_src:
        siblings = [x["name"] for x in by_id.get(iid, []) if x["name"] != t["name"]] if iid else []
        named = set(tests_by_id.get(iid, [])) if iid else set()
        verdict = coverage_verdict(t, iid, level, siblings, named)
        overlap = ", ".join(siblings[:6])
        if len(siblings) > 6:
            overlap += f" +{len(siblings)-6}"
        rows.append(
            [
                t["name"],
                iid or "—",
                level,
                overlap or "—",
                verdict,
            ]
        )
    body.append(md_table(["test", "invariant", "level", "overlaps", "verdict"], rows))

    body.append("\n## Per invariant\n")
    inv_rows = []
    for iid in ids:
        tests = by_id.get(iid, [])
        levels = sorted({test_level(t) for t in tests})
        n = len(tests)
        note = ""
        if n == 0:
            note = "GAP in this scan (name/doc did not match)"
        elif n == 1:
            note = "one readable test"
        elif n == 2 and any(test_level(t) in {"property", "long", "modelcheck", "soak"} for t in tests):
            note = "readable + wider exploration"
        elif n > 2:
            note = f"{n} tests; consider MERGE/REDUCE"
        inv_rows.append([iid, n, " ".join(levels) or "—", note])
    body.append(md_table(["invariant", "n tests", "levels", "note"], inv_rows))
    return "".join(body)


def coverage_verdict(t, iid, level, siblings, named):
    if t["name"] in named:
        return "KEEP"
    if not iid:
        if "architecture" in t["file"] or t["name"].startswith("TestARCH") or t["name"].startswith("TestArchitecture"):
            return "KEEP"
        return "KEEP"
    same_level = 0
    # siblings includes others only
    for name in siblings:
        if name.startswith("Fuzz") or "Long" in name:
            continue
        if name.startswith("Test"):
            same_level += 1
    if level == "unit" and same_level >= 2:
        return "MERGE"
    if level == "unit" and same_level >= 1 and t["name"] not in named:
        return "REDUCE"
    if level in {"property", "long", "modelcheck", "soak"}:
        return "KEEP"
    return "KEEP"


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    sha = run(["git", "rev-parse", "HEAD"])
    go = run(["go", "version"])
    extra = {
        "sha": sha,
        "go": go,
        "when": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    json_path = OUT / "_scan.json"
    print(f"running go/ast scan → {json_path}", file=sys.stderr)
    subprocess.check_call(
        ["go", "run", str(SCAN_GO), "-root", str(ROOT), "-json", str(json_path)],
        cwd=ROOT,
    )
    data = json.loads(json_path.read_text())
    ids, tests_by_id = parse_verification()
    archive_hits = scan_archive()
    header = baseline_header(data, extra)

    write(OUT / "packages.md", "Packages", header, packages_md(data))
    write(OUT / "symbols.md", "Symbols", header, symbols_md(data))
    write(OUT / "calls.md", "Calls", header, calls_md(data))
    write(OUT / "state-writes.md", "State writes", header, state_writes_md(data))
    write(OUT / "errors.md", "Errors", header, errors_md(data))
    write(OUT / "logs.md", "Logs", header, logs_md(data))
    write(OUT / "tests.md", "Tests", header, tests_md(data, ids, tests_by_id))
    write(OUT / "legacy.md", "Legacy residue", header, legacy_md(data, archive_hits))
    write(OUT / "cleanup-candidates.md", "Cleanup candidates", header, candidates_md(data))
    write(OUT / "tests-coverage.md", "Test coverage discipline", header, coverage_md(data, ids, tests_by_id))

    print(f"wrote 10 maps under {OUT}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
