#!/usr/bin/env python3
"""Build a complete, reversible, English-labeled copy of a document archive."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

SUPPORTED = {".doc", ".docx", ".docm", ".pdf", ".xls", ".xlsx", ".xlsm", ".ppt", ".pptx", ".pptm", ".rtf"}
OMIT_TOP_LEVEL = {".uzda-sort-undo.json"}
CATEGORIES = {
    "production": "Production",
    "finance": "Finance",
    "supply": "Supply",
    "quality": "Quality",
    "people": "People",
    "technology": "Technology",
    "governance": "Governance",
    "maintenance": "Maintenance",
    "projects": "Projects",
    "review": "Review",
}
SUBCATEGORIES = {
    "production": {"planning": "Planning", "shop": "Operations", "materials": "Materials", "other": "Other"},
    "finance": {"accounting": "Accounting", "payments": "Payments", "reports": "Reports", "other": "Other"},
    "supply": {"contracts": "Contracts", "warehouse": "Warehouse", "purchasing": "Purchasing", "other": "Other"},
    "quality": {"defects": "Defects", "standards": "Standards", "other": "Other"},
    "people": {"time": "Timekeeping", "leave": "Leave", "other": "Other"},
    "technology": {"systems": "Systems", "apps": "Applications", "other": "Other"},
    "governance": {"processes": "Processes", "orders": "Orders", "other": "Documents"},
    "maintenance": {"equipment": "Equipment", "tools": "Tools", "other": "Procedures"},
    "projects": {"other": "Other"},
    "review": {"review": "Check"},
}
# Transliteration is generated from code points so source files contain no Cyrillic text.
_CYRILLIC = dict(zip(
    range(0x430, 0x450),
    ("a", "b", "v", "g", "d", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s", "t", "u", "f", "kh", "ts", "ch", "sh", "shch", "", "y", "", "e", "yu", "ya"),
))
_CYRILLIC.update({0x451: "e"})
RULES = [
    ("finance", ("bukhgalter", "nalog", "finans", "schet-faktur", "schet faktur", "avans", "platezh", "sberbank", "raschetnyy otd", "debetovyy oborot", "kreditovyy oborot", "kniga prodazh", "kniga pokupok", "byudzhet dokhodov")),
    ("supply", ("dogovor", "upd", "omto", "zakup", "snabzh", "postavshchik", "skladsk", "davalchesk", "nakladn", "nmtr", "materialno-tekhnicheskoe obespechenie")),
    ("quality", ("nesootvetstv", "kachestv", "brak", "metrolog", "pokazateli smk", "trebovaniya kachestva", "otk", "smk")),
    ("people", ("tabel", "otpusk", "kadr", "personal", "zarplat", "sverkhuroch", "rabochee vremya", "trudovoy knizh", "pensionn")),
    ("maintenance", ("toir", "remont", "oborudovan", "instrument", "energet", "ekspluatats")),
    ("governance", ("opisanie protsess", "biznes-protsess", "reglament", "prikaz", "struktura predpriyatiya", "metodika", "tekhnika bezopasnosti", "okhrana truda", "pravila vnutrennego")),
    ("technology", ("infosoft", "kis flagman", "elektronn nar yad", "sed", "edo", "programm", "spravochnik", "pdo zapusk", "python", "iskhodnyy kod", "informatsionnaya sistema", "elektronnyy dokumentooborot")),
    ("production", ("operativno-proizvod", "proizvodstv", "tsekh", "pdo", "peo", "lzk", "nzp", "sgd", "galvan", "normirovshchik", "master", "tekhnolog", "konstruktor", "grafik izgotovleniya", "potrebnost", "ras-tsekhov", "plan zakupki", "tpp", "dozapusk", "marshrutnaya karta")),
]


def transliterate(value: str) -> str:
    return "".join(_CYRILLIC.get(ord(char), char) for char in value.casefold())


def extract_text(path: Path) -> str:
    if path.suffix.lower() not in SUPPORTED:
        return ""
    command = ["pdftotext", "-layout", str(path), "-"] if path.suffix.lower() == ".pdf" else ["office-oxide", "text", str(path)]
    try:
        result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return transliterate(result.stdout) if result.returncode == 0 else ""


def classify(rel: Path, content: str = "") -> str:
    parts = [transliterate(part) for part in rel.parts]
    if any(part == "proekt" or part.startswith("proekt ") for part in parts):
        return "projects"
    if parts and parts[0] in {"flagman opisanie protsessov", "opisanie protsessov flagman"}:
        return "governance"
    if parts and parts[0] == "toir":
        return "maintenance"
    if parts and parts[0] == "upd":
        return "supply"

    filename = parts[-1] if parts else ""
    filename_matches = []
    for priority, (category, needles) in enumerate(RULES):
        hits = [needle for needle in needles if needle in filename]
        if hits:
            filename_matches.append((max(map(len, hits)), -priority, category))
    if filename_matches:
        return max(filename_matches)[2]

    focused_rules = [
        ("supply", ("nmtr", "postavka", "postavshchik", "nakladn", "tovarn material", "material")),
        ("finance", ("bukhgalter", "schet-faktur", "debetovyy oborot", "kreditovyy oborot", "nalog", "rsv-1", "personifitsirovannyy uchet")),
        ("people", ("szv-", "strakhovoy stazh", "personifitsirovannyy uchet", "oklad", "otpusk", "tabel", "trudovoy knizh", "pensionn")),
        ("technology", ("informatsionnaya sistema", "kis flagman", "elektronnyy dokumentooborot", "programmnoe obespechenie", "informatsionnoy bezopasnosti")),
        ("governance", ("rasporyazhenie", "organizatsionnaya struktura", "struktura zavoda")),
        ("production", ("sdelnye naryady", "plan-otchet", "plan na mesyats", "zagruzka oborudovaniya", "raspredelenie zakazov", "tsekhovaya programma")),
    ]
    focused = []
    for priority, (category, needles) in enumerate(focused_rules):
        score = sum(min(content.count(needle), 3) * len(needle) for needle in needles if needle in content)
        if score:
            focused.append((score, -priority, category))
    if focused:
        return max(focused)[2]

    candidates = []
    for priority, (category, needles) in enumerate(RULES):
        score = sum(min(content.count(needle), 5) * len(needle) for needle in needles if needle in content)
        if score:
            candidates.append((score, -priority, category))
    if candidates:
        return max(candidates)[2]

    aliases = {
        "ok": "people", "peo-btz": "people", "finmenedzhment": "finance",
        "plany otchety": "production", "metodologiya raboty oit": "technology",
        "documentooborot": "governance", "tekhnika bezopasnosti": "maintenance",
    }
    for part in reversed(parts[:-1]):
        if part in aliases:
            return aliases[part]
    for part in parts[:-1]:
        for category, needles in RULES:
            if any(needle in part for needle in needles):
                return category
    return "review"


def subcategory(rel: Path, category: str, content: str = "") -> str:
    text = transliterate("/".join(rel.parts)) + " " + content
    rules = {
        "production": (("planning", ("plan", "pdo", "opp", "grafik", "nzp", "lzk", "normirovshchik")), ("shop", ("tsekh", "master", "tekhnolog", "konstruktor", "galvan")), ("materials", ("material", "tmts", "sklad", "postav"))),
        "finance": (("payments", ("platezh", "avans", "sberbank")), ("reports", ("otchet", "otchetnost", "pokazatel"))),
        "supply": (("warehouse", ("sklad", "instrument")), ("purchasing", ("zakup", "omto", "snabzh", "postav", "nmtr"))),
        "quality": (("defects", ("brak", "nesootvetstv", "otk")),),
        "people": (("leave", ("otpusk", "kadr", "personal")),),
        "technology": (("systems", ("sed", "edo", "documentooborot", "elektronn nar yad", "flagman", "kis")),),
        "governance": (("orders", ("prikaz",)), ("processes", ("protsess", "reglament", "metodik"))),
        "maintenance": (("tools", ("instrument",)),),
    }
    for key, terms in rules.get(category, ()):
        if any(term in text for term in terms):
            return key
    return "other" if category != "projects" else "other"


def project_bucket(rel: Path) -> tuple[str, ...]:
    parts = [transliterate(part) for part in rel.parts]
    if any("pdo zapusk" in part for part in parts):
        index = next(i for i, part in enumerate(parts) if "pdo zapusk" in part)
        tail = parts[index + 1:-1]
        if not tail:
            group = "Application"
        elif tail[0] == ".build":
            group = "Build"
        elif tail[0] == "dist":
            group = "Package"
        elif tail[0] == "runtime":
            group = "Data"
        elif tail[0] == "tools":
            group = "Tools"
        else:
            group = "Add-ons"
        return ("PDO", group)
    if any("18.11.2026" in part for part in parts):
        if any("pdo zapusk" in part for part in parts):
            return ("PDO", "Application")
        if any(part.endswith(".rar") for part in parts):
            return ("PDO", "Archive")
        if any(part.endswith((".sql", ".db", ".sqlite", ".sqlite3")) for part in parts):
            return ("PDO", "Database")
        return ("PDO", "Documents")
    if any("pdo zapusk" in part for part in parts):
        return ("PDO", "Application")
    return ("OIT",)


def output_name(name: str) -> str:
    path = Path(name)
    return transliterate(path.stem) + path.suffix


def destination(rel: Path, category: str | None = None, content: str = "") -> Path:
    category = category or classify(rel, content)
    filename = output_name(rel.name)
    if category == "projects":
        return Path(CATEGORIES[category], *project_bucket(rel), filename)
    sub = subcategory(rel, category, content)
    return Path(CATEGORIES[category], SUBCATEGORIES[category][sub], filename)


def destination_directory(rel: Path, category: str | None = None) -> Path:
    category = category or classify(rel)
    if category == "projects":
        return Path(CATEGORIES[category], *project_bucket(rel))
    sub = subcategory(rel, category)
    return Path(CATEGORIES[category], SUBCATEGORIES[category][sub])


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def inventory(root: Path) -> list[dict]:
    paths = []
    for current, dirs, files in os.walk(root, followlinks=False):
        dirs[:] = sorted(d for d in dirs if not (Path(current) == root and d == ".git"))
        base = Path(current)
        for name in sorted(files):
            source = base / name
            if source.is_symlink():
                raise RuntimeError(f"symlink requires manual handling: {source}")
            rel = source.relative_to(root)
            if len(rel.parts) == 1 and name in OMIT_TOP_LEVEL:
                continue
            paths.append((source, rel))
    with ThreadPoolExecutor(max_workers=8) as executor:
        contents = list(executor.map(lambda pair: extract_text(pair[0]), paths))
    rows = []
    for (source, rel), content in zip(paths, contents):
        category_key = classify(rel, content)
        target_rel = destination(rel, category_key, content)
        rows.append({
            "source": rel.as_posix(), "destination": target_rel.as_posix(),
            "category": CATEGORIES[category_key],
            "supported_document": source.suffix.lower() in SUPPORTED,
            "content_analyzed": bool(content), "size": source.stat().st_size,
            "sha256": sha256(source),
        })
    return rows


def build_report(root: Path, rows: list[dict]) -> str:
    files_by_cat = Counter(row["category"] for row in rows)
    docs_by_cat = Counter(row["category"] for row in rows if row["supported_document"])
    source_files = sum(1 for p in root.rglob("*") if p.is_file())
    directories = sum(1 for p in root.rglob("*") if p.is_dir())
    document_count = sum(row["supported_document"] for row in rows)
    analyzed_count = sum(row["content_analyzed"] for row in rows)
    matrix = [
        ("A. Preserve current branches", 3, 5, 2, 4, 2),
        ("B. One flat topic list", 5, 2, 5, 3, 2),
        ("C. Group by format", 2, 1, 5, 4, 1),
        ("D. Topic then short subtopic", 5, 4, 5, 4, 4),
        ("E. Topics plus separate projects", 5, 5, 4, 4, 5),
    ]
    weights = (0.30, 0.25, 0.20, 0.10, 0.15)
    lines = [
        "# Archive structure audit and proposed hierarchy", "", f"Source: `{root}`",
        f"Generated (UTC): `{datetime.now(UTC).isoformat()}`", "", "## Inventory coverage",
        f"- Walked visible directories without following symlinks: **{directories} directories**, **{source_files} files** before excluding an old sorter journal.",
        f"- Reorganizes **{len(rows)} files**, including **{document_count} supported Office/PDF documents**; other files are retained with their branch.",
        "- SHA-256 is recorded for every file; `manifest.csv` maps every source path to its destination.",
        "- The old `.uzda-sort-undo.json` is omitted because it refers to a previous run.",
        f"- Text was extracted for **{analyzed_count} of {document_count}** supported documents. Classification uses names, path segments, and extracted text; unreadable files are not guessed from extensions.",
        "", "## Alternatives and criteria", "Scores are 1–5, where 5 is best. Weights: search 30%, context 25%, shallow hierarchy 20%, low migration risk 10%, growth 15%. Scores are comparative estimates, not measured search times.",
        "", "| Option | Search | Context | Depth | Risk | Growth | Weighted |", "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for name, *values in matrix:
        score = sum(value * weight for value, weight in zip(values, weights))
        lines.append(f"| {name} | " + " | ".join(str(value) for value in values) + f" | {score:.2f} |")
    lines += [
        "", "### Review 1: Search and cognitive load",
        "Grouping by file format was rejected because it makes users remember extensions instead of document purpose. Short topics provide a more direct entry point than source owners.",
        "", "### Review 2: Context and cohesion",
        "One flat folder per topic could mix unrelated projects. Project materials remain separate; application, build, package, and data files use short subgroups. Exact source paths remain in the manifest.",
        "", "### Review 3: Balance",
        "Large project trees are split by purpose instead of placed in one catch-all folder. Categories are not artificially equalized because real process volumes differ.",
        "", "### Review 4: Depth, errors, and rollback",
        "Regular topics use at most two folder levels; project files use at most three. Ambiguous files go to `Review/Check`. The manifest preserves exact source paths and collisions receive a short hash.",
        "", "## Selected hierarchy", "```text",
        "Production/Planning/file", "Finance/Accounting/file", "Supply/Contracts/file",
        "Quality/Defects/file", "People/Timekeeping/file", "Technology/Systems/file",
        "Governance/Processes/file", "Maintenance/Equipment/file", "Projects/OIT/files",
        "Projects/PDO/Application/files", "Projects/PDO/Build/files", "Projects/PDO/Package/files",
        "Projects/PDO/Data/files", "Projects/PDO/Tools/files", "Projects/PDO/Database/files",
        "Projects/PDO/Documents/files", "Projects/PDO/Archive/files", "Review/Check/file", "```",
        "Regular documents use at most two folder levels; project documents use at most three. The manifest retains original owners and exact source paths.",
        "", "## Distribution", "| Category | All files | Supported documents |", "|---|---:|---:|",
    ]
    for category in CATEGORIES.values():
        lines.append(f"| `{category}` | {files_by_cat[category]} | {docs_by_cat[category]} |")
    lines += ["", "### Subcategory balance"]
    for category, top_name in CATEGORIES.items():
        sub_counts = Counter(
            "/".join(Path(row["destination"]).parts[1:-1]) if row["category"] == CATEGORIES["projects"] else Path(row["destination"]).parts[1]
            for row in rows if row["category"] == top_name
        )
        lines.append(f"- `{top_name}`: " + ", ".join(f"{name}: {count}" for name, count in sorted(sub_counts.items())))
    lines += ["", "## Source directory mapping", "| Source directory | Destination folder |", "|---|---|"]
    for directory in sorted((p for p in root.rglob("*") if p.is_dir()), key=lambda p: (len(p.relative_to(root).parts), p.as_posix().casefold())):
        rel = directory.relative_to(root)
        category = classify(rel)
        lines.append(f"| `{rel.as_posix()}` | `{destination_directory(rel, category).as_posix()}` |")
    lines += [
        "", "## Limits and verification",
        "- `Review` contains files whose signals remain ambiguous and should be checked manually.",
        "- Folder depth is checked automatically: at most three folder levels, or two for regular topics.",
        "- Before publishing, file counts, sizes, and source/copy SHA-256 hashes are checked.",
        "- Originals are never removed; a prior destination copy is retained until verification completes.", "",
    ]
    return "\n".join(lines)


def plan(source: Path, target: Path) -> int:
    source, target = source.resolve(), target.resolve()
    if not source.is_dir() or not target.is_dir():
        raise RuntimeError("source and existing sorted-copy directory must both exist")
    if source == target or source in target.parents or target in source.parents:
        raise RuntimeError("source and target must be separate, non-nested directories")
    rows = inventory(source)
    destinations = [row["destination"].casefold() for row in rows]
    collisions = {name for name, count in Counter(destinations).items() if count > 1}
    used = set(destinations)
    for row in rows:
        if row["destination"].casefold() not in collisions:
            continue
        path = Path(row["destination"])
        digest = hashlib.sha256(row["source"].encode("utf-8")).hexdigest()[:8]
        candidate = path.with_name(f"{path.stem} [{digest}]{path.suffix}")
        while candidate.as_posix().casefold() in used:
            digest = hashlib.sha256((digest + row["source"]).encode("utf-8")).hexdigest()[:8]
            candidate = path.with_name(f"{path.stem} [{digest}]{path.suffix}")
        used.add(candidate.as_posix().casefold())
        row["destination"] = candidate.as_posix()
    if any(len(Path(row["destination"]).parts) > 4 for row in rows):
        raise RuntimeError("destination exceeds the maximum of three folder levels")
    report = build_report(source, rows)
    plan_path = target.parent / f".{target.name}.reorg-plan.json"
    plan_path.write_text(json.dumps({"source": str(source), "target": str(target), "rows": rows, "report": report}, ensure_ascii=True), encoding="utf-8")
    print(f"Plan created: {plan_path}")
    print(f"Files: {len(rows)}; supported documents: {sum(row['supported_document'] for row in rows)}")
    for category in CATEGORIES.values():
        count = sum(row["category"] == category for row in rows)
        print(f"{category}: {count} files")
    print("Examples:")
    for row in rows[:12]:
        print(f"  {row['source']} -> {row['destination']}")
    print(f"Documents requiring review: {sum(row['category'] == CATEGORIES['review'] and row['supported_document'] for row in rows)}")
    return 0


def apply(plan_path: Path) -> int:
    data = json.loads(plan_path.read_text(encoding="utf-8"))
    source, target, rows = Path(data["source"]), Path(data["target"]), data["rows"]
    for row in rows:
        path = source / row["source"]
        if not path.is_file() or path.is_symlink() or path.stat().st_size != row["size"] or sha256(path) != row["sha256"]:
            raise RuntimeError(f"source changed since plan creation; refusing to proceed: {path}")
    stage = Path(tempfile.mkdtemp(prefix=f".{target.name}.stage-", dir=target.parent))
    try:
        for current, dirs, _files in os.walk(source, followlinks=False):
            for name in dirs:
                old_dir = Path(current) / name
                if old_dir.is_symlink():
                    raise RuntimeError(f"symlink requires manual handling: {old_dir}")
                if not any(old_dir.iterdir()):
                    rel = old_dir.relative_to(source)
                    (stage / destination_directory(rel)).mkdir(parents=True, exist_ok=True)
        for row in rows:
            src, dst = source / row["source"], stage / row["destination"]
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
        with (stage / "manifest.csv").open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["source", "destination", "category", "supported_document", "content_analyzed", "size", "sha256"])
            writer.writeheader()
            writer.writerows(rows)
        (stage / "README_STRUCTURE.md").write_text(data["report"], encoding="utf-8")
        if len([p for p in stage.rglob("*") if p.is_file()]) != len(rows) + 2:
            raise RuntimeError("staging file count mismatch")
        for row in rows:
            dst = stage / row["destination"]
            if dst.stat().st_size != row["size"] or sha256(dst) != row["sha256"]:
                raise RuntimeError(f"staging checksum mismatch: {row['destination']}")
        backup = target.with_name(f"{target.name}.before-reorg-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}")
        target.rename(backup)
        try:
            stage.rename(target)
        except Exception:
            backup.rename(target)
            raise
        print(f"Reorganized copy published: {target}")
        print(f"Previous copy preserved: {backup}")
        print(f"Copied files: {len(rows)}; SHA-256 verified for every file")
        print(f"Manifest: {target / 'manifest.csv'}")
        print(f"Analysis: {target / 'README_STRUCTURE.md'}")
    finally:
        if stage.exists():
            shutil.rmtree(stage)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p_plan = sub.add_parser("plan")
    p_plan.add_argument("source", type=Path)
    p_plan.add_argument("target", type=Path)
    p_apply = sub.add_parser("apply")
    p_apply.add_argument("plan", type=Path)
    args = parser.parse_args()
    try:
        return plan(args.source, args.target) if args.command == "plan" else apply(args.plan)
    except (OSError, RuntimeError, json.JSONDecodeError) as error:
        print(f"reorganization failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
