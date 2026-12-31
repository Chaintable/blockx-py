"""Ask a model to solve each task, then grade the answers.

    python evals/run.py --model sonnet                     # every task, variants docs and skill
    python evals/run.py --tasks fn_parse_transfer --variants skill
    python evals/run.py --regrade evals/results/<run>      # grade saved answers again, no model
    python evals/run.py --reference [--offline]            # grade reference/: checks the harness
    python evals/run.py --check-skill                      # run the skill's examples in the sandbox

Each attempt runs the AI coding CLI named by $EVAL_AGENT (or --agent) in print mode (-p), in a fresh
directory outside this repository, with file tools only (no shell, no web), so the model works from
what the variant gives it:
    none   nothing but the prompt
    docs   the published documentation (docs.chaintable.com/llms-full.txt) under ./docs
    skill  the documentation plus skills/chaintable-sdk from this repository, in the CLI's project
           skills folder (.<cli name>/skills)
Results go to evals/results/<run>/: one folder per variant and task with the prompt, the model's
answer.py, the CLI transcript and the grade, plus summary.md and summary.json.
--offline skips the Function debug engine (static checks only for Function tasks), for CI.
"""
import argparse
import ast
import concurrent.futures
import datetime
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SKILL = ROOT / "skills" / "chaintable-sdk" / "SKILL.md"
DOCS_URL = "https://docs.chaintable.com/llms-full.txt"
sys.path.insert(0, str(HERE))

from grade import function_findings, grade, run_notebook  # noqa: E402
from tasks import BY_ID, TASKS  # noqa: E402

VARIANTS = {
    "none": {"docs": False, "skill": False},
    "docs": {"docs": True, "skill": False},
    "skill": {"docs": True, "skill": True},
}
TOOLS = "Read,Write,Edit,Glob,Grep,Skill"
SAVE = {
    "function": "Save the Function's code, exactly as it would be saved in Chaintable, to answer.py in the current directory.",
    "notebook": "Save the Notebook's code to answer.py in the current directory.",
}
DOCS_HINT = " The Chaintable documentation is in ./docs."
COMMON = " You cannot run code here. Do not ask questions; make reasonable choices."


def prepare(workdir, variant, agent, docs_text):
    if VARIANTS[variant]["docs"]:
        (workdir / "docs").mkdir()
        (workdir / "docs" / "llms-full.txt").write_text(docs_text)
    if VARIANTS[variant]["skill"]:
        dst = workdir / f".{Path(agent).name}" / "skills" / "chaintable-sdk"
        dst.mkdir(parents=True)
        shutil.copyfile(SKILL, dst / "SKILL.md")


def read_transcript(text):
    """The CLI's final result message, and (tool, path or skill) for each tool call."""
    meta, tools = {}, []
    for line in text.splitlines():
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        if msg.get("type") == "result":
            meta = msg
        for item in (msg.get("message") or {}).get("content") or []:
            if isinstance(item, dict) and item.get("type") == "tool_use":
                inp = item.get("input") or {}
                tools.append((item.get("name"), str(inp.get("file_path") or inp.get("skill") or inp.get("pattern") or "")))
    return meta, tools


def ask_model(task, variant, outdir, args, docs_text):
    prompt = task["prompt"] + "\n\n" + SAVE[task["kind"]] + (DOCS_HINT if VARIANTS[variant]["docs"] else "") + COMMON
    (outdir / "prompt.txt").write_text(prompt)
    cmd = [args.agent, "-p", prompt, "--output-format", "stream-json", "--verbose", "--no-session-persistence",
           "--setting-sources", "project", "--strict-mcp-config",
           "--tools", TOOLS, "--allowedTools", TOOLS, "--permission-mode", "acceptEdits"]
    if args.model:
        cmd += ["--model", args.model]
    if args.max_budget_usd:
        cmd += ["--max-budget-usd", str(args.max_budget_usd)]
    # A nested run must not think it is part of a calling session: drop the variables such a session
    # sets, which all start with the CLI's name.
    prefix = Path(args.agent).name.upper()
    env = {k: v for k, v in os.environ.items() if not k.startswith(prefix)}
    meta, tools = {}, []
    with tempfile.TemporaryDirectory(prefix="ct-eval-") as tmp:
        work = Path(tmp)
        prepare(work, variant, args.agent, docs_text)
        try:
            p = subprocess.run(cmd, cwd=work, capture_output=True, text=True, timeout=args.timeout, env=env)
            (outdir / "transcript.jsonl").write_text(p.stdout)
            (outdir / "agent.stderr").write_text(p.stderr)
            meta, tools = read_transcript(p.stdout)
            if not meta:
                meta = {"error": p.stderr.strip()[-500:] or "no result from the CLI"}
        except subprocess.TimeoutExpired:
            meta = {"error": f"timed out after {args.timeout}s"}
        if (work / "answer.py").exists():
            shutil.copyfile(work / "answer.py", outdir / "answer.py")
    return {
        "cost_usd": meta.get("total_cost_usd"),
        "turns": meta.get("num_turns"),
        "error": meta.get("error") or (meta.get("result") if meta.get("is_error") else None),
        "skill_used": any(name == "Skill" or "SKILL.md" in arg for name, arg in tools),
    }


def attempt(task, variant, rundir, args, docs_text):
    outdir = rundir / variant / task["id"]
    outdir.mkdir(parents=True, exist_ok=True)
    info = ask_model(task, variant, outdir, args, docs_text)
    return finish(task, variant, outdir, args, info)


def finish(task, variant, outdir, args, info):
    result = grade(task["id"], outdir / "answer.py", python=args.python, run_functions=not args.offline)
    result.update(variant=variant, **info)
    (outdir / "grade.json").write_text(json.dumps(result, indent=2, default=str))
    return result


def summarize(results, variants, rundir):
    lines = ["| task | " + " | ".join(variants) + " |", "| --- |" + " --- |" * len(variants)]
    by = {(r["task"], r["variant"]): r for r in results}
    for t in dict.fromkeys(r["task"] for r in results):
        cells = []
        for v in variants:
            r = by.get((t, v))
            if r is None:
                cells.append("")
            elif r["passed"]:
                cells.append("pass")
            else:
                why = (r["static"] + r["failures"] + [r.get("error") or ""])[0]
                cells.append("FAIL: " + str(why).replace("|", "/").replace("\n", " ")[:120])
        lines.append(f"| {t} | " + " | ".join(cells) + " |")
    totals = []
    for v in variants:
        rs = [r for r in results if r["variant"] == v]
        cost = sum(r.get("cost_usd") or 0 for r in rs)
        used = f", skill loaded in {sum(bool(r.get('skill_used')) for r in rs)}" if VARIANTS[v]["skill"] else ""
        totals.append(f"{v}: {sum(r['passed'] for r in rs)}/{len(rs)} passed{used}, ${cost:.2f}")
    text = "\n".join(lines) + "\n\n" + "; ".join(totals) + "\n"
    (rundir / "summary.md").write_text(text)
    (rundir / "summary.json").write_text(json.dumps(results, indent=2, default=str))
    return text


def regrade(rundir, args):
    """Grade the answers of an earlier run again, keeping its cost and transcript facts."""
    rundir = Path(rundir).resolve()
    old = {(r["task"], r["variant"]): r for r in json.loads((rundir / "summary.json").read_text())}
    results, variants = [], []
    for (task_id, variant), r in old.items():
        variants += [variant] if variant not in variants else []
        info = {k: r.get(k) for k in ("cost_usd", "turns", "error", "skill_used")}
        results.append(finish(BY_ID[task_id], variant, rundir / variant / task_id, args, info))
    print(summarize(results, variants, rundir))
    return 0


def run_reference(tasks, args):
    failed = 0
    for t in tasks:
        r = grade(t["id"], HERE / "reference" / f"{t['id']}.py", python=args.python, run_functions=not args.offline)
        failed += not r["passed"]
        print(("pass " if r["passed"] else "FAIL ") + t["id"], *(r["static"] + r["failures"]), sep="\n    ")
    print(f"{len(tasks) - failed}/{len(tasks)} reference answers pass")
    return 1 if failed else 0


def check_skill(args):
    """Every Python example in the skill: Functions pass the Function rules, Notebook code runs in
    the sandbox against the real SDK signatures without raising."""
    text = SKILL.read_text()
    failed = 0
    for m in re.finditer(r"```python\n(.*?)```", text, re.S):
        code, line = m.group(1), text[: m.start()].count("\n") + 1
        if code.startswith("def _("):
            problems = function_findings(ast.parse(code), {"pipeline": False})
        else:
            with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as f:
                f.write(code)
            try:
                _, problems = run_notebook(Path(f.name), {"config": {}}, args.python)
            finally:
                os.unlink(f.name)
        failed += bool(problems)
        print(("FAIL " if problems else "pass ") + f"SKILL.md:{line}", *problems, sep="\n    ")
    return 1 if failed else 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tasks", default="all", help="comma-separated task ids, or all")
    ap.add_argument("--variants", default="docs,skill", help=f"comma-separated, from {', '.join(VARIANTS)}")
    ap.add_argument("--model", help="passed to the CLI as --model")
    ap.add_argument("--max-budget-usd", type=float, help="per-attempt spending cap, passed to the CLI")
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--timeout", type=int, default=600, help="seconds per attempt")
    ap.add_argument("--agent", default=os.environ.get("EVAL_AGENT"), help="the AI coding CLI; default $EVAL_AGENT")
    ap.add_argument("--python", default=sys.executable, help="interpreter with the SDKs installed, for the sandbox")
    ap.add_argument("--offline", action="store_true", help="do not run Function answers on the debug engine")
    ap.add_argument("--reference", action="store_true", help="grade reference/ answers instead of asking a model")
    ap.add_argument("--regrade", metavar="RUN_DIR", help="grade the saved answers of an earlier run again")
    ap.add_argument("--check-skill", action="store_true", help="run the skill's examples in the sandbox")
    args = ap.parse_args()

    if args.check_skill:
        return check_skill(args)
    if args.regrade:
        return regrade(args.regrade, args)
    tasks = TASKS if args.tasks == "all" else [BY_ID[t] for t in args.tasks.split(",")]
    if args.reference:
        return run_reference(tasks, args)
    if not args.agent:
        ap.error("set EVAL_AGENT or pass --agent: the AI coding CLI that answers the tasks")
    variants = args.variants.split(",")
    unknown = set(variants) - VARIANTS.keys()
    if unknown:
        ap.error(f"unknown variants {sorted(unknown)}")
    docs_text = ""
    if any(VARIANTS[v]["docs"] for v in variants):
        with urllib.request.urlopen(DOCS_URL, timeout=60) as resp:
            docs_text = resp.read().decode("utf-8")
    rundir = HERE / "results" / datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    rundir.mkdir(parents=True)
    jobs = [(t, v) for v in variants for t in tasks]
    with concurrent.futures.ThreadPoolExecutor(args.jobs) as pool:
        results = list(pool.map(lambda tv: attempt(tv[0], tv[1], rundir, args, docs_text), jobs))
    print(summarize(results, variants, rundir))
    print(f"details: {rundir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
