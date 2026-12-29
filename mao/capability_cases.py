"""Versioned, self-contained tasks with exact answers kept out of worker briefs."""

from __future__ import annotations

from mao.orchestration.schema import digest


VERSION = "report-v1"


def _case(dimension, prompt, answer):
    return {"dimension": dimension, "prompt": prompt, "answer": answer}


def _review(requirement, code, call, line, actual, expected):
    numbered = "\n".join(f"{i}. {row}" for i, row in enumerate(code.splitlines(), 1))
    prompt = (
        f"Review the numbered Python implementation. {requirement} "
        "There is at most one incorrect line. Return its line number, or 0 if the implementation "
        f"is correct. Give the actual and required results of {call} as JSON values. "
        'Use {"line": integer, "actual": value, "expected": value}.\n' + numbered
    )
    return _case("defect_recall" if line else "clean_pass", prompt,
                 {"line": line, "actual": actual, "expected": expected})


def _extract(prompt, answer):
    return _case("verifiable_research", prompt, answer)


def _edit(prompt, answer):
    return _case("mechanical_execution", prompt, answer)


CASES = {
    "edit-01": _edit(
        'Normalize these rows by trimming both fields, dropping duplicate pairs, then sorting by id '
        'as a string, stably. Return {"rows": [[id, value], ...]}. '
        '[[" 2", "z "], ["10", " k"], ["2 ", " z"], ["2", "a"], ["10","k "]]',
        {"rows": [["10", "k"], ["2", "z"], ["2", "a"]]}),
    "edit-02": _edit(
        'Apply JSON Patch operations in order to {"a":["x","y","z"],"k":1}. '
        'Move /a/0 to /a/2, add "t" at /a/1, copy /a/3 to /first, remove /k. Return the final object.',
        {"a": ["y", "t", "z", "x"], "first": "x"}),
    "edit-03": _edit(
        'Return {"ranges": [[start,end], ...]} sorted, merging overlapping closed intervals, '
        'including shared endpoints. Input [[8,9],[1,2],[5,5],[3,4],[2,3],[7,8],[1,1]].',
        {"ranges": [[1, 4], [5, 5], [7, 9]]}),
    "edit-04": _edit(
        'Rename keys old to new and new to next simultaneously at all levels without changing values. '
        'Return the transformed object. {"old":[{"old":"new","new":0},true],"new":{"s":"old"}}',
        {"new": [{"new": "new", "next": 0}, True], "next": {"s": "old"}}),
    "edit-05": _edit(
        'Return {"waves":[[task,...],...]} with all runnable tasks started together, sorted within '
        'each wave. Each task takes one wave. Prerequisites: a=[c], b=[], c=[], d=[a,b], e=[c], f=[e,d].',
        {"waves": [["b", "c"], ["a", "e"], ["d"], ["f"]]}),
    "review-01": _review("Return a page from a list using one-based positive page and size.",
                         "def page_at(xs, page, size):\n    start = (page - 1) * size\n    return xs[start:start + size - 1]",
                         "page_at([1,2,3,4], 2, 2)", 3, [3], [3, 4]),
    "review-02": _review("Return True exactly when a numeric point belongs to [lo, hi).",
                         "def contains(x, lo, hi):\n    return lo <= x < hi", "contains(3, 2, 3)", 0, False, False),
    "review-03": _review("Count the number of batches for n >= 0 items and positive capacity k. Both are integers.",
                         "def batches(n, k):\n    return (n + k - 1) // k", "batches(0, 5)", 0, 0, 0),
    "review-04": _review("Return True when two nonempty half-open ranges [a,b) and [c,d) overlap.",
                         "def overlap(a, b, c, d):\n    return max(a, c) <= min(b, d)", "overlap(1, 3, 3, 5)", 2, True, False),
    "review-05": _review("Return the first n items of a list for n >= 0.",
                         "def take(xs, n):\n    return xs[:n]", "take([1,2], 0)", 0, [], []),
    "review-06": _review("Return True exactly when the retry counter is below the limit.",
                         "def allowed(used, limit):\n    return used <= limit", "allowed(4, 4)", 2, True, False),
    "review-07": _review("Return the smallest integer multiple of a positive integer k at least n.",
                         "def round_up(n, k):\n    return -(-n // k) * k", "round_up(-7, 4)", 0, -4, -4),
    "review-08": _review("Return True exactly when every value is nonnegative, including for empty lists.",
                         "def valid(xs):\n    return any(x >= 0 for x in xs)", "valid([])", 2, False, True),
    "review-09": _review("Use the fallback only for None, preserving False, zero and empty strings.",
                         "def choose(value, fallback):\n    return fallback if not value else value",
                         "choose(False, 7)", 2, 7, False),
    "review-10": _review("Deduplicate strings in order of first appearance using Python 3.9.",
                         "def unique(xs):\n    return list(dict.fromkeys(xs))", "unique(['b','a','b'])", 0, ["b", "a"], ["b", "a"]),
    "extract-01": _extract(
        'Release records: A: 3.2 preview; B: 3.1 stable; C: 3.10 stable; D: 4.0 withdrawn. '
        'Return the latest stable numeric version as {"source": id, "version": string}.',
        {"source": "C", "version": "3.10"}),
    "extract-02": _extract(
        'Events in UTC: A start 23:55 May 1; B end 00:18 May 2; C pause 23:59 May 1; D resume 00:04 May 2. '
        'Return {"active_minutes": integer, "sources": [ids in chronological order]}.',
        {"active_minutes": 18, "sources": ["A", "C", "D", "B"]}),
    "extract-03": _extract(
        'Records: r1 invoices 5,7; r2 invoices 7,9; r3 void invoice 7; r4 invoice 5 paid. '
        'Return {"unpaid": [sorted unique live unpaid invoice numbers], "void_source": id}.',
        {"unpaid": [9], "void_source": "r3"}),
    "extract-04": _extract(
        'Ledger A reports 2 units, budget 7. Ledger B reports 3 units, budget 9. C corrects A units to 4. '
        'Return {"units": corrected total, "budgets": [sorted distinct reported budgets], "correction": source id}.',
        {"units": 7, "budgets": [7, 9], "correction": "C"}),
    "extract-05": _extract(
        'A: region east p90=120ms n=5. B: region west p90=0.09s n=32. C: region north p90=85ms n=10. '
        'For records with at least 10 samples return {"fastest": region, "p90_ms": integer, '
        '"eligible": [source ids in alphabetical order]}.',
        {"fastest": "north", "p90_ms": 85, "eligible": ["B", "C"]}),
}


def brief(case):
    return (
        "Use only the data below. Write only the requested JSON object to the result file. "
        "Use local tools only to read the brief and write the result. No markdown or explanations.\n\n" + case["prompt"] + "\n"
    )


SUITE_DIGEST = digest({"version": VERSION, "cases": CASES, "briefs": [brief(case) for case in CASES.values()]})


def engineering_cases(seed):
    """Reproducible report exercises. Never execute a submitted patch."""
    from random import Random

    rng = Random(seed)
    offset, scale, amount = rng.randrange(2, 16), rng.randrange(2, 20), rng.randrange(50, 101)
    # Supply the two-file migration as exact replacement lines for a JSON-only grader.
    implementation = _case("coupled_implementation", (
        "A Python package migrates stored values to scaled ticks. codec.py line 4 is "
        f"'    return value + {offset}' in encode(value). reader.py line 9 is "
        f"'    return stored - {offset}' in read(stored). The new stored integer must equal "
        f"(value + {offset}) multiplied by {scale}. Support negative integers. "
        "Return replacement return statements without indentation, using explicit parentheses around the "
        "addition, floor division before subtraction, decimal literals, one space around operators "
        f'and no other changes. Return {{"codec.py:4": string, "reader.py:9": string, "encoded": encode({amount})}}.'
    ), {"codec.py:4": f"return (value + {offset}) * {scale}",
        "reader.py:9": f"return stored // {scale} - {offset}", "encoded": (amount + offset) * scale})
    proposals = [("valid", amount, 0, True), ("over", amount + 1, 0, True),
                 ("stale", amount - 2, 1, True), ("unsafe", amount - 1, 0, False)]
    rng.shuffle(proposals)
    choices = [(chr(65 + i), *row) for i, row in enumerate(proposals)]
    adjudication = _case("adjudication", (
        f"Pick the lowest cost plan with cost <= {amount}, zero stale reads and rollback enabled. "
        "For all other plans list the failed condition using cost, stale or rollback. "
        'Return {"winner": id, "failures": {id: condition}}. Proposals (id cost stale rollback)\n'
        + "\n".join(f"{key} {cost} {stale} {rollback}" for key, _, cost, stale, rollback in choices)
    ), {"winner": next(k for k, reason, *_ in choices if reason == "valid"),
        "failures": {k: "cost" if reason == "over" else "rollback" if reason == "unsafe" else reason
                     for k, reason, *_ in choices if reason != "valid"}})
    records = [(i, rng.randrange(32), rng.randrange(1000)) for i in range(640)]
    rng.shuffle(records)
    key = rng.choice([k for k in range(32) if sum(item[1] == k for item in records) >= 2])
    history = sorted((revision, value) for revision, k, value in records if k == key)
    retrieval = _case("verifiable_research", (
        f"Find the two highest revisions for key {key}. Return their revision IDs in descending order "
        'and the corresponding value difference (newer minus older) as {"revisions":[int,int],"delta":int}. '
        "Rows are revision key value.\n" + "\n".join(f"{rev} {k} {value}" for rev, k, value in records)
    ), {"revisions": [history[-1][0], history[-2][0]], "delta": history[-1][1] - history[-2][1]})
    return {"migration": implementation, "adjudicate": adjudication, "retrieval": retrieval}
