"""Mocked tests for check_term_relationships (no network)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_ikc_sources as c  # noqa: E402

CAT = "Root >> Cat"


def grp(name, related=(), type_of=(), part_of=(), syn=()):
    p = lambda xs: [f"{CAT} >> {x}" for x in xs]  # noqa: E731
    return {"Name": name, "Category": [CAT], "Related Terms": p(related),
            "Type of Terms": p(type_of), "Part of Terms": p(part_of), "Synonyms": p(syn)}


def res(self_name, other, **kw):
    return {"entity": {"source_name": self_name, "target_name": other, **kw}}


class FakeCl:
    def __init__(self, details):
        self.details = details
        self.l = {n: [{"artifact_id": n}] for n in details}

    def listing(self, base):
        return self.l

    def detail(self, base, meta):
        return self.details[meta["artifact_id"]]

    def path(self, d, aid):
        return CAT


def det(**keys):
    return {"entity": {k: {"resources": v} for k, v in keys.items()}}


def run(groups, details):
    rep = c.Report()
    c.check_term_relationships(rep, FakeCl(details), groups)
    return rep


def test_reverse_link_is_explained():
    groups = [grp("A", related=["B"]), grp("B")]
    d = {"A": det(related_terms=[res("A", "B")]), "B": det(related_terms=[res("B", "A")])}
    rep = run(groups, d)
    assert not rep.rows and not rep.notes


def test_own_link_missing_is_problem():
    groups = [grp("A", related=["B", "C"]), grp("B")]
    d = {"A": det(related_terms=[res("A", "B")]), "B": det(related_terms=[res("B", "A")])}
    rep = run(groups, d)
    assert len(rep.rows) == 1 and "missing related term C" in rep.rows[0][2]


def test_unexplained_extra_is_note_only():
    groups = [grp("A", related=["B"]), grp("B")]
    d = {"A": det(related_terms=[res("A", "B"), res("A", "Z")]),
         "B": det(related_terms=[res("B", "A")])}
    rep = run(groups, d)
    assert not rep.rows
    assert len(rep.notes) == 1 and "unexplained extra related term Z" in rep.notes[0][2]


def test_type_of_inverse_ignored():
    groups = [grp("Child", type_of=["Parent"]), grp("Parent")]
    d = {"Child": det(is_a_type_of_terms=[{"entity": {"parent_name": "Parent", "child_name": "Child"}}]),
         "Parent": det(has_type_terms=[{"entity": {"source_name": "Parent", "target_name": "Child"}}])}
    rep = run(groups, d)
    assert not rep.rows and not rep.notes


def test_type_of_missing_is_problem():
    groups = [grp("Child", type_of=["Parent"]), grp("Parent")]
    d = {"Child": det(), "Parent": det()}
    rep = run(groups, d)
    assert len(rep.rows) == 1 and "missing type of term Parent" in rep.rows[0][2]
