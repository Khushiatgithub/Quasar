"""Runs the simulators. The correct code must pass, and each planted mistake must be noticed."""
import os
import subprocess

import pytest

from cluster import ROOT


def run(program, *args):
    path = ROOT / "build" / (program + (".exe" if os.name == "nt" else ""))
    done = subprocess.run([str(path), *map(str, args)], capture_output=True, text=True)
    print(done.stdout, done.stderr)
    assert done.returncode in (0, 1), done.stderr
    return done.returncode == 0, done.stdout


@pytest.mark.parametrize("program, args", [("store", [200]), ("fuzz", [1, 5000]), ("chaos", [1, 300])])
def test_correct_code_passes(program, args):
    ok, output = run(program, *args)
    assert ok, output


@pytest.mark.parametrize("program, seeds, bug, symptom", [
    ("chaos", 100, "vote-twice", "two leaders"),
    ("chaos", 100, "stale-read", "impossible history"),
    ("chaos", 100, "keep-conflicts", "disagrees about entry"),
    ("chaos", 100, "skip-sync", ""),
    ("fuzz", 5000, "commit-old-term", "two different entries were committed"),
])
def test_planted_mistakes_are_caught(program, seeds, bug, symptom):
    ok, output = run(program, 1, seeds, bug)
    assert not ok and symptom in output, output


def test_tuning_helps_with_scans():
    ok, output = run("tuning", 4)
    assert ok, output
