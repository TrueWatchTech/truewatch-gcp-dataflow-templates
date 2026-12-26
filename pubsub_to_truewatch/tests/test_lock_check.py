"""requirements-lock.txt must describe the image.

The real comparison runs in the image build (Dockerfile: check_lock.py after pip check). These tests keep
the checker honest (it must fail on planted drift) and keep the files that name versions in step with the
lock, so a change in one of them shows up here before a build is tried.
"""
import pathlib
import re

import pytest

import check_lock

HERE = pathlib.Path(__file__).resolve().parent.parent
LOCK = check_lock.parse_pins((HERE / "requirements-lock.txt").read_text().splitlines())


def _pins(name):
    out = {}
    for line in (HERE / name).read_text().splitlines():
        m = re.match(r"^([A-Za-z0-9_.-]+)(\[[^\]]*\])?==(\S+)", line.split("#", 1)[0].strip())
        if m:
            out[check_lock.canon(m.group(1))] = m.group(3)
    return out


def test_equal_sets_pass():
    assert check_lock.compare(dict(LOCK), dict(LOCK)) == []


@pytest.mark.parametrize("plant,expect", [
    (lambda d: d.update({"orjson": d["orjson"] + ".post1"}), "version differs: orjson"),
    (lambda d: d.pop("pillow"), "in lock, not installed: pillow"),
    (lambda d: d.update({"extra-pkg": "1.0"}), "installed, not in lock: extra-pkg"),
])
def test_planted_drift_fails(plant, expect):
    installed = dict(LOCK)
    plant(installed)
    problems = check_lock.compare(LOCK, installed)
    assert len(problems) == 1 and problems[0].startswith(expect), problems


def test_two_installed_versions_of_one_package_fail():
    installed = {k: {v} for k, v in LOCK.items()}
    installed["pillow"] = {"12.3.0", "13.0.0"}
    assert check_lock.compare(LOCK, installed)


def test_own_distribution_is_ignored():
    installed = dict(LOCK, **{check_lock.OWN_DISTRIBUTION: "0.1.1"})
    assert check_lock.compare(LOCK, installed) == []


def test_names_are_normalised():
    assert check_lock.parse_pins(["Docstring_Parser==0.18.0"]) == {"docstring-parser": "0.18.0"}


def test_main_exit_codes(tmp_path, capsys):
    lock = tmp_path / "lock.txt"
    lock.write_text("a==1\nb-c==2\n")
    same = tmp_path / "same.txt"
    same.write_text("b_c==2\na==1\n")
    drift = tmp_path / "drift.txt"
    drift.write_text("a==1\nb-c==3\n")
    assert check_lock.main([str(lock), "--installed", str(same)]) == 0
    assert check_lock.main([str(lock), "--installed", str(drift)]) == 1
    assert "version differs: b-c lock 2, installed 3" in capsys.readouterr().out


def test_requirements_pins_match_the_lock():
    pins = _pins("requirements.txt")
    assert {"apache-beam", "pillow", "google-cloud-secret-manager"} <= set(pins)
    for name, version in pins.items():
        assert LOCK.get(name) == version, f"{name}: requirements.txt {version}, lock {LOCK.get(name)}"


def test_dev_pins_match_the_lock():
    for name, version in _pins("requirements-dev.txt").items():
        assert LOCK.get(name) == version, f"{name}: requirements-dev.txt {version}, lock {LOCK.get(name)}"


def test_dockerfile_sdk_base_matches_beam_pin_and_runs_the_check():
    text = (HERE / "Dockerfile").read_text()
    m = re.search(r"^FROM apache/beam_python3\.12_sdk:([\d.]+)@sha256:[0-9a-f]{64}\s*$", text, re.M)
    assert m, "SDK base image not pinned by tag and digest"
    assert m.group(1) == LOCK["apache-beam"]
    assert re.search(r"COPY [^\n]*requirements-lock\.txt[^\n]*check_lock\.py", text)
    assert re.search(r"pip check \\\n && python check_lock\.py requirements-lock\.txt\n", text)
