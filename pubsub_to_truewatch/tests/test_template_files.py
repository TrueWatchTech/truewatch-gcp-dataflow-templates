"""Static checks on files that only Dataflow and Cloud Build read, so their defects show up locally.

Both rules below come from a measured rejection (test project, 2026-11-20), not from documentation:

* ``gcloud dataflow flex-template run`` refused metadata.json regexes containing ``\\s``
  ("invalid escape sequence": Dataflow compiles parameter regexes as POSIX, where Perl classes
  such as ``\\s``, ``\\d`` or ``\\w`` do not exist), and refused ``{2,254}`` / ``{1,255}``
  as "too large" (2,072 > 1,000). The largest bounded repeat Dataflow has accepted from this file
  is ``{0,63}``.
* ``gcloud builds submit --tag`` could not pull the zstd-layered base images.

The GCP Console form validates the same regexes in JavaScript, which has no POSIX bracket
classes either (measured 2026-12-04), so the regexes use only explicit classes that POSIX ERE,
JavaScript and Python read alike.
"""
import json
import pathlib
import re
import shutil
import subprocess

import pytest

HERE = pathlib.Path(__file__).resolve().parent.parent
METADATA = json.loads((HERE / "metadata.json").read_text())
REGEXES = [(p["name"], r) for p in METADATA["parameters"] for r in p.get("regexes", [])]
MAX_ACCEPTED_REPEAT = 63


@pytest.mark.parametrize("name,regex", REGEXES)
def test_no_perl_escape_classes(name, regex):
    # A backslash before a letter or digit is a Perl class or escape; POSIX rejects it.
    assert not re.search(r"\\[A-Za-z0-9]", regex), f"{name}: {regex}"


@pytest.mark.parametrize("name,regex", REGEXES)
def test_bounded_repeats_stay_small(name, regex):
    for m in re.finditer(r"\{(\d+)(?:,(\d*))?\}", regex):
        upper = m.group(2) if m.group(2) is not None else m.group(1)
        if upper:
            assert int(upper) <= MAX_ACCEPTED_REPEAT, f"{name}: {m.group(0)} in {regex}"


# One set of cases for every engine that reads these regexes: Python re (this suite), the GCP
# Console form (JavaScript RegExp; measured 2026-12-04, it parsed "[^/[:space:]]+" as the class
# "[^/[:]" followed by a literal "space:]]+" and refused every real secret id) and POSIX ERE.
CASES = [
    ("inputSubscription",
     ["projects/p-1/subscriptions/logs-sub",
      "projects/example-proj-123456-a1/subscriptions/lb-logs-sub",
      "projects/123456789012/subscriptions/abc",
      "projects/example.com:my-proj/subscriptions/abc"],
     ["projects/p 1/subscriptions/abc", "projects/p/subscriptions/1ab", "projects/p/topics/abc"]),
    ("deadLetterTopic",
     ["projects/p-1/topics/logs-dlq", "projects/123456789012/topics/lb-logs-dlq"],
     ["projects/p/topics/a", "projects/p/topics/ab c"]),
    ("url",
     ["https://dw.example.com:8443", "https://id1-openway.truewatch.com", "https://10.0.0.5:9528/"],
     ["https://dw.example.com?token=x", "https://u@dw.example.com", "https://dw example.com",
      "http://dw.example.com"]),
    ("tokenSecretId",
     ["projects/p/secrets/tw-token/versions/2",
      "projects/example-proj-123456-a1/secrets/x/versions/1",
      "projects/123456789012/secrets/x/versions/1",
      "projects/123456789012/secrets/tw_token/versions/latest",
      "projects/p/secrets/tw-token"],
     ["projects/p/secrets/tw token", "projects/p/secrets/x/versions/v2", "projects/p/q/secrets/x"]),
    ("batchMaxDelaySeconds", ["2.5", "2"], ["2.", "a", "2x5"]),
]


@pytest.mark.parametrize("name,regex", REGEXES)
def test_no_posix_bracket_classes(name, regex):
    # "[:space:]" is POSIX-only; JavaScript reads "[^/[:space:]]" as a class and a literal tail.
    assert "[:" not in regex, f"{name}: {regex}"


@pytest.mark.parametrize("name,good,bad", CASES)
def test_regexes_keep_their_meaning(name, good, bad):
    regex = re.compile(dict(REGEXES)[name])
    for value in good:
        assert regex.fullmatch(value), f"{name} should accept {value}"
    for value in bad:
        assert not regex.fullmatch(value), f"{name} should reject {value}"


NODE = shutil.which("node")
_JS = """
const cases = JSON.parse(require("fs").readFileSync(0, "utf8"));
const out = [];
for (const [regex, flags, value] of cases) {
  let ok;
  try { ok = new RegExp(regex, flags).test(value); } catch (e) { ok = "error: " + e.message; }
  out.push(ok);
}
process.stdout.write(JSON.stringify(out));
"""


@pytest.mark.skipif(NODE is None, reason="node not installed; JavaScript RegExp check not run")
@pytest.mark.parametrize("flags", ["", "u"])
def test_regexes_mean_the_same_in_javascript(flags):
    regexes = dict(REGEXES)
    batch, want = [], []
    for name, good, bad in CASES:
        batch += [[regexes[name], flags, v] for v in good + bad]
        want += [(name, v, True) for v in good] + [(name, v, False) for v in bad]
    # Every regex must also compile, including those without cases.
    batch += [[r, flags, ""] for _, r in REGEXES]
    res = subprocess.run([NODE, "-e", _JS], input=json.dumps(batch), capture_output=True,
                         text=True, check=True, timeout=30)
    got = json.loads(res.stdout)
    wrong = [f"{n} {'accepts' if g is True else 'rejects' if g is False else g}: {v!r}"
             for (n, v, w), g in zip(want, got) if g != w]
    errors = [f"{n}: {g}" for (n, _), g in zip(REGEXES, got[len(want):]) if isinstance(g, str)]
    assert not wrong and not errors, wrong + errors


def _build_commands(text):
    """Every ``gcloud builds submit`` command, backslash-continued lines joined into one."""
    joined = re.sub(r"\\\n", " ", text)
    return [l for l in joined.splitlines() if l.strip().startswith("gcloud builds submit")]


def _host_docker_problems(text):
    submits = _build_commands(text)
    if not submits:
        return ["README has no build command"]
    problems = []
    for cmd in submits:
        if "--tag" in cmd:
            problems.append(f"uses --tag (host Docker): {cmd}")
        # The README runs from the repository root, so the path may carry a directory.
        if not re.search(r"--config[=\s]+(\S*/)?cloudbuild\.yaml(\s|$)", cmd):
            problems.append(f"does not build with --config cloudbuild.yaml: {cmd}")
    return problems


def test_readme_build_does_not_use_host_docker():
    readme = (HERE.parent / "README.md").read_text()
    problems = _host_docker_problems(readme)
    assert not problems, problems


@pytest.mark.parametrize("text", [
    # --tag on a continued line
    'gcloud builds submit pubsub_to_truewatch --project "$PROJECT" \\\n'
    '  --config pubsub_to_truewatch/cloudbuild.yaml \\\n'
    '  --tag "$IMAGE"\n',
    # no --config
    'gcloud builds submit pubsub_to_truewatch --project "$PROJECT" \\\n'
    '  --substitutions "_IMAGE=$IMAGE"\n',
    # --config names another file
    'gcloud builds submit pubsub_to_truewatch \\\n'
    '  --config pubsub_to_truewatch/cloudbuild-old.yaml\n',
    # no build command at all
    "docker build -t x .\n",
])
def test_host_docker_check_catches_bad_build_commands(text):
    assert _host_docker_problems(text)


def test_cloudbuild_builds_in_buildkit_with_gzip_layers():
    text = (HERE / "cloudbuild.yaml").read_text()
    assert re.search(r"moby/buildkit:v[\d.]+@sha256:[0-9a-f]{64}", text), "BuildKit image not pinned by digest"
    assert "--driver docker-container" in text
    assert "compression=gzip" in text and "force-compression=true" in text
    assert "${_IMAGE}" in text and re.search(r"^\s+_IMAGE:", text, re.M)
    assert not re.search(r"^\s*-?\s*docker build\b", text, re.M), "host daemon build would hit zstd layers"
