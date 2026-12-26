"""Compare requirements-lock.txt with the packages a Python environment really has installed.

The image build runs this inside the finished image (see Dockerfile), so an image whose packages differ
from the lock fails to build and is never pushed. The lock is what Dependabot and readers see; this keeps it
equal to what the workers run.

Usage:
  python check_lock.py requirements-lock.txt                # compare with this interpreter's packages
  python check_lock.py requirements-lock.txt --installed F  # compare with a name==version list in file F
  python check_lock.py --freeze                             # print this interpreter's packages in lock form

Exit 0 when lock and installed set are equal (names compared after PEP 503 normalisation), 1 on drift.
The template's own distribution is ignored: it is installed from this directory, not pinned in the lock.
"""
import argparse
import re
import sys
from importlib import metadata

OWN_DISTRIBUTION = "truewatch-pubsub-to-truewatch"


def canon(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def parse_pins(lines):
    """name==version lines -> {canonical name: version}. Comments and blank lines are skipped."""
    pins = {}
    for raw in lines:
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        m = re.fullmatch(r"([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;]+)", line)
        if not m:
            raise ValueError(f"not a name==version pin: {raw.rstrip()}")
        name = canon(m.group(1))
        if name in pins:
            raise ValueError(f"pinned twice: {name}")
        pins[name] = m.group(2)
    return pins


def installed_packages():
    found = {}
    for dist in metadata.distributions():
        name = dist.metadata["Name"]
        if not name:
            continue
        found.setdefault(canon(name), set()).add(dist.version)
    return found


def compare(lock, installed):
    """Return a list of drift lines; empty means equal. installed values may be a version or a set."""
    problems = []
    inst = {k: (v if isinstance(v, set) else {v}) for k, v in installed.items() if k != OWN_DISTRIBUTION}
    lock = {k: v for k, v in lock.items() if k != OWN_DISTRIBUTION}
    for name in sorted(set(lock) | set(inst)):
        if name not in inst:
            problems.append(f"in lock, not installed: {name}=={lock[name]}")
        elif name not in lock:
            problems.append(f"installed, not in lock: {name}=={'/'.join(sorted(inst[name]))}")
        elif inst[name] != {lock[name]}:
            problems.append(f"version differs: {name} lock {lock[name]}, installed {'/'.join(sorted(inst[name]))}")
    return problems


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("lock", nargs="?")
    ap.add_argument("--installed", help="file with name==version lines instead of this interpreter")
    ap.add_argument("--freeze", action="store_true", help="print installed packages in lock form")
    args = ap.parse_args(argv)

    if args.freeze:
        for name, versions in sorted(installed_packages().items()):
            if name != OWN_DISTRIBUTION:
                for v in sorted(versions):
                    print(f"{name}=={v}")
        return 0
    if not args.lock:
        ap.error("lock file required")

    with open(args.lock) as f:
        lock = parse_pins(f)
    if args.installed:
        with open(args.installed) as f:
            installed = parse_pins(f)
    else:
        installed = installed_packages()
    problems = compare(lock, installed)
    for p in problems:
        print(p)
    n = len([k for k in lock if k != OWN_DISTRIBUTION])
    if problems:
        print(f"check_lock: FAIL, {len(problems)} difference(s) between {args.lock} and the installed packages")
        return 1
    print(f"check_lock: OK, {n} packages in {args.lock} equal the installed set")
    return 0


if __name__ == "__main__":
    sys.exit(main())
