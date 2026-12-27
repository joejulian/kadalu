"""Materialize pinned schemas once before kubeconform's parallel validation."""

import json
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

import yaml


SCHEMA_ROOT = (
    "https://raw.githubusercontent.com/yannh/kubernetes-json-schema/"
    "c8f4e61c63bc529749125ac566bccc6986e08d45/v1.36.0-standalone-strict/"
)
SKIPPED = {("apiextensions.k8s.io/v1", "CustomResourceDefinition"),
           ("security.openshift.io/v1", "SecurityContextConstraints")}


def schema_names(paths):
    """Match kubeconform's resource-kind and group/version filename suffixes."""
    names = set()
    for path in paths:
        for obj in yaml.safe_load_all(Path(path).read_text(encoding="utf-8")):
            if obj is None:
                continue
            version, kind = obj["apiVersion"], obj["kind"]
            if (version, kind) in SKIPPED:
                continue
            if (not re.fullmatch(r"[A-Za-z][A-Za-z0-9]*", kind)
                    or not re.fullmatch(r"(?:[a-z0-9.-]+/)?v[0-9]+(?:(?:alpha|beta)[0-9]+)?",
                                        version)):
                raise ValueError("Invalid Kubernetes resource identity")
            group, separator, api_version = version.rpartition("/")
            suffix = "-" + group.split(".")[0] if separator else ""
            names.add(f"{kind.lower()}{suffix}-{api_version}.json")
    return sorted(names)


def fetch(name, opener=urlopen, pause=time.sleep, attempts=5):
    """Retry transient transport failures, without ignoring missing schemas."""
    for attempt in range(attempts):
        try:
            with opener(SCHEMA_ROOT + name, timeout=30) as response:
                data = response.read()
            if not isinstance(json.loads(data), dict):
                raise ValueError("Schema must be a JSON object")
            return data
        except (URLError, TimeoutError) as error:
            if isinstance(error, HTTPError) and error.code not in (429, 500, 502, 503, 504):
                raise
            if attempt + 1 == attempts:
                raise
            pause(2 ** attempt)
    raise ValueError("A positive attempt budget is required")


def main(arguments):
    """Publish complete local schema files, then let validation fail closed."""
    destination = Path(arguments[0])
    destination.mkdir(parents=True, exist_ok=True)
    names = schema_names(arguments[1:])
    for name in names:
        data = fetch(name)
        temporary = destination / (name + ".new")
        temporary.write_bytes(data)
        temporary.replace(destination / name)
    print(f"Fetched {len(names)} unique pinned Kubernetes schemas")


if __name__ == "__main__":
    main(sys.argv[1:])
