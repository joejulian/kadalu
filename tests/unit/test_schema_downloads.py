"""Keep validation strict while reducing repeated remote schema requests."""

from contextlib import closing
import importlib.util
from io import BytesIO
from pathlib import Path
from urllib.error import HTTPError, URLError

import pytest


SPEC = importlib.util.spec_from_file_location(
    "schema_downloads", Path(__file__).parents[1] / "ci/cache_kubernetes_schemas.py")
SCHEMAS = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SCHEMAS)


def test_schema_names_deduplicate_documents_and_match_group_suffixes(tmp_path):
    path = tmp_path / "example.yaml"
    path.write_text("""apiVersion: v1
kind: Namespace
---
apiVersion: v1
kind: Namespace
---
apiVersion: apps/v1
kind: Deployment
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
---
apiVersion: security.openshift.io/v1
kind: SecurityContextConstraints
""")
    assert SCHEMAS.schema_names([path, path]) == [
        "clusterrole-rbac-v1.json", "deployment-apps-v1.json", "namespace-v1.json"]


@pytest.mark.parametrize("error", [
    HTTPError("https://example.invalid/schema", 429, "rate limit", {}, None),
    HTTPError("https://example.invalid/schema", 503, "unavailable", {}, None),
    URLError("connection interrupted"), TimeoutError(),
])
def test_transient_download_failure_retries_the_same_pinned_url(error):
    calls, pauses = [], []

    def opener(url, timeout):
        calls.append((url, timeout))
        if len(calls) == 1:
            raise error
        return closing(BytesIO(b'{"type":"object"}'))

    assert SCHEMAS.fetch("namespace-v1.json", opener, pauses.append) == b'{"type":"object"}'
    assert len(calls) == 2 and calls[0] == calls[1]
    assert calls[0][0] == SCHEMAS.SCHEMA_ROOT + "namespace-v1.json"
    assert pauses == [1]


def test_missing_schema_does_not_retry_or_skip_validation():
    pauses = []

    def opener(_url, timeout):
        assert timeout == 30
        raise HTTPError("https://example.invalid/schema", 404, "missing", {}, None)

    with pytest.raises(HTTPError):
        SCHEMAS.fetch("missing-v1.json", opener, pauses.append)
    assert pauses == []


def test_transport_retry_budget_is_finite():
    calls, pauses = [], []

    def opener(_url, timeout):
        calls.append(timeout)
        raise URLError("unavailable")

    with pytest.raises(URLError):
        SCHEMAS.fetch("namespace-v1.json", opener, pauses.append, attempts=3)
    assert len(calls) == 3 and pauses == [1, 2]


@pytest.mark.parametrize("data", [b'not json', b'[]'])
def test_invalid_schema_content_fails_closed(data):
    def opener(_url, timeout):
        assert timeout == 30
        return closing(BytesIO(data))

    with pytest.raises(ValueError):
        SCHEMAS.fetch("namespace-v1.json", opener)
