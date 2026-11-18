"""Folder/prefix selection tests."""

from types import SimpleNamespace

import pytest

from a2c.azure_source import AzureSource
from a2c.config import AzureConfig, normalize_prefixes


def test_normalize_prefixes():
    assert normalize_prefixes(["live/db1"]) == ["live/db1/"]
    assert normalize_prefixes(["/live/db1/"]) == ["live/db1/"]
    assert normalize_prefixes(["live/db1_*"]) == ["live/db1_"]
    assert normalize_prefixes(["a", "a/", "b"]) == ["a/", "b/"]  # de-duplicated
    assert normalize_prefixes(["", "/", "  "]) == []


def test_folder_prefix_does_not_match_sibling_with_same_start():
    # 'live/db1' must become 'live/db1/' so 'live/db1-temp/...' is NOT selected
    (p,) = normalize_prefixes(["live/db1"])
    assert "live/db1/x.gz".startswith(p)
    assert not "live/db1-temp/x.gz".startswith(p)


class FakeContainer:
    def __init__(self, names):
        self.names, self.calls = names, []

    def list_blobs(self, name_starts_with=None, include=None):
        self.calls.append(name_starts_with)
        for n in self.names:
            if name_starts_with is None or n.startswith(name_starts_with):
                yield SimpleNamespace(name=n, size=1, content_settings=None, last_modified=None, etag='"e"',
                                      blob_type="BlockBlob", metadata=None)


def mk_source(prefixes, names):
    s = AzureSource.__new__(AzureSource)
    s.cfg = AzureConfig("s", "rg", "a", "c", prefixes=prefixes)
    s._container = FakeContainer(names)
    return s


NAMES = ["live/a/1", "live/a/2", "live/a-temp/3", "hist/b/4", "other/5"]


def test_list_blobs_multiple_prefixes_dedup_and_counts():
    s = mk_source(normalize_prefixes(["live/a", "hist", "live/a/2*"]), NAMES)
    got = [b.name for b in s.list_blobs()]
    assert got == ["live/a/1", "live/a/2", "hist/b/4"]       # 'live/a-temp' and 'other' excluded, no duplicates
    assert s._container.calls == ["live/a/", "hist/", "live/a/2"]
    assert s.prefix_counts == {"live/a/": 2, "hist/": 1, "live/a/2": 0}


def test_no_prefixes_lists_everything():
    s = mk_source([], NAMES)
    assert len(list(s.list_blobs())) == 5
    assert s._container.calls == [None]


def test_cli_prefix_overrides_config(tmp_path, monkeypatch):
    from a2c import cli
    p = tmp_path / "c.yaml"
    p.write_text("azure: {subscription_id: s, storage_account: a, container: c, prefixes: [from_config]}\n"
                 "cos: {endpoint_url: 'https://e', bucket: b}\n"
                 f"output: {{directory: '{tmp_path}/out'}}\n")
    monkeypatch.setenv("IBM_COS_API_KEY", "k-123456")
    monkeypatch.setenv("IBM_COS_SERVICE_INSTANCE_ID", "crn-123456")
    seen = {}

    def boom(sub):  # stop right after config/prefix handling, before any network call
        seen["prefixes"] = None
        raise SystemExit(99)

    monkeypatch.setattr(cli.AzureSource, "check_az_login", staticmethod(boom))
    with pytest.raises(SystemExit):
        cli.main(["--config", str(p), "--dry-run", "--prefix", "cli/one", "--prefix", "cli/two"])
    from a2c.config import load_config
    assert load_config(str(p)).azure.prefixes == ["from_config/"]
    assert cli.parse_args(["--config", "x", "--dry-run", "--prefix", "a", "--prefix", "b"]).prefix == ["a", "b"]
