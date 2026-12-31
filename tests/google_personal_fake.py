"""Recording discovery-style API with explicit per-test responses."""

import json
from types import SimpleNamespace

from megaton_lib import google_personal as common


class Fake:
    def __init__(self, cli, monkeypatch, tmp_path, capsys):
        self.cli = cli
        self.capsys = capsys
        self.calls = []
        self.writes = []
        self.expected = "owner"
        self.fail = False
        self.log = tmp_path / "private" / "audit"
        key = f"MEGATON_{cli.GUARD.service.upper()}_AUDIT_LOG"
        monkeypatch.setenv(key, str(self.log))
        self.grants = {common.PREFIX + cli.GUARD.service}
        path = tmp_path / "fake"

        def store(account):
            assert account == "alias"
            path.write_text(json.dumps({"scopes": sorted(self.grants)}))
            return path, self.expected

        def oauth(info, scopes):
            assert scopes == info["scopes"] == sorted(self.grants)
            return SimpleNamespace(valid=True, granted_scopes=None)

        monkeypatch.setattr(common.credentials, "store_user_token", store)
        monkeypatch.setattr(
            "google.oauth2.credentials.Credentials.from_authorized_user_info", oauth
        )
        monkeypatch.setattr("googleapiclient.discovery.build", lambda *a, **kw: self)

    def resource(self, name, *methods):
        def method(verb):
            def request(**params):
                headers = {}

                def execute(num_retries=None):
                    action = name + "." + verb
                    self.calls.append((action, params, headers))
                    if verb in ("create", "insert", "patch", "update"):
                        self.writes.append(action)
                        assert num_retries == 0 and self.log.exists()
                        if self.fail:
                            raise TimeoutError("private-content")
                    return self.respond(action, params)

                return SimpleNamespace(execute=execute, headers=headers)

            return request

        return SimpleNamespace(**{k: method(k) for k in methods})

    def invoke(self, name, *args, ok=True):
        code = self.cli.main([name, "--account", "alias", *args])
        data = json.loads(self.capsys.readouterr().out)
        assert data["ok"] is ok and data["exit_code"] == code == int(not ok), data
        assert data["action"] == name
        assert {
            "schema_version",
            "account",
            "applied",
            "verified",
            "errors",
            "next_action",
        } <= data.keys()
        return data

    def records(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()]


def missing_scope(cli, monkeypatch, tmp_path, capsys, args):
    path = tmp_path / "fake"
    path.write_text('{"scopes":[]}')
    monkeypatch.setattr(
        common.credentials, "store_user_token", lambda _: (path, "owner")
    )
    calls = []
    monkeypatch.setattr(
        "googleapiclient.discovery.build", lambda *a, **kw: calls.append(a)
    )
    assert cli.main([*args, "--account", "alias"]) == 1
    data = json.loads(capsys.readouterr().out)
    assert data["next_action"].startswith(
        "megaton auth login --account alias --scopes https://"
    )
    assert not calls
