"""Tests for the editor-selection and workspace-provisioning shell scripts in infra/.

`infra/lib/editor.sh` (laptop side) and `infra/ensure-workspace.sh` (server side,
piped over SSH by `dev-login.sh`) are exercised against a temporary HOME. External
tools (`claude`, the Positron server binary, Ollama) are replaced by fakes, so no
test touches the network or the real home directory.
"""

from __future__ import annotations

import http.server
import json
import os
import shutil
import subprocess
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
INFRA = REPO_ROOT / "infra"
EDITOR_LIB = INFRA / "lib" / "editor.sh"
ENSURE_WORKSPACE = INFRA / "ensure-workspace.sh"
EXTENSIONS_FILE = INFRA / "editor-extensions.txt"
VSCODE_EXTENSIONS_FILE = INFRA / "vscode-extensions.txt"
POSITRON_EXTENSIONS_FILE = INFRA / "positron-extensions.txt"

# No editor launchers live here, so lookups only succeed through what a test sets up.
MINIMAL_PATH = "/usr/bin:/bin"

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None or shutil.which("perl") is None,
    reason="bash and perl are required",
)


def run_bash(script: str, home: Path, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "HOME": str(home), "XDG_CONFIG_HOME": str(home / ".config")}
    env.update(extra_env or {})
    return subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True, check=False)


def sourced(function_call: str) -> str:
    return f'source "{EDITOR_LIB}"\n{function_call}'


@pytest.fixture
def home(tmp_path: Path) -> Path:
    path = tmp_path / "home"
    path.mkdir()
    return path


# ---------------------------------------------------------------------------
# lib/editor.sh
# ---------------------------------------------------------------------------


def test_scripts_are_valid_bash() -> None:
    for script in [
        EDITOR_LIB,
        ENSURE_WORKSPACE,
        INFRA / "dev-login.sh",
        INFRA / "install-ollama.sh",
        INFRA / "install-playwright-mcp.sh",
        INFRA / "dev-setup.sh",
    ]:
        result = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True, check=False)
        assert result.returncode == 0, f"{script.name}: {result.stderr}"


@pytest.mark.parametrize(("name", "label"), [("vscode", "VS Code"), ("positron", "Positron")])
def test_editor_validate_accepts_known_editors(home: Path, name: str, label: str) -> None:
    result = run_bash(sourced(f'editor_validate {name} && echo "$EDITOR_LABEL"'), home)
    assert result.returncode == 0
    assert result.stdout.strip() == label


def test_editor_validate_rejects_unknown_editor(home: Path) -> None:
    assert run_bash(sourced("editor_validate vim"), home).returncode == 1
    assert run_bash(sourced("editor_validate cursor"), home).returncode == 1


def _fake_executable(path: Path, body: str = "#!/bin/sh\nexit 0\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    path.chmod(0o755)
    return path


def test_editor_find_cli_prefers_override_then_path_then_app_bundle(home: Path, tmp_path: Path) -> None:
    override = _fake_executable(tmp_path / "custom" / "code")
    result = run_bash(sourced("editor_find_cli positron"), home, {"POSITRON_BIN": str(override)})
    assert result.stdout.strip() == str(override)

    on_path = _fake_executable(tmp_path / "bin" / "positron")
    result = run_bash(sourced("editor_find_cli positron"), home, {"PATH": f"{on_path.parent}:{os.environ['PATH']}"})
    assert result.stdout.strip() == str(on_path)

    # Positron's bundled launcher is named `code`, not `positron`.
    bundle = _fake_executable(home / "Applications/Positron.app/Contents/Resources/app/bin/code")
    result = run_bash(sourced("editor_find_cli positron"), home, {"PATH": MINIMAL_PATH})
    assert result.stdout.strip() == str(bundle)


def test_editor_find_cli_finds_vscode_as_code(home: Path, tmp_path: Path) -> None:
    on_path = _fake_executable(tmp_path / "bin" / "code")
    result = run_bash(sourced("editor_find_cli vscode"), home, {"PATH": f"{on_path.parent}:{MINIMAL_PATH}"})
    assert result.stdout.strip() == str(on_path)

    bundle = _fake_executable(home / "Applications/Visual Studio Code.app/Contents/Resources/app/bin/code")
    result = run_bash(sourced("editor_find_cli vscode"), home, {"PATH": MINIMAL_PATH})
    assert result.stdout.strip() == str(bundle)


def test_editor_find_cli_returns_nonzero_when_missing(home: Path) -> None:
    result = run_bash(sourced("editor_find_cli positron"), home, {"PATH": MINIMAL_PATH})
    assert result.returncode == 1
    assert result.stdout.strip() == ""


def test_ensure_json_setting_creates_file(home: Path) -> None:
    path = home / "s" / "settings.json"
    result = run_bash(sourced(f'ensure_json_setting "{path}" "a.b" \'"x"\''), home)
    assert result.returncode == 0
    assert json.loads(path.read_text()) == {"a.b": "x"}


def test_ensure_json_setting_inserts_into_jsonc_and_keeps_comments(home: Path) -> None:
    path = home / "settings.json"
    original = '// my settings {\n{\n  // keep me\n  "editor.fontSize": 14,\n}\n'
    path.write_text(original)
    result = run_bash(sourced(f'ensure_json_setting "{path}" "a.b" true'), home)
    assert result.returncode == 0
    text = path.read_text()
    assert "// keep me" in text
    assert "// my settings {" in text
    assert text.index('"a.b": true') > text.index("{\n", len("// my settings {\n"))
    assert (home / "settings.json.bak-dev-login").read_text() == original


def test_ensure_json_setting_handles_empty_object(home: Path) -> None:
    path = home / "settings.json"
    path.write_text("{}\n")
    run_bash(sourced(f'ensure_json_setting "{path}" "k" 1'), home)
    assert json.loads(path.read_text()) == {"k": 1}


def test_ensure_json_setting_never_overrides_existing_value(home: Path) -> None:
    path = home / "settings.json"
    path.write_text('{\n  "ai.enabled": false\n}\n')
    result = run_bash(sourced(f'ensure_json_setting "{path}" "ai.enabled" true'), home)
    assert result.returncode == 1
    assert json.loads(path.read_text()) == {"ai.enabled": False}


def extension_ids(*files: Path) -> list[str]:
    return [
        line.strip()
        for f in files
        for line in f.read_text().splitlines()
        if line.strip() and not line.lstrip().startswith(("#", "-"))
    ]


def test_positron_local_settings_are_complete_and_idempotent(home: Path) -> None:
    call = sourced(f'editor_ensure_local_settings positron "{EXTENSIONS_FILE}"; editor_settings_file positron')
    first = run_bash(call, home)
    settings_path = Path(first.stdout.strip().splitlines()[-1])
    settings = json.loads(settings_path.read_text())

    assert settings["remoteSSH.transport"] == "native"
    assert settings["security.workspace.trust.enabled"] is False
    assert settings["ai.enabled"] is True
    assert settings["ai.mcp.enabled"] is True
    assert settings["chat.disableAIFeatures"] is True
    assert settings["github.copilot.enable"] == {"*": False}
    expected = extension_ids(EXTENSIONS_FILE)
    assert settings["remoteSSH.defaultExtensions"] == expected
    assert "anthropic.claude-code" in expected
    assert "ty" not in " ".join(expected).split()
    assert "hashicorp.terraform" not in expected

    before = settings_path.read_text()
    run_bash(call, home)
    assert settings_path.read_text() == before


def test_vscode_local_settings_are_complete_and_idempotent(home: Path) -> None:
    files = f'"{EXTENSIONS_FILE}" "{VSCODE_EXTENSIONS_FILE}"'
    listed = run_bash(sourced(f'editor_extension_files vscode "{INFRA}"'), home).stdout.split()
    assert listed == [str(EXTENSIONS_FILE), str(VSCODE_EXTENSIONS_FILE)]

    call = sourced(f"editor_ensure_local_settings vscode {files}; editor_settings_file vscode")
    first = run_bash(call, home)
    settings_path = Path(first.stdout.strip().splitlines()[-1])
    assert settings_path.parent.parent.name == "Code"
    settings = json.loads(settings_path.read_text())

    assert settings["security.workspace.trust.enabled"] is False
    assert settings["chat.disableAIFeatures"] is True
    assert settings["github.copilot.enable"] == {"*": False}
    expected = extension_ids(EXTENSIONS_FILE, VSCODE_EXTENSIONS_FILE)
    assert settings["remote.SSH.defaultExtensions"] == expected
    # What Positron bundles is added for VS Code only.
    assert "ms-python.python" in expected
    assert "ms-python.python" not in extension_ids(EXTENSIONS_FILE)
    # The Parquet viewer is VS Code only: Positron's own data viewer clashes with it.
    assert "lucien-martijn.parquet-visualizer" in expected
    # Positron-only keys stay out of VS Code.
    for key in ("remoteSSH.transport", "remoteSSH.defaultExtensions", "ai.enabled", "ai.mcp.enabled"):
        assert key not in settings

    before = settings_path.read_text()
    run_bash(call, home)
    assert settings_path.read_text() == before


def test_positron_drops_the_parquet_viewer(home: Path) -> None:
    listed = run_bash(sourced(f'editor_extension_files positron "{INFRA}"'), home).stdout.split()
    assert listed == [str(EXTENSIONS_FILE), str(POSITRON_EXTENSIONS_FILE)]
    files = " ".join(f'"{f}"' for f in listed)
    out = run_bash(sourced(f"extension_ids_words {files}; retired_extension_ids_words {files}"), home)
    installed, retired = out.stdout.splitlines()
    assert "lucien-martijn.parquet-visualizer" not in installed.split()
    assert "lucien-martijn.parquet-visualizer" in retired.split()


def test_retired_extensions_are_listed_separately(home: Path, tmp_path: Path) -> None:
    ext_file = tmp_path / "ext.txt"
    ext_file.write_text("# comment\na.keep\n\n-b.gone\n  - C.Gone  \n")
    result = run_bash(
        sourced(
            f'extension_ids_words "{ext_file}"; retired_extension_ids_words "{ext_file}"; extension_ids_json "{ext_file}"'
        ),
        home,
    )
    assert result.stdout.splitlines() == ["a.keep", "b.gone C.Gone", '["a.keep"]']


def test_retired_extensions_are_pruned_from_existing_default_extensions(home: Path) -> None:
    settings_path = Path(run_bash(sourced("editor_settings_file positron"), home).stdout.strip())
    settings_path.parent.mkdir(parents=True)
    settings_path.write_text(
        "{\n"
        "  // mine\n"
        '  "remoteSSH.defaultExtensions": ["tombi-toml.tombi","HashiCorp.Terraform","tomoki1207.pdf"],\n'
        '  "editor.defaultFormatter": "hashicorp.terraform"\n'
        "}\n"
    )
    first = run_bash(sourced(f'editor_ensure_local_settings positron "{EXTENSIONS_FILE}"'), home)
    assert "Removed retired extensions" in first.stdout
    text = settings_path.read_text()
    assert '"remoteSSH.defaultExtensions": ["tombi-toml.tombi","tomoki1207.pdf"],' in text
    # Only the defaultExtensions array is touched.
    assert '"editor.defaultFormatter": "hashicorp.terraform"' in text
    assert "// mine" in text

    second = run_bash(sourced(f'editor_ensure_local_settings positron "{EXTENSIONS_FILE}"'), home)
    assert "Removed retired extensions" not in second.stdout
    assert settings_path.read_text() == text


# ---------------------------------------------------------------------------
# ensure-workspace.sh
# ---------------------------------------------------------------------------


@pytest.fixture
def remotes(tmp_path: Path) -> Path:
    base = tmp_path / "remotes"
    for name in ("rate-design-platform", "reports2"):
        subprocess.run(["git", "init", "--bare", "-q", str(base / f"{name}.git")], check=True)
    return base


def run_ensure(
    home: Path,
    remotes: Path,
    editor: str = "vscode",
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    # A do-nothing `claude` keeps the CLI install step from fetching the real
    # installer; tests that care pass their own PATH.
    stub_bin = home.parent / "stub-bin"
    if not (stub_bin / "claude").exists():
        _fake_executable(stub_bin / "claude")
    env = {
        "WORKSPACE_GIT_BASE": f"file://{remotes}",
        "WORKSPACE_EDITOR": editor,
        "OLLAMA_URL": "http://127.0.0.1:9",
        "LOGIN_SHELL_OVERRIDE": "/usr/bin/zsh",
        "PATH": f"{stub_bin}:{os.environ['PATH']}",
        # Hermetic: the dev server itself has the real launcher installed.
        "PLAYWRIGHT_MCP_LAUNCHER": str(home.parent / "no-playwright-mcp"),
    }
    env.update(extra_env or {})
    return run_bash(f'bash "{ENSURE_WORKSPACE}"', home, env)


def workspace_folders(home: Path) -> list[str]:
    data = json.loads((home / "hp_rates.code-workspace").read_text())
    return [f["path"] for f in data["folders"]]


def test_fresh_user_gets_repos_inbox_and_workspace(home: Path, remotes: Path) -> None:
    result = run_ensure(home, remotes)
    assert result.returncode == 0, result.stderr
    assert (home / "rate-design-platform" / ".git").is_dir()
    assert (home / "reports2" / ".git").is_dir()
    assert (home / ".cache/switchbox_sources/inbox").is_dir()
    assert workspace_folders(home) == [
        "rate-design-platform",
        "reports2",
        ".cache/switchbox_sources/inbox",
    ]


def test_existing_clone_is_not_touched(home: Path, remotes: Path) -> None:
    (home / "reports2").mkdir()
    marker = home / "reports2" / "mine.txt"
    marker.write_text("keep")
    result = run_ensure(home, remotes)
    assert result.returncode == 0
    assert marker.read_text() == "keep"
    assert "reports2" in workspace_folders(home)


def test_clone_failure_does_not_block_and_omits_missing_folders(home: Path, tmp_path: Path) -> None:
    result = run_ensure(home, tmp_path / "does-not-exist")
    assert result.returncode == 0
    assert "Could not clone" in result.stdout
    assert workspace_folders(home) == [".cache/switchbox_sources/inbox"]


def test_existing_workspace_is_merged_not_replaced(home: Path, remotes: Path) -> None:
    workspace = home / "hp_rates.code-workspace"
    workspace.write_text(
        json.dumps(
            {
                "folders": [{"path": "reports2"}, {"path": "elsewhere", "name": "mine"}],
                "settings": {"editor.tabSize": 2},
                "launch": {"configurations": [{"name": "preview"}]},
            }
        )
    )
    run_ensure(home, remotes)
    data = json.loads(workspace.read_text())
    paths = [f["path"] for f in data["folders"]]
    assert paths.count("reports2") == 1
    assert "elsewhere" in paths
    assert "rate-design-platform" in paths
    assert data["settings"] == {"editor.tabSize": 2}
    assert data["launch"] == {"configurations": [{"name": "preview"}]}


def test_workspace_with_comments_is_left_alone(home: Path, remotes: Path) -> None:
    workspace = home / "hp_rates.code-workspace"
    original = '{\n  // hand edited\n  "folders": [],\n}\n'
    workspace.write_text(original)
    result = run_ensure(home, remotes)
    assert result.returncode == 0
    assert workspace.read_text() == original


def test_second_run_changes_nothing(home: Path, remotes: Path) -> None:
    run_ensure(home, remotes)
    workspace = home / "hp_rates.code-workspace"
    before = workspace.read_text()
    second = run_ensure(home, remotes)
    assert workspace.read_text() == before
    assert "Cloned" not in second.stdout


def test_vscode_mode_skips_positron_only_steps(home: Path, remotes: Path) -> None:
    run_ensure(home, remotes, editor="vscode")
    assert not (home / ".positron-server").exists()
    assert not (home / ".claude").exists()
    assert not (home / ".continue").exists()


class _FakeOllama(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        body = json.dumps({"models": [{"name": "qwen2.5-coder:3b"}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture
def fake_ollama() -> Iterator[str]:
    server = http.server.HTTPServer(("127.0.0.1", 0), _FakeOllama)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


@pytest.fixture
def fake_bin(tmp_path: Path) -> Path:
    """A bin dir with fakes for `claude` that record what Positron's setup runs."""
    bin_dir = tmp_path / "bin"
    log = tmp_path / "claude.log"
    _fake_executable(
        bin_dir / "claude",
        f"""#!/bin/sh
# `mcp get <name>` / `mcp add --scope user <name> -- ...`
case "$2" in
  get) [ -e "{tmp_path}/registered-$3" ] && exit 0 || exit 1 ;;
  add) echo "$@" >> "{log}"; touch "{tmp_path}/registered-$5"; exit 0 ;;
esac
exit 0
""",
    )
    return bin_dir


def positron_env(fake_bin: Path, ollama_url: str) -> dict[str, str]:
    return {"PATH": f"{fake_bin}:{os.environ['PATH']}", "OLLAMA_URL": ollama_url}


def test_positron_mode_sets_zsh_registers_mcp_and_writes_configs(
    home: Path, remotes: Path, fake_bin: Path, fake_ollama: str, tmp_path: Path
) -> None:
    result = run_ensure(home, remotes, "positron", positron_env(fake_bin, fake_ollama))
    assert result.returncode == 0, result.stderr

    machine = json.loads((home / ".positron-server/data/Machine/settings.json").read_text())
    assert machine["terminal.integrated.defaultProfile.linux"] == "zsh"

    registration = (tmp_path / "claude.log").read_text()
    assert "mcp add --scope user positron -- /bin/sh" in registration
    assert "Positron MCP/positron-mcp" in registration

    claude_md = (home / ".claude/CLAUDE.md").read_text()
    assert "symlinks to" in claude_md  # points at the repo files rather than duplicating them
    assert "evaluate_code" in claude_md

    continue_config = (home / ".continue/config.yaml").read_text()
    assert "model: qwen2.5-coder:3b" in continue_config
    assert f"apiBase: {fake_ollama}" in continue_config
    assert "autocomplete" in continue_config


def test_positron_mode_never_overwrites_user_files(
    home: Path, remotes: Path, fake_bin: Path, fake_ollama: str, tmp_path: Path
) -> None:
    (home / ".claude").mkdir()
    (home / ".claude/CLAUDE.md").write_text("mine")
    (home / ".continue").mkdir()
    (home / ".continue/config.yaml").write_text("mine")
    machine = home / ".positron-server/data/Machine/settings.json"
    machine.parent.mkdir(parents=True)
    machine.write_text('{"terminal.integrated.defaultProfile.linux": "bash"}')

    run_ensure(home, remotes, "positron", positron_env(fake_bin, fake_ollama))
    run_ensure(home, remotes, "positron", positron_env(fake_bin, fake_ollama))

    # CLAUDE.md is the exception: the user's text is kept and the managed block is added once.
    claude_md = (home / ".claude/CLAUDE.md").read_text()
    assert claude_md.startswith("mine\n")
    assert claude_md.count("<!-- switchbox:start") == 1
    assert (home / ".continue/config.yaml").read_text() == "mine"
    assert json.loads(machine.read_text())["terminal.integrated.defaultProfile.linux"] == "bash"
    # Registered once even though the script ran twice.
    assert (tmp_path / "claude.log").read_text().count("mcp add") == 1


def test_positron_mode_refreshes_the_managed_claude_md_block(
    home: Path, remotes: Path, fake_bin: Path, fake_ollama: str
) -> None:
    claude_md = home / ".claude/CLAUDE.md"
    claude_md.parent.mkdir()
    claude_md.write_text(
        "# Mine\n\n<!-- switchbox:start (old) -->\nstale guidance\n<!-- switchbox:end -->\n\n# Also mine\n"
    )

    run_ensure(home, remotes, "positron", positron_env(fake_bin, fake_ollama))

    text = claude_md.read_text()
    assert "stale guidance" not in text
    assert "evaluate_code" in text
    assert text.startswith("# Mine\n")
    assert text.rstrip().endswith("# Also mine")
    assert text.count("<!-- switchbox:start") == 1


USER_NAME = subprocess.run(["id", "-un"], capture_output=True, text=True, check=True).stdout.strip()
ABOUT_NAME = USER_NAME.removesuffix("_switch_box")
STYLE_TEXT = "---\nname: Clear reasoning\nkeep-coding-instructions: true\n---\n\nBe clear.\n"


def _git(*args: str, cwd: Path) -> None:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@t",
    }
    subprocess.run(["git", *args], cwd=cwd, env=env, check=True, capture_output=True)


def _push_config(remotes: Path, tmp_path: Path, files: dict[str, str], message: str) -> None:
    """Commit FILES to the fake claude-config remote."""
    work = tmp_path / "claude-config-work"
    if not work.exists():
        subprocess.run(["git", "clone", "-q", str(remotes / "claude-config.git"), str(work)], check=True)
    for rel, text in files.items():
        (work / rel).parent.mkdir(parents=True, exist_ok=True)
        (work / rel).write_text(text)
    _git("add", "-A", cwd=work)
    _git("commit", "-q", "-m", message, cwd=work)
    _git("push", "-q", "origin", "HEAD:main", cwd=work)


@pytest.fixture
def config_remote(remotes: Path, tmp_path: Path) -> Path:
    """remotes plus a claude-config repo holding the style and this user's About me."""
    subprocess.run(["git", "init", "--bare", "-q", "-b", "main", str(remotes / "claude-config.git")], check=True)
    _push_config(
        remotes,
        tmp_path,
        {
            "output-styles/clear-reasoning.md": STYLE_TEXT,
            f"about/{ABOUT_NAME}.md": "# About me\n\nI know rate design.\n",
        },
        "initial",
    )
    return remotes


def test_claude_config_is_skipped_without_the_repo(home: Path, remotes: Path) -> None:
    run_ensure(home, remotes, "vscode")
    assert not (home / "claude-config").exists()
    assert not (home / ".claude").exists()


@pytest.mark.parametrize("editor", ["vscode", "positron"])
def test_claude_config_links_style_and_imports_about_me(
    home: Path, config_remote: Path, fake_bin: Path, editor: str
) -> None:
    result = run_ensure(home, config_remote, editor, {"PATH": f"{fake_bin}:{os.environ['PATH']}"})
    assert result.returncode == 0, result.stderr

    link = home / ".claude/output-styles/clear-reasoning.md"
    assert link.is_symlink()
    assert link.read_text() == STYLE_TEXT
    assert json.loads((home / ".claude/settings.json").read_text())["outputStyle"] == "Clear reasoning"
    claude_md = (home / ".claude/CLAUDE.md").read_text()
    assert f"@~/claude-config/about/{ABOUT_NAME}.md" in claude_md
    assert claude_md.count("<!-- switchbox-about:start") == 1


def test_claude_config_pull_updates_style_and_keeps_user_choices(
    home: Path, config_remote: Path, tmp_path: Path
) -> None:
    claude = home / ".claude"
    claude.mkdir()
    (claude / "settings.json").write_text('{"model": "opus", "outputStyle": "default"}')
    (claude / "CLAUDE.md").write_text("# Mine\n")

    run_ensure(home, config_remote, "vscode")
    _push_config(config_remote, tmp_path, {"output-styles/clear-reasoning.md": STYLE_TEXT + "More.\n"}, "edit")
    second = run_ensure(home, config_remote, "vscode")

    assert (claude / "output-styles/clear-reasoning.md").read_text() == STYLE_TEXT + "More.\n"
    assert json.loads((claude / "settings.json").read_text()) == {"model": "opus", "outputStyle": "default"}
    text = (claude / "CLAUDE.md").read_text()
    assert text.startswith("# Mine\n")
    assert text.count("<!-- switchbox-about:start") == 1
    # Already linked and imported: the second run reports nothing new.
    assert "Linked" not in second.stdout
    assert "Imported" not in second.stdout


def test_claude_config_replaces_an_old_copied_style(home: Path, config_remote: Path) -> None:
    styles = home / ".claude/output-styles"
    styles.mkdir(parents=True)
    (styles / "clear-reasoning.md").write_text("old copy")

    run_ensure(home, config_remote, "vscode")

    assert (styles / "clear-reasoning.md").is_symlink()
    assert (styles / "clear-reasoning.md").read_text() == STYLE_TEXT


def test_claude_config_leaves_unparseable_settings_alone(home: Path, config_remote: Path) -> None:
    settings = home / ".claude/settings.json"
    settings.parent.mkdir()
    settings.write_text('{"model": "opus",}')

    result = run_ensure(home, config_remote, "vscode")

    assert result.returncode == 0
    assert settings.read_text() == '{"model": "opus",}'
    assert "does not parse" in result.stdout


def test_claude_config_tip_when_the_user_has_no_about_me(home: Path, config_remote: Path, tmp_path: Path) -> None:
    work = tmp_path / "claude-config-work"
    _git("rm", "-q", f"about/{ABOUT_NAME}.md", cwd=work)
    _git("commit", "-q", "-m", "drop", cwd=work)
    _git("push", "-q", "origin", "HEAD:main", cwd=work)

    result = run_ensure(home, config_remote, "vscode")

    assert f"~/claude-config/about/{ABOUT_NAME}.md" in result.stdout
    assert not (home / ".claude/CLAUDE.md").exists()
    assert (home / ".claude/output-styles/clear-reasoning.md").is_symlink()


@pytest.fixture
def fake_launcher(tmp_path: Path) -> Path:
    launcher = tmp_path / "switchbox-playwright-mcp"
    _fake_executable(launcher)
    return launcher


@pytest.mark.parametrize("editor", ["positron", "vscode"])
def test_playwright_mcp_is_registered_once_in_either_editor(
    home: Path, remotes: Path, fake_bin: Path, fake_launcher: Path, tmp_path: Path, editor: str
) -> None:
    env = {**positron_env(fake_bin, "http://127.0.0.1:9"), "PLAYWRIGHT_MCP_LAUNCHER": str(fake_launcher)}
    first = run_ensure(home, remotes, editor, env)
    run_ensure(home, remotes, editor, env)
    assert "Registered Playwright MCP" in first.stdout
    log = (tmp_path / "claude.log").read_text()
    assert log.count(f"mcp add --scope user playwright -- {fake_launcher}") == 1


def test_playwright_mcp_waits_for_the_server_install(home: Path, remotes: Path, fake_bin: Path, tmp_path: Path) -> None:
    run_ensure(home, remotes, "vscode", positron_env(fake_bin, "http://127.0.0.1:9"))
    log = tmp_path / "claude.log"
    assert not log.exists() or "playwright" not in log.read_text()


def test_positron_mode_skips_continue_when_ollama_is_absent(home: Path, remotes: Path, fake_bin: Path) -> None:
    run_ensure(home, remotes, "positron", positron_env(fake_bin, "http://127.0.0.1:9"))
    assert not (home / ".continue").exists()


@pytest.mark.skipif(shutil.which("timeout") is None, reason="needs coreutils timeout")
def test_positron_mode_installs_only_missing_extensions_into_positrons_own_dir(
    home: Path, remotes: Path, fake_bin: Path, fake_ollama: str, tmp_path: Path
) -> None:
    log = tmp_path / "ext.log"
    _fake_executable(
        home / ".positron-server/bin/abc123/bin/positron-server",
        f"""#!/bin/sh
echo "agent_folder=${{VSCODE_AGENT_FOLDER:-unset}} args=$*" >> "{log}.calls"
for arg in "$@"; do
  case "$arg" in
    --list-extensions) printf 'tombi-toml.tombi\\ncontinue.continue\\n' ;;
  esac
done
while [ $# -gt 0 ]; do
  [ "$1" = "--install-extension" ] && echo "$2" >> "{log}"
  shift
done
""",
    )
    env = positron_env(fake_bin, fake_ollama)
    env["WORKSPACE_EXTENSIONS"] = "tombi-toml.tombi Continue.continue tomoki1207.pdf"
    # Simulate running from a terminal inside Cursor, which exports this variable.
    env["VSCODE_AGENT_FOLDER"] = str(home / ".cursor-server")
    result = run_ensure(home, remotes, "positron", env)
    assert result.returncode == 0
    # Already-installed IDs are matched case-insensitively and skipped.
    assert log.read_text().split() == ["tomoki1207.pdf"]
    calls = Path(f"{log}.calls").read_text().splitlines()
    assert calls, "positron-server was never called"
    for call in calls:
        assert "agent_folder=unset" in call
        assert f"--extensions-dir {home}/.positron-server/extensions" in call


@pytest.mark.skipif(shutil.which("timeout") is None, reason="needs coreutils timeout")
def test_positron_mode_uninstalls_only_installed_retired_extensions(
    home: Path, remotes: Path, fake_bin: Path, fake_ollama: str, tmp_path: Path
) -> None:
    log = tmp_path / "uninstall.log"
    _fake_executable(
        home / ".positron-server/bin/abc123/bin/positron-server",
        f"""#!/bin/sh
for arg in "$@"; do
  case "$arg" in
    --list-extensions) printf 'tombi-toml.tombi\\nhashicorp.terraform\\n' ;;
  esac
done
while [ $# -gt 0 ]; do
  [ "$1" = "--uninstall-extension" ] && echo "$2" >> "{log}"
  shift
done
""",
    )
    env = positron_env(fake_bin, fake_ollama)
    env["WORKSPACE_EXTENSIONS"] = "tombi-toml.tombi"
    env["WORKSPACE_RETIRED_EXTENSIONS"] = "HashiCorp.Terraform not.installed"
    result = run_ensure(home, remotes, "positron", env)
    assert result.returncode == 0
    assert log.read_text().split() == ["HashiCorp.Terraform"]
    assert "Uninstalled retired extension HashiCorp.Terraform" in result.stdout


@pytest.mark.skipif(shutil.which("timeout") is None, reason="needs coreutils timeout")
def test_vscode_mode_syncs_extensions_in_vscode_server_and_writes_continue(
    home: Path, remotes: Path, fake_ollama: str, tmp_path: Path
) -> None:
    log = tmp_path / "vscode.log"
    _fake_executable(
        home / ".vscode-server/cli/servers/Stable-abc123/server/bin/code-server",
        f"""#!/bin/sh
echo "args=$*" >> "{log}.calls"
for arg in "$@"; do
  case "$arg" in
    --list-extensions) printf 'ms-python.python\\nhashicorp.terraform\\n' ;;
  esac
done
while [ $# -gt 0 ]; do
  case "$1" in
    --install-extension) echo "install $2" >> "{log}" ;;
    --uninstall-extension) echo "uninstall $2" >> "{log}" ;;
  esac
  shift
done
""",
    )
    result = run_ensure(
        home,
        remotes,
        "vscode",
        {
            "OLLAMA_URL": fake_ollama,
            "WORKSPACE_EXTENSIONS": "ms-python.python quarto.quarto",
            "WORKSPACE_RETIRED_EXTENSIONS": "hashicorp.terraform",
        },
    )
    assert result.returncode == 0, result.stderr
    assert log.read_text().splitlines() == ["install quarto.quarto", "uninstall hashicorp.terraform"]
    assert "reload the VS Code window" in result.stdout
    for call in Path(f"{log}.calls").read_text().splitlines():
        assert f"--extensions-dir {home}/.vscode-server/extensions" in call
    assert "model: qwen2.5-coder:3b" in (home / ".continue/config.yaml").read_text()
    # Positron-only steps are skipped.
    assert not (home / ".claude").exists()
    assert not (home / ".positron-server").exists()


def test_continue_stub_written_by_the_extension_is_replaced(
    home: Path, remotes: Path, fake_bin: Path, fake_ollama: str
) -> None:
    config = home / ".continue/config.yaml"
    config.parent.mkdir()
    config.write_text("name: Main Config\nversion: 1.0.0\nschema: v1\nmodels: []\n")
    run_ensure(home, remotes, "positron", positron_env(fake_bin, fake_ollama))
    assert "model: qwen2.5-coder:3b" in config.read_text()


def test_continue_config_the_user_edited_is_kept(home: Path, remotes: Path, fake_bin: Path, fake_ollama: str) -> None:
    config = home / ".continue/config.yaml"
    config.parent.mkdir()
    edited = "name: Main Config\nversion: 1.0.0\nschema: v1\nmodels:\n  - name: mine\n"
    config.write_text(edited)
    run_ensure(home, remotes, "positron", positron_env(fake_bin, fake_ollama))
    assert config.read_text() == edited


# ---------------------------------------------------------------------------
# dev-login.sh argument handling (exits before any AWS call)
# ---------------------------------------------------------------------------


def run_dev_login(home: Path, *args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    full_env = {**os.environ, "HOME": str(home), **(env or {})}
    return subprocess.run(
        ["bash", str(INFRA / "dev-login.sh"), *args],
        env=full_env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_dev_login_rejects_unknown_editor(home: Path) -> None:
    result = run_dev_login(home, "--editor", "vim")
    assert result.returncode == 1
    assert "Unknown editor 'vim'" in result.stderr


def test_dev_login_rejects_unknown_argument(home: Path) -> None:
    result = run_dev_login(home, "--bogus")
    assert result.returncode == 1
    assert "Unknown argument" in result.stderr


def test_dev_login_rejects_editor_from_environment(home: Path) -> None:
    result = run_dev_login(home, env={"DEV_LOGIN_EDITOR": "emacs"})
    assert result.returncode == 1
    assert "Unknown editor 'emacs'" in result.stderr


def test_dev_login_help(home: Path) -> None:
    result = run_dev_login(home, "--help")
    assert result.returncode == 0
    assert "--editor" in result.stdout
    assert "default: positron" in result.stdout


def test_dev_login_defaults_to_positron() -> None:
    script = (INFRA / "dev-login.sh").read_text()
    assert 'EDITOR_CHOICE="${DEV_LOGIN_EDITOR:-positron}"' in script
    assert 'EDITOR_CHOICE="${WORKSPACE_EDITOR:-positron}"' in ENSURE_WORKSPACE.read_text()
