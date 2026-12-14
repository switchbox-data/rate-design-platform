# EC2 Infrastructure for Rate Design Platform

This directory contains Terraform configuration for provisioning a shared EC2 instance for the rate design platform.

## Overview

The infrastructure includes:

- EC2 instance (Ubuntu 22.04) with configurable instance type
- Persistent EBS volume (mounted at `/ebs`) for user home directories and shared data
- S3 bucket mount (`s3://data.sb/` mounted at `/data.sb/`) for large data files
- IAM roles and security groups for secure access
- Automatic user account creation based on AWS IAM identity
- Idle auto-stop: the instance stops itself after 2 hours with no SSH/SSM sessions and low CPU

## Quick Start

### Prerequisites

1. AWS CLI installed and configured
2. Terraform installed (>= 1.0)
3. `.secrets/aws-sso-config.sh` file with AWS SSO configuration (same as other projects)

### Initial Setup (Admin)

Run once to provision the infrastructure:

```bash
just dev-setup
```

This will:

- Create the EC2 instance
- Set up the EBS volume and S3 mount
- Install system dependencies (including **Quarto** for manuscript-style reports and headless **LibreOffice Writer** for checking Word output as PDF)
- Install `just`, `uv`, `gh`, AWS CLI, Quarto and LibreOffice on the instance via SSM (idempotent; this is how an existing instance gets tools added to `user-data.sh` later). `gh` comes from GitHub's official apt repo, not Ubuntu's (years out of date); this step upgrades existing instances to it
- Install the idle auto-stop check via SSM (`install-idle-shutdown.sh`; idempotent)
- Install Ollama and the local autocomplete model via SSM (`install-ollama.sh`; idempotent)
- Install Node.js and the Playwright MCP server via SSM (`install-playwright-mcp.sh`; idempotent)

### User Login

Any authorized user can connect:

```bash
just dev-login
```

This will:

- Authenticate via AWS SSO
- Auto-start the instance if it was stopped (e.g. by the idle auto-stop)
- Create your Linux user account (if first time)
- Clone the repository to `~/rate-design-platform/`
- Install Python dependencies with `uv sync`
- Make sure `~/reports2/` and the sources inbox (`~/.cache/switchbox_sources/inbox/`) exist, and create or extend `~/hp_rates.code-workspace` with those three folders (existing clones, workspace folders and other workspace settings are never touched)
- Open your editor on that workspace over Remote SSH
- Open an interactive SSM session

#### Choosing an editor

The editor defaults to Positron. Pass `--editor` to use VS Code instead, or set `DEV_LOGIN_EDITOR` to change your default:

```bash
just dev-login --editor vscode
DEV_LOGIN_EDITOR=vscode just dev-login
```

The editor's CLI is found on `PATH` (`code` for VS Code, `positron` for Positron), then inside the app bundle (`/Applications/Visual Studio Code.app/...` or `/Applications/Positron.app/...`), so there is no "install shell command" step. Set `VSCODE_BIN` or `POSITRON_BIN` to point at a launcher elsewhere. For VS Code, login also installs the Remote - SSH extension locally if it is missing (Positron has it built in).

Login sets up the editor so both work the same way. Each setting is added only if you have not set it yourself:

- **On your machine** (the editor's user `settings.json`):
  - `security.workspace.trust.enabled = false` removes the trust dialog and Restricted Mode banner.
  - `remote.SSH.defaultExtensions` (VS Code) or `remoteSSH.defaultExtensions` (Positron) lists the extensions to install on the server (see below).
  - `chat.disableAIFeatures = true` hides the GitHub Copilot chat view that appears after signing in to GitHub (in Positron, the MCP server keeps working).
  - `github.copilot.enable = {"*": false}`: Copilot's completions would compete with Continue's, and our GitHub plan has no Copilot seats.
  - Positron only: `remoteSSH.transport = native` (Positron's built-in SSH client cannot run our SSM `ProxyCommand`) and `ai.enabled` / `ai.mcp.enabled = true` (Positron's built-in MCP server, see below).
- **On the server**: extensions from the lists that are not installed yet get installed (the defaultExtensions setting only applies when a new server starts), retired ones are uninstalled, the `claude` CLI is installed and the server's Playwright MCP registered with it (see below), and `~/.continue/config.yaml` is written if absent. Positron only: the terminal defaults to zsh (Positron defaults to bash), and the MCP server is registered. In either editor, Claude Code's configuration is installed from the `claude-config` repo (see below). Reload the editor window if extensions changed while it was open.

Extensions come from three files. `editor-extensions.txt` is what everyone gets in either editor. `vscode-extensions.txt` adds, for VS Code only, what Positron ships built in (Python, Pyrefly, Jupyter, Quarto, Ruff, R, Air and GitHub Pull Requests) plus a Parquet viewer. `positron-extensions.txt` is for Positron only; it retires that Parquet viewer, which clashes with Positron's own data viewer. Pyrefly is the Python language server in both editors; VS Code's default, Pylance (which cannot run in Positron), is retired so it does not complain that Pyrefly switched it off. To take an extension away from people who already have it, keep it in the file with a leading `-` (e.g. `-hashicorp.terraform`): login then drops it from the defaultExtensions setting and uninstalls it from the server. `ty` is left out on purpose: it would overlap Pyrefly, and the pre-commit hooks run `ty` anyway.

#### Claude Code and Positron MCP

Positron 2026.10+ has an experimental built-in [MCP server](https://positron.posit.co/release-notes/release-2026-10.html) that lets a coding agent list your live Python/R sessions, run or inspect code in the console, and look at the current plot. Login wires it to Claude Code so it can stand in for Posit Assistant, on your Claude plan instead of Posit's:

1. `ai.enabled` and `ai.mcp.enabled` are turned on (Positron starts the server only when both are on).
2. The `claude` CLI is installed to `~/.local/bin` (Positron's own registration step shells out to it).
3. The server is registered once at **user scope** (`claude mcp add --scope user positron -- /bin/sh <launcher>`). Positron's own auto-registration is per directory (the workspace's first folder), so it would not be visible to Claude Code started from `reports2` or the inbox. The launcher lives at a stable path and picks the right Positron workspace from Claude Code's working directory, so it survives Positron upgrades.
4. `~/.claude/CLAUDE.md` imports `instructions/positron.md` from the `claude-config` repo (see below), which tells Claude Code to prefer the Positron tools. Repo conventions are not duplicated there: each repo's `CLAUDE.md` is a symlink to its `AGENTS.md` (as in `reports2`), which Claude Code loads on its own.

The one manual step per user: open the Claude Code sidebar in Positron and sign in with your Claude account. The agent can run code in your live console, so keep Claude Code's tool permission prompts on for `mcp__positron__execute_code` and `evaluate_code`.

#### Claude Code configuration (`claude-config`)

Claude Code's configuration lives in the private [`switchbox-data/claude-config`](https://github.com/switchbox-data/claude-config) repo, not on this server and not in this repo. It holds:

- the team's "Clear reasoning" [output style](https://code.claude.com/docs/en/output-styles): instructions Claude Code sends with every request in the main conversation (not to subagents), asking for plain words, defined jargon, arguments written out step by step, and examples or diagrams where prose alone isn't enough. Its rules for documents written for other people defer to the `writing` skill in `reports2`.
- team instructions that go in everyone's `~/.claude/CLAUDE.md`, such as the Positron conventions.
- each person's "About me": what you know well and what you don't, so Claude knows what to explain.
- `install.py`, which puts all of that in place. It works on any machine; the repo's README says how to run it on a laptop.

On every login, `ensure-workspace.sh` clones `claude-config` to `~/claude-config` (or pulls it) and runs `install.py --name <your username without _switch_box>`. Because nothing lives only on this server, a rebuilt server, even one with a new EBS volume, gets it all back on the first login. The repo is private, so the clone needs your GitHub login: on a brand-new server, run `gh auth login` first.

`install.py` never overrides an `outputStyle` you've set (to turn the style off, set it to `"default"`) and keeps any text in `~/.claude/CLAUDE.md` outside its marked block. To change the style, the team instructions or your About me, edit the file in `~/claude-config` and push.

What stays here is what depends on this server: installing the `claude` CLI and registering the Positron and Playwright MCP servers.

#### Browser automation (Playwright MCP)

Claude Code on the server can drive a headless Google Chrome through the [Playwright MCP server](https://github.com/microsoft/playwright-mcp): open pages, click, fill forms, run JavaScript, and take screenshots it can see. The Claude in Chrome extension cannot do this here, because it drives the Chrome on your laptop, which Claude Code on the server cannot reach.

- **Server (once, as root)**: `install-playwright-mcp.sh` installs Node.js from NodeSource, a pinned `@playwright/mcp` as a global npm package, and the launcher `/usr/local/bin/switchbox-playwright-mcp`. The launcher holds the flags: `--headless`, `--browser chrome` (the system Chrome, so no per-user browser download), `--isolated` (an in-memory profile per session, so a user's parallel Claude sessions do not share one profile and no logins are kept on disk), and `--output-dir $TMPDIR/playwright-mcp-<user>` (screenshots land on `/ebs/tmp`, not in your repo). To change a flag or the version, edit the installer and re-run `just dev-setup`; nobody has to re-register.
- **Each user (automatic)**: `just dev-login` registers the launcher with Claude Code at user scope (`claude mcp add --scope user playwright -- /usr/local/bin/switchbox-playwright-mcp`), in either editor, so it works from every repo. Start a new Claude Code session afterwards to load the tools (`browser_navigate`, `browser_take_screenshot`, ...).

The browser starts fresh each session, so it is not logged in to anything. It can open `file://` pages only inside the folder Claude Code was started in.

#### Local autocomplete (Ollama + Continue)

The server runs [Ollama](https://ollama.com) on `127.0.0.1:11434` (loopback only) with `qwen2.5-coder:3b`, and the Continue extension (in VS Code or Positron) uses it for Tab completion. The box has no GPU, so Ollama is CPU-capped (`CPUQuota=400%`, `Nice=10`) to leave room for CAIRO runs. On this hardware 3b answers a short completion in about 0.4 s, where 7b takes about 1.8 s; `install-ollama.sh` picks 7b only when a GPU is present. To override, run `sudo OLLAMA_AUTOCOMPLETE_MODEL=qwen2.5-coder:7b bash infra/install-ollama.sh`, and delete `~/.continue/config.yaml` so login regenerates it for the new model.

### Starting a Stopped Instance

If you just want to wake the instance without a full login (e.g. before a batch CAIRO run):

```bash
just dev-start
```

Note: `just dev-login` also auto-starts stopped instances, so `dev-start` is only needed when you want to wake the instance without connecting interactively.

## Directory Structure

On the EC2 instance:

- `/ebs/` - EBS volume (persistent across instance replacements)
  - `/ebs/home/username/` - User home directories (persistent)
  - `/ebs/shared/` - Shared data accessible to all users
  - `/ebs/buildstock/` - Shared buildstock data
  - `/ebs/tmp/` - Temporary files (TMPDIR)
- `/data.sb/` - S3 bucket mount (`s3://data.sb/`)
- User repos: `~/rate-design-platform/` (in user's home directory on EBS)

## Configuration

Edit `variables.tf` to customize:

- `instance_type` - EC2 instance type (default: `m7i.xlarge`)
- `ebs_volume_size` - EBS volume size in GB (default: 500)
- `aws_region` - AWS region (default: `us-west-2`)
- `s3_bucket_name` - S3 bucket to mount (default: `data.sb`)
- `idle_cpu_threshold` - Whole-machine CPU % that counts as activity when no one is connected (default: 5)
- `idle_minutes` - Minutes without activity before auto-stop (default: 120)

## Auto-Stop on Idle

A systemd timer on the instance (`idle-shutdown.timer`, installed by `install-idle-shutdown.sh`) checks every minute whether anyone is using it. The instance counts as **active** while any of these is true:

- Someone is connected over SSH: Positron or VS Code Remote SSH (so editing, the terminal and Claude Code in the editor all count), or a plain `ssh rate-design-platform`
- Someone has an SSM session open, such as the `just dev-login` terminal
- Whole-machine CPU is at or above `idle_cpu_threshold` (default 5%), such as a CAIRO run left going in tmux after everyone disconnected

After `idle_minutes` (default 120) with none of these, the instance powers itself off, which stops it on EC2. A laptop that sleeps or closes drops its SSH connection within about 10 minutes (sshd keepalives), so the clock starts soon after people walk away. The flip side is that an editor left connected on an awake laptop keeps the instance running. The idle clock resets on every boot, so a freshly started instance always gets the full `idle_minutes`.

This replaced a CloudWatch alarm on CPU alone. Editing and Claude Code use well under 5% of the machine, so the alarm stopped the instance mid-session, and then again within minutes of each restart, because CloudWatch kept counting the low-CPU datapoints from before the stop.

To see the check on the instance: `systemctl list-timers idle-shutdown.timer` and `journalctl -u idle-shutdown` (it logs each idle minute; it stays quiet while the instance is active).

To tune it, set the variables in `infra/terraform.tfvars` (git-ignored), then run `just dev-setup`, which applies Terraform and pushes the new values to the running instance. A one-off `terraform apply -var=...` would be undone by the next `just dev-setup`.

```hcl
# infra/terraform.tfvars: stop after 3 hours instead of 2
idle_minutes = 180
```

When the instance is stopped:

- All data on the EBS volume (`/ebs/home/`, repos, configs) is preserved
- Running `just dev-login` will auto-start the instance (~30-60s startup)
- Or run `just dev-start` to wake it without connecting

## Changing Instance Type

To change the instance type:

1. Update `instance_type` in `variables.tf` or pass via command line:
   ```bash
   terraform apply -var="instance_type=m7i.2xlarge"
   ```

2. Terraform will **destroy the old instance and create a new one** with the new type. The persistent EBS volume is re-attached automatically.

**Important:** This terminates the running instance. Ensure no users have active processes before changing instance type. All data in `/ebs/home/` persists — only the root volume (OS, packages) is recreated. Users will need to run `just dev-login` to reconnect.

## EBS Volume Resizing

To increase the EBS volume size:

1. Update `ebs_volume_size` in `variables.tf`
2. Run `terraform apply`
3. The user-data script automatically detects the larger volume and runs `resize2fs`

**Note:** EBS volumes cannot be decreased in size.

## Authorization

Users need AWS SSO access to the account. Their Linux account is created automatically on first `just dev-login` based on their IAM identity.

## Files

- `main.tf` - Main infrastructure (EC2, EBS, IAM, security groups)
- `variables.tf` - Configuration variables
- `outputs.tf` - Terraform outputs (instance ID, IPs, etc.)
- `user-data.sh` - Bootstrap script that runs on instance startup
- `install-idle-shutdown.sh` - Idle auto-stop check (embedded in `user-data.sh`, pushed by `dev-setup.sh`)
- `dev-setup.sh` - Admin script to provision/update the instance
- `dev-login.sh` - User login script (auto-starts stopped instances; `--editor positron|vscode`)
- `lib/editor.sh` - Laptop-side helpers for `dev-login.sh`: editor CLI discovery and Positron settings
- `ensure-workspace.sh` - Runs on the server at login: repos, inbox, workspace file, and Positron extras
- `editor-extensions.txt` - Extensions every VS Code and Positron user gets
- `vscode-extensions.txt` - Extra VS Code extensions (what Positron bundles, plus a Parquet viewer)
- `positron-extensions.txt` - Positron-only extensions and retirements
- `install-ollama.sh` - Installs Ollama and the autocomplete model (embedded in `user-data.sh`, also pushed by `dev-setup.sh`)
- `install-playwright-mcp.sh` - Installs Node.js, the Playwright MCP server and its launcher (embedded in `user-data.sh`, also pushed by `dev-setup.sh`)
- `dev-start.sh` - Start a stopped instance without logging in
- `dev-teardown.sh` - Destroy instance but preserve data volume
- `dev-teardown-all.sh` - Destroy everything including data volume
- `create-volume.sh` - One-time EBS volume creation
- `first-login.sh` - First-login setup (gh auth + uv sync)
- `install-editor-extension.sh` - Runs on the box on every `just dev-login`: installs/refreshes the reports2 SB Quarto preview extension into Positron (no-op if current or reports2 not cloned; a brand-new user gets it on their second login, after Positron's server first exists)
- `install-terraform.sh` - Terraform installer (dependency)

## Troubleshooting

### Instance not accessible

- Check if instance is stopped: `aws ec2 describe-instances --filters "Name=tag:Project,Values=rate-design-platform" --query 'Reservations[].Instances[].[InstanceId,State.Name]'`
- If stopped, run `just dev-start` or `just dev-login` (auto-starts)
- Verify AWS SSO login: `just aws`
- Check instance status: `aws ec2 describe-instances --instance-ids <instance-id>`

### S3 mount not working

- Verify IAM instance profile has S3 permissions
- Check S3 bucket name is correct in `variables.tf`
- Check logs: `sudo journalctl -u user-data` or `/var/log/user-data.log`

### User account issues

- Verify AWS identity: `aws sts get-caller-identity`
- Check `/ebs/home/` directory permissions
- User accounts are created automatically on first login
