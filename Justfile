# =============================================================================
# ⭐ DEFAULT
# =============================================================================

# If you run `just`, you see all available commands
default:
    @just --list

# =============================================================================
# 🔍 CODE QUALITY & TESTING
# =============================================================================
# These commands check your code quality and run tests

# Run code quality tools (same as CI)
check:
    echo "🚀 Checking lock file consistency with 'pyproject.toml'"
    uv lock --locked
    echo "🚀 Linting, formatting, and type checking code"
    uv run prek run -a

# Check for obsolete dependencies
check-deps:
    echo "🚀 Checking for obsolete dependencies: Running deptry"
    uv run deptry .

# Run tests
test:
    echo "🚀 Testing code: Running pytest"
    uv run python -m pytest --doctest-modules tests/

# =============================================================================
# 🏗️  DEVELOPMENT ENVIRONMENT SETUP
# =============================================================================
# These commands help you set up your development environment

# Install uv, python packages, r packages, prek, and pre-commit hooks
install:
    @echo "🚀 Setting up development environment\n"
    @.devcontainer/install-python-deps.sh .
    @.devcontainer/install-prek.sh
    @.devcontainer/install-prek-deps.sh
    @echo "✨ Development environment ready!\n"

# Clean generated files and caches
clean:
    rm -rf .pytest_cache .ruff_cache tmp

# =============================================================================
# 📦 BUILD & RELEASE
# =============================================================================
# These commands build the package locally (useful for verification).
# Actual releases are published by the release.yml GitHub Action when a
# GitHub Release is created.

# Clean build artifacts
clean-build:
    echo "🚀 Removing build artifacts"
    rm -rf dist

# Build sdist and wheel (mirrors what release.yml does)
build: clean-build
    echo "🚀 Building distribution packages"
    uv build --no-sources

# Build and verify with twine
build-and-verify: build
    echo "🚀 Verifying distribution packages"
    uvx twine check dist/*

# Upload to TestPyPI (run build-and-verify first)
publish-test: build-and-verify
    echo "🚀 Uploading to TestPyPI"
    uvx twine upload --repository testpypi dist/*

# =============================================================================
# 🔍 AWS
# =============================================================================
# Authenticate with AWS via SSO (for manual AWS CLI usage like S3 access)

# Automatically configures SSO if not already configured
aws:
    .devcontainer/devpod/aws.sh

# Launch devcontainer locally with Docker
up-local rebuild="":
    .devcontainer/devpod/up-local.sh {{ rebuild }}

# Launch devcontainer on AWS EC2, using the specified machine type
up-aws MACHINE_TYPE="t3.xlarge" rebuild="":
    .devcontainer/devpod/up-aws.sh {{ MACHINE_TYPE }} {{ rebuild }}

# Show active EC2 instances running devcontainers, and commands to delete them
up-aws-list:
    .devcontainer/devpod/up-aws-list.sh

# =============================================================================
# 🚀 DEVELOPMENT ENVIRONMENT
# =============================================================================
# Ensure Terraform is installed (internal dependency). Depends on aws so credentials

# are valid before any Terraform or infra script runs.
_terraform: aws
    bash infra/install-terraform.sh

# Create the persistent EBS data volume (run once, ever). Safe to run again —

# it's a no-op if a volume tagged rate-design-platform-data already exists.
create-volume: _terraform
    bash infra/create-volume.sh

# Set up EC2 instance (run once by admin)

# Idempotent: safe to run multiple times
dev-setup: _terraform
    bash infra/dev-setup.sh

# Destroy EC2 instance but preserve data volume (to recreate, run dev-setup again)
dev-teardown: _terraform
    bash infra/dev-teardown.sh

# Destroy everything including data volume (WARNING: destroys all data!)
dev-teardown-all: _terraform
    bash infra/dev-teardown-all.sh

# User login (run by any authorized user); pass `--editor positron` to open Positron instead of VS Code
dev-login *args: aws
    bash infra/dev-login.sh {{ args }}

# Start a stopped EC2 instance (e.g. after auto-idle stop)
dev-start: aws
    bash infra/dev-start.sh
