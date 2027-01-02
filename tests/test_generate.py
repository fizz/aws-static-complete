import duckdb
from pathlib import Path


def make_test_datalake(tmp_path: Path) -> Path:
    """Create a minimal datalake with parquet files."""
    con = duckdb.connect()

    partition = tmp_path / "aws_cli_version=2.39.3"
    partition.mkdir(parents=True)

    ops = [
        {"service_name": "s3", "operation_name": "ListBuckets", "is_cli_custom": False, "dam_file_path": "x", "dam_gitref": "abc", "dam_effective_date": "2026-10-30"},
        {"service_name": "s3", "operation_name": "PutObject", "is_cli_custom": False, "dam_file_path": "x", "dam_gitref": "abc", "dam_effective_date": "2026-10-30"},
        {"service_name": "s3", "operation_name": "cp", "is_cli_custom": True, "dam_file_path": "cli_customs.json", "dam_gitref": "local", "dam_effective_date": "2026-10-30"},
        {"service_name": "sts", "operation_name": "AssumeRole", "is_cli_custom": False, "dam_file_path": "y", "dam_gitref": "abc", "dam_effective_date": "2026-10-30"},
    ]
    import json, tempfile, os
    with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
        json.dump(ops, f)
        ops_path = f.name
    con.execute(f"COPY (SELECT * FROM read_json('{ops_path}')) TO '{partition}/operations.parquet' (FORMAT PARQUET)")

    waiters = [
        {"service_name": "s3", "waiter_name": "BucketExists", "dam_file_path": "z", "dam_gitref": "abc", "dam_effective_date": "2026-10-30"},
    ]
    with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
        json.dump(waiters, f)
        w_path = f.name
    con.execute(f"COPY (SELECT * FROM read_json('{w_path}')) TO '{partition}/waiters.parquet' (FORMAT PARQUET)")

    regions = [
        {"region_name": "us-east-1", "partition": "aws", "dam_effective_date": "2026-10-30"},
        {"region_name": "us-gov-west-1", "partition": "aws-us-gov", "dam_effective_date": "2026-10-30"},
    ]
    with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
        json.dump(regions, f)
        r_path = f.name
    con.execute(f"COPY (SELECT * FROM read_json('{r_path}')) TO '{partition}/regions.parquet' (FORMAT PARQUET)")

    con.close()
    os.unlink(ops_path)
    os.unlink(w_path)
    os.unlink(r_path)
    return tmp_path


def test_load_catalog(tmp_path):
    datalake = make_test_datalake(tmp_path)
    from src.generate import load_catalog
    catalog = load_catalog(datalake)

    assert "s3" in catalog["services"]
    assert "sts" in catalog["services"]
    assert catalog["aws_cli_version"] == "2.39.3"
    # Operations get their CLI names; CLI customs stay as they are
    s3_ops = catalog["service_operations"]["s3"]
    assert "list-buckets" in s3_ops
    assert "put-object" in s3_ops
    assert "cp" in s3_ops  # CLI custom — already lowercase, no transform
    # Waiters
    assert "bucket-exists" in catalog["service_waiters"].get("s3", [])
    # Regions
    assert "us-east-1" in catalog["regions"]
    assert "us-gov-west-1" in catalog["regions"]


def test_emit_zsh(tmp_path):
    datalake = make_test_datalake(tmp_path)
    from src.generate import load_catalog, emit_zsh
    catalog = load_catalog(datalake)
    output = emit_zsh(catalog)

    # Must NOT contain #compdef
    assert "#compdef" not in output
    # Must contain the function name
    assert "_aws_static_complete()" in output
    # Must contain services
    assert "s3" in output
    assert "sts" in output
    # Must contain regions
    assert "us-east-1" in output
    assert "us-gov-west-1" in output
    # Must contain profile logic with sed (not grep -oP)
    assert "sed" in output
    assert "grep -oP" not in output
    # Names the AWS CLI version it was generated from
    assert "# AWS CLI 2.39.3 | released 2026-10-30 | aws-cli ref: abc" in output
    # Must end with function call
    assert output.strip().endswith('_aws_static_complete "$@"')
    # Must have wait subcommand for services with waiters
    assert "wait" in output


def test_emit_bash(tmp_path):
    datalake = make_test_datalake(tmp_path)
    from src.generate import load_catalog, emit_bash
    catalog = load_catalog(datalake)
    output = emit_bash(catalog)

    # Must contain function definition
    assert "_aws_static_complete()" in output
    # Must contain complete registration
    assert "complete -F _aws_static_complete aws" in output
    # Must contain services
    assert "s3" in output
    assert "sts" in output
    # Must contain regions
    assert "us-east-1" in output
    # Must contain profile logic with sed (not grep -oP)
    assert "sed" in output
    assert "grep -oP" not in output
    # Must use COMPREPLY
    assert "COMPREPLY" in output
    # Must use associative arrays (declare -A)
    assert "declare -gA" in output or "declare -A" in output
    # Must contain wait handling
    assert "wait" in output


def test_newest_version_is_compared_as_numbers(tmp_path):
    import shutil
    from src.generate import catalog_versions, load_catalog
    datalake = make_test_datalake(tmp_path)
    shutil.copytree(datalake / "aws_cli_version=2.39.3", datalake / "aws_cli_version=2.9.0")
    shutil.copytree(datalake / "aws_cli_version=2.39.3", datalake / "aws_cli_version=2.100.0")
    assert catalog_versions(datalake) == ["2.9.0", "2.39.3", "2.100.0"]
    assert load_catalog(datalake)["aws_cli_version"] == "2.100.0"
    assert load_catalog(datalake, "2.9.0")["aws_cli_version"] == "2.9.0"


# One profile with each kind of line ending, and one with a comment after it.
CONFIG = b"[default]\n[profile unix]\nregion = us-east-1\n[profile windows]\r\nregion = us-east-1\r\n[profile noted] # mine\n"
PROFILES = ["unix", "windows", "noted"]


def run_shell(tmp_path: Path, command: list[str], completer: str, script: str) -> list[str]:
    """Source the completer with CONFIG as ~/.aws/config, run the script, and return its lines."""
    import os, subprocess
    (tmp_path / ".aws").mkdir()
    (tmp_path / ".aws" / "config").write_bytes(CONFIG)
    (tmp_path / "completer").write_text(completer)
    done = subprocess.run([*command, "-c", script], capture_output=True, cwd=tmp_path,
                          env={**os.environ, "HOME": str(tmp_path)}, timeout=30)
    assert done.returncode == 0, done.stderr.decode()
    return done.stdout.decode().split("\n")[:-1]


def test_bash_profiles_are_clean_names(tmp_path):
    from src.generate import load_catalog, emit_bash
    completer = emit_bash(load_catalog(make_test_datalake(tmp_path)))
    assert run_shell(tmp_path, ["bash", "--norc"], completer, """
        source ./completer
        COMP_WORDS=(aws --profile '') COMP_CWORD=2
        _aws_static_complete
        printf '%s\\n' "${COMPREPLY[@]}"
    """) == PROFILES


def test_zsh_profiles_are_clean_names(tmp_path):
    from src.generate import load_catalog, emit_zsh
    completer = emit_zsh(load_catalog(make_test_datalake(tmp_path)))
    # Stand-ins for the completion system: the cursor is at --profile, and the names are printed.
    assert run_shell(tmp_path, ["zsh", "-f"], completer, """
        _arguments() { state=profile }
        _describe() { print -rl -- "${(@P)2}" }
        source ./completer
    """) == PROFILES
