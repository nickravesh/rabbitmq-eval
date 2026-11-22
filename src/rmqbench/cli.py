"""CLI interface for rmqbench using Typer."""

from __future__ import annotations

from pathlib import Path
import typer
from rmqbench.env import load_runtime_env

app = typer.Typer(
    name="rmqbench",
    help="RabbitMQ Evaluation and Benchmarking Suite",
    no_args_is_help=True,
)


@app.command()
def doctor() -> None:
    """Run in-container diagnostics per §3.6."""
    typer.echo("Running rmqbench doctor diagnostics...")
    env = load_runtime_env()
    # Check Docker socket
    try:
        import docker
        client = docker.from_env()
        client.ping()
        typer.secho("  ✓ Docker daemon connected", fg=typer.colors.GREEN)
    except Exception as e:
        typer.secho(f"  ⚠ Docker socket check: {e}", fg=typer.colors.YELLOW)

    # Check RabbitMQ Management API
    try:
        import httpx
        resp = httpx.get("http://rabbit1:15672/api/overview", auth=("bench", "bench"), timeout=2.0)
        if resp.status_code == 200:
            data = resp.json()
            typer.secho(
                f"  ✓ RabbitMQ API ready (version {data.get('rabbitmq_version')}, Erlang {data.get('erlang_version')})",
                fg=typer.colors.GREEN,
            )
        else:
            typer.secho(f"  ⚠ RabbitMQ API returned HTTP {resp.status_code}", fg=typer.colors.YELLOW)
    except Exception as e:
        typer.secho(f"  ⚠ RabbitMQ API check: {e}", fg=typer.colors.YELLOW)

    typer.echo("Doctor checks complete.")


@app.command(name="validate-spec")
def validate_spec_cmd(
    paths: list[str] = typer.Argument(..., help="Path(s) to experiment spec YAML"),
) -> None:
    """Validate experiment spec(s), print resolved config count and estimated runtime."""
    from rmqbench.spec import load_spec, validate_spec
    from rmqbench.grid import expand_grid

    env = load_runtime_env()
    any_error = False
    for p in paths:
        try:
            spec = load_spec(p)
            errs = validate_spec(spec, env)
            if errs:
                typer.secho(f"Spec {p} INVALID:", fg=typer.colors.RED)
                for e in errs:
                    typer.echo(f"  - {e}")
                any_error = True
            else:
                configs = expand_grid(spec, rate_scale=env.rate_scale)
                per_run_s = (
                    spec.phases.warmup_s
                    + (
                        spec.phases.duration_s
                        or (
                            (spec.phases.pre_fault_s or 0)
                            + (spec.phases.post_fault_s or 0)
                        )
                    )
                    + spec.phases.drain_timeout_s
                    + spec.cooldown_s
                )
                total_est_s = per_run_s * len(configs) * spec.reps
                typer.secho(
                    f"Spec {p} VALID: {len(configs)} configs, {len(configs) * spec.reps} runs, est. {total_est_s:.0f}s",
                    fg=typer.colors.GREEN,
                )
        except Exception as ex:
            typer.secho(f"Spec {p} ERROR: {ex}", fg=typer.colors.RED)
            any_error = True

    if any_error:
        raise typer.Exit(code=1)


@app.command(name="plan")
def plan_cmd(
    path: str = typer.Argument(..., help="Path to experiment spec YAML"),
    reps: int | None = typer.Option(None, "--reps", "-r", help="Number of repetitions override"),
    out: str | None = typer.Option(None, "--out", "-o", help="Output path for plan JSON"),
) -> None:
    """Generate and display execution plan for an experiment."""
    from rmqbench.spec import load_spec
    from rmqbench.plan import build_plan, write_plan

    spec = load_spec(path)
    plan_items = build_plan(spec, reps=reps)
    actual_reps = reps if reps is not None else spec.reps
    if out:
        write_plan(plan_items, Path(out))
    typer.echo(f"Plan for {spec.name}: {len(plan_items)} total runs ({actual_reps} reps)")
    for item in plan_items:
        typer.echo(f"  [{item.order:02d}] {item.run_id} (rep {item.rep}) label={item.config.label}")


@app.command()
def run(
    paths: list[str] = typer.Argument(..., help="Path(s) to experiment spec YAML"),
    reps: int | None = typer.Option(None, "--reps", "-r", help="Repetitions override"),
    only: str | None = typer.Option(None, "--only", help="Filter runs by label substring"),
    retry_failed: bool = typer.Option(False, "--retry-failed", help="Retry failed runs"),
    note: str = typer.Option("", "--note", help="Diagnosis note required when retrying failed runs"),
    dry_run: bool = typer.Option(False, "--dry-run", help="Print plan and ETA without running"),
) -> None:
    """Execute benchmark runs per spec."""
    from rmqbench.runner import run_batch

    # Enforce §7.7: --retry-failed requires --note
    if retry_failed and not note.strip():
        typer.secho("Error: --retry-failed requires --note '<diagnosis>' per §7.7", fg=typer.colors.RED)
        raise typer.Exit(code=1)

    try:
        summary = run_batch(
            specs=paths,
            reps=reps,
            retry_failed=retry_failed,
            note=note,
            only=only,
            dry_run=dry_run,
        )
        if summary.failed > 0:
            raise typer.Exit(code=1)
    except ValueError as e:
        typer.secho(str(e), fg=typer.colors.RED)
        raise typer.Exit(code=1)


@app.command()
def calibrate() -> None:
    """Run client rate calibration."""
    typer.echo("Calibrating client rate limits...")


@app.command()
def analyze() -> None:
    """Process raw run logs and generate analysis tables."""
    typer.echo("Analyzing raw experiment results...")


@app.command()
def figures() -> None:
    """Generate publication figures from processed results."""
    typer.echo("Generating figures...")


@app.command()
def demo(
    spec: str = typer.Argument(..., help="Path to demo experiment spec YAML"),
) -> None:
    """Run live terminal dashboard demo."""
    typer.echo(f"Starting live demo with spec: {spec}")


@app.command(name="demo-replay")
def demo_replay(
    path: str = typer.Argument(..., help="Path to run result folder to replay"),
) -> None:
    """Replay past benchmark run in terminal dashboard."""
    typer.echo(f"Replaying demo from: {path}")


if __name__ == "__main__":
    app()
