"""CLI interface for rmqbench using Typer."""

from __future__ import annotations

from pathlib import Path
import typer

app = typer.Typer(
    name="rmqbench",
    help="RabbitMQ Evaluation and Benchmarking Suite",
    no_args_is_help=True,
)


@app.command()
def doctor() -> None:
    """Run environment doctor checks."""
    typer.echo("rmqbench doctor: running host & container diagnostics")


@app.command(name="validate-spec")
def validate_spec_cmd(
    paths: list[str] = typer.Argument(..., help="Path(s) to experiment spec YAML"),
) -> None:
    """Validate experiment spec(s) and display config counts."""
    from rmqbench.spec import load_spec, validate_spec, expand_grid

    for p in paths:
        spec = load_spec(p)
        errs = validate_spec(spec)
        if errs:
            typer.echo(f"Spec {p} INVALID: {errs}")
            raise typer.Exit(code=1)
        configs = expand_grid(spec)
        typer.echo(f"Spec {p} VALID: {len(configs)} configs")


@app.command(name="plan")
def plan_cmd(
    path: str = typer.Argument(..., help="Path to experiment spec YAML"),
    reps: int = typer.Option(3, "--reps", "-r", help="Number of repetitions"),
    out: str | None = typer.Option(None, "--out", "-o", help="Output path for plan JSON"),
) -> None:
    """Generate and display execution plan for an experiment."""
    from rmqbench.spec import load_spec
    from rmqbench.plan import build_plan, write_plan

    spec = load_spec(path)
    plan_items = build_plan(spec, reps=reps)
    if out:
        write_plan(plan_items, Path(out))
    typer.echo(f"Plan for {spec.name}: {len(plan_items)} total runs ({reps} reps)")
    for item in plan_items:
        typer.echo(f"  {item.run_id} (rep {item.rep})")


@app.command()
def run(
    spec: str = typer.Argument(..., help="Path to experiment spec YAML"),
    resume: bool = typer.Option(False, "--resume", help="Resume interrupted batch"),
    retry_failed: bool = typer.Option(False, "--retry-failed", help="Retry failed runs"),
    note: str = typer.Option("", "--note", help="Note for retrying runs"),
) -> None:
    """Execute benchmark runs per spec."""
    typer.echo(f"Running benchmark with spec: {spec}")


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
