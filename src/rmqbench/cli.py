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
    results_dir: str = typer.Option("results/raw", "--results-dir", help="Raw results root (pilots: results/pilot/raw)"),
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
            results_dir=results_dir,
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
def calibrate(
    summarize_only: bool = typer.Option(False, "--summarize-only", help="Recompute calibration.json from existing runs"),
) -> None:
    """§7.5 calibration: run experiments/calibrate_single.yaml, write results/calibration.json."""
    from rmqbench.calibrate import run_calibration, write_calibration

    payload = write_calibration(bench_cpus=load_runtime_env().bench_cpus) if summarize_only else run_calibration()
    for rate, st in payload["per_step"].items():
        colour = typer.colors.GREEN if st["clean"] else typer.colors.RED
        typer.secho(f"  {rate:>6} msg/s/producer  reps={st['reps']} ok={st['ok']} flagged={st['flagged']} "
                    f"consumed={st['consumed_mean']}", fg=colour)
    typer.echo(f"max_clean_rate_per_producer = {payload['max_clean_rate_per_producer']}")
    if payload.get("batch", {}).get("failed"):
        raise typer.Exit(code=1)


@app.command()
def analyze(
    raw: str = typer.Option("results/raw", help="Raw results root"),
    out: str = typer.Option("results/processed", help="Output directory"),
) -> None:
    """Raw run directories -> results/processed/*.csv and analysis_manifest.json (§6.2)."""
    from rmqbench.metrics.aggregate import analyze as run_analyze

    m = run_analyze(raw, out)
    typer.echo(f"analyzed {m['n_runs']} runs -> {out}")
    for name, n in m["tables"].items():
        typer.echo(f"  {name:22s} {n} rows")
    for exp, e in m["experiments"].items():
        line = f"  {exp}: runs={e['runs']} ok={e['ok']} valid={e['valid']}"
        if e["git_commit_mixture"]:
            line += f"  WARNING git_commit mixture {e['git_commits']}"
        if e["docker_vm_drift"]:
            line += f"  WARNING docker VM drift {e['docker_vm']}"
        typer.echo(line)
    for r in m["invalid_runs"]:
        typer.secho(f"  invalid: {r['run_id']} ({r['reason']})", fg=typer.colors.YELLOW)
    for r in m["failed_runs"]:
        typer.secho(f"  failed: {r['run_id']} ({r['status']})", fg=typer.colors.RED)


@app.command()
def crosscheck(
    processed: str = typer.Option("results/processed", help="Processed tables directory"),
    out: str = typer.Option("docs/evidence/crosscheck.md", help="Markdown report"),
) -> None:
    """§7.3 PerfTest cross-check (CC1/CC2) from analysed runs -> docs/evidence/crosscheck.md."""
    from pathlib import Path

    from rmqbench.crosscheck import run_crosscheck

    res = run_crosscheck(Path(processed), Path(out))
    for c in res["cases"]:
        typer.secho(f"  {c['case']} {c['queue_type']}: harness {c['harness_consumed_mean']} vs PerfTest "
                    f"{c['perftest_recv_rate']} msg/s; p50 {c['harness_p50_ms']} vs {c['perftest_p50_ms']} ms -> "
                    f"{'PASS' if c['pass'] else 'FAIL'}", fg=typer.colors.GREEN if c["pass"] else typer.colors.RED)
    typer.echo(f"harness ceiling ratio: {res['ceiling'].get('ratio')}")
    if not res["pass"]:
        raise typer.Exit(code=1)


@app.command()
def figures(
    only: str = typer.Option(None, "--only", help="Figure id"),
    experiments: str = typer.Option(None, "--experiments",
                                    help="Comma-separated experiments to draw from (prototype/override)"),
    processed: str = typer.Option("results/processed", help="Processed tables directory"),
    out: str = typer.Option("results/figures", help="Output directory"),
) -> None:
    """Processed tables -> results/figures/* (§6.4)."""
    from rmqbench.plots.registry import render_figures

    exps = [e.strip() for e in experiments.split(",")] if experiments else None
    for row in render_figures(only=only, experiments=exps, processed=processed, out=out):
        typer.echo(f"  {row['figure']}: {row['status']}")


@app.command(name="key-numbers")
def key_numbers_cmd(
    processed: str = typer.Option("results/processed", help="Processed tables of the results of record"),
    reference: str = typer.Option("results/processed", help="Tables holding the cross-check runs"),
    calibration: str = typer.Option("results/calibration.json", help="Calibration file"),
    out: str = typer.Option(None, help="Output file (default <processed>/key_numbers.json)"),
) -> None:
    """Every number quoted on the slides, with its source cell (§6.5) -> key_numbers.json."""
    from rmqbench.key_numbers import write_key_numbers

    payload = write_key_numbers(Path(processed), Path(out) if out else None, Path(reference), Path(calibration))
    nums = payload["numbers"]
    missing = [k for k, e in nums.items() if e["value"] is None]
    typer.echo(f"key numbers: {len(nums)} ({len(missing)} null) -> {out or Path(processed) / 'key_numbers.json'}")


@app.command(name="numbers-md")
def numbers_md_cmd(
    key_numbers: str = typer.Option("results/processed/key_numbers.json", help="key_numbers.json"),
    out: str = typer.Option("slides/numbers.md", help="Generated markdown table"),
) -> None:
    """key_numbers.json -> slides/numbers.md (generated, never hand-typed; §6.5)."""
    import json

    from rmqbench.key_numbers import numbers_markdown

    payload = json.loads(Path(key_numbers).read_text())
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(numbers_markdown(payload), encoding="utf-8")
    typer.echo(f"wrote {out} ({len(payload['numbers'])} numbers)")


@app.command(name="render-deck")
def render_deck_cmd(
    template: str = typer.Option("slides/deck.template.md", help="Deck template with {{key}} placeholders"),
    key_numbers: str = typer.Option("results/pilot/processed/key_numbers.json", help="key_numbers.json"),
    out: str = typer.Option("slides/deck.md", help="Rendered Marp deck"),
    figures: str = typer.Option("../results/pilot/figures", help="Figure directory, relative to the deck"),
) -> None:
    """Fill the deck template from key_numbers.json (every number on a slide is traceable, §6.5)."""
    import json

    from rmqbench.key_numbers import render_template

    payload = json.loads(Path(key_numbers).read_text())
    text, unknown = render_template(Path(template).read_text(), payload)
    text = text.replace("../results/pilot/figures/", figures.rstrip("/") + "/")
    Path(out).write_text(text, encoding="utf-8")
    typer.echo(f"wrote {out}")
    if unknown:
        typer.secho(f"unknown keys: {sorted(set(unknown))}", fg=typer.colors.RED)
        raise typer.Exit(code=1)


@app.command()
def demo(
    spec: str = typer.Argument("experiments/demo_failover_cluster3.yaml", help="Demo experiment spec"),
    auto: bool = typer.Option(False, "--auto", help="Fire the fault at pre_fault_s without waiting for ENTER"),
    out: str = typer.Option("results/demo", help="Demo results root (results/demo/<utc>/, latest symlink)"),
) -> None:
    """Live demo (§6.7): run the spec with a terminal dashboard; ENTER fires the fault."""
    from rmqbench.demo import run_live

    run_live(spec, Path(out), auto=auto)


@app.command(name="demo-replay")
def demo_replay(
    path: str = typer.Argument("results/demo/latest", help="Recorded run directory"),
    speed: float = typer.Option(1.0, help="Replay speed factor"),
    no_pause: bool = typer.Option(False, "--no-pause", help="Do not wait for ENTER at the fault"),
) -> None:
    """Fallback tier 1 (§6.7): re-render the dashboard of a recorded demo run; needs no broker."""
    from rmqbench.demo import run_replay

    run_replay(Path(path), speed=speed, pause_at_fault=False if no_pause else None)


if __name__ == "__main__":
    app()
