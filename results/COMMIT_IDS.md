# Commit IDs from before 2026-12-03

On 2026-12-03 the messages of 24 commits in this repository were edited. Editing a message gives a commit a new ID, but nothing else changed: every commit kept exactly the same files, author and date.

Files written before that date record the **old** IDs. Examples are `slides/numbers.md` ("generated at commit `af1edb6`"), `results/pilot/raw_manifest.json`, the `git_commit` column of the `runs.csv` tables and each run's `meta.json`. To find the matching commit in this repository, look up the old ID here.

| Old ID | New ID | Commit |
|---|---|---|
| `ed63d6e` | `f5199f7` | fix(m2/m3): close Phase 0-2 gaps and implement §5 metrics exactly |
| `422e29e` | `e557a2d` | feat(m3): PerfTest runner/parser from a real capture, calibration, cap enforcement |
| `40b3d20` | `941a705` | feat(m3): figure style, E2 latency figure, cross-check specs and report |
| `97067ae` | `9986a77` | docs(m3): worklog, cross-check report and E2 figure prototype |
| `ffefcfa` | `f42f51a` | docs(m3): phase-3 evidence |
| `e7601b6` | `e54f220` | feat(m4): E1-E3 specs, figures and pilot target |
| `8366601` | `e6499b0` | fix(m4): 1-Hz queue depth, broker memory sized to the container, PerfTest rate weighting |
| `b14bf62` | `fbcc6b7` | feat(m4): single-node pilot results of record, figure fixes, Phase 4 evidence |
| `b46c306` | `aa13c78` | feat(m5): E5-E7 fault specs, fault figures, pilot targets; fix consumer respawn and client node order |
| `b087371` | `1a79e93` | fix(m5): R3 dip bins must end by t_stop (DEV-013) |
| `f898624` | `3b4a27c` | feat(m5): single-node fault pilots (E5, E7); R1 n/a without confirms (DEV-014); fault figure fixes |
| `09afdc3` | `69a920a` | fix(m5): consumers re-subscribe after a broker basic.cancel (DEV-015); make test never touches the live broker |
| `f145423` | `1920392` | feat(m5): cluster pilots (E1/E2 cluster3, E6 re-run), Phase 5 evidence script, E2 figure marks untested limits |
| `9510fd3` | `9e31548` | fix(m5): evidence script records git state before writing its output |
| `47746ff` | `7907d28` | fix(m5): byte-stable figure files; evidence dirty flag covers code and docs |
| `af1edb6` | `02453f9` | docs(m5): phase-5 evidence |
| `add3d1e` | `df2a9f4` | feat(m6): key_numbers.json, numbers.md, raw archive manifest; pilot data freeze (DEV-012) |
| `eb100eb` | `cf0a672` | feat(m7): Marp deck (12 slides) rendered from key_numbers.json, theme, architecture diagram |
| `c41df79` | `726cdab` | feat(m7): live demo dashboard and replay, manual fault trigger, demo spec |
| `514cdca` | `bf6bc37` | fix(m7): demo dashboard: final counts from the message logs, no outage at producers_stop, stubbed leader test |
| `2fe5d8c` | `0652dfd` | docs(m7): README, threats (client ceiling, fsync, demo), DEV-016; reproduce targets switch topology correctly |
| `5d24378` | `bb8fbd1` | feat(m7): phase-7 evidence script; fresh-clone reproduce-quick log |
| `d92f706` | `db75c2b` | docs(m7): phase-7 evidence and worklog |
| `c749329` | `15bc36e` | docs: redesign README around results, data flow and quick start |

Commits made before `ed63d6e` (up to tag `phase-2`) were not edited and kept their IDs.
