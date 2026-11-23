"""§6.7 live demo entry point (the code lives in src/rmqbench/demo.py so the bench container can import it).

    python tools/demo.py [spec]                  # live, ENTER fires the fault
    python tools/demo.py --replay [run dir]      # fallback tier 1
"""

import sys

from rmqbench.demo import run_live, run_replay

if __name__ == "__main__":
    args = sys.argv[1:]
    if args and args[0] == "--replay":
        run_replay(args[1] if len(args) > 1 else "results/demo/latest")
    else:
        run_live(args[0] if args else "experiments/demo_failover_cluster3.yaml", auto="--auto" in args)
