"""Inspect markdown headings and code cell previews in a Jupyter notebook."""

import json
import sys
from pathlib import Path

def inspect_notebook(path):
    """Print section headings and short code previews for each notebook cell."""
    path = Path(path)

    with path.open("r", encoding="utf-8") as f:
        nb = json.load(f)

    print(f"\nNOTEBOOK: {path.name}")
    print(f"CELLS: {len(nb['cells'])}\n")

    for i, cell in enumerate(nb["cells"]):
        source = "".join(cell.get("source", []))
        lines = source.splitlines()

        if cell["cell_type"] == "markdown":
            first = next(
                (line.strip() for line in lines if line.strip()),
                ""
            )
            if first.startswith("#"):
                print(f"[{i}] SECTION: {first[:120]}")

        elif cell["cell_type"] == "code":
            preview = " ".join(
                line.strip() for line in lines[:3]
            )
            print(f"[{i}] CODE: {preview[:180]}")

    print("\nOutputs were intentionally excluded.")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python notebook_inspect.py file.ipynb")
        sys.exit(1)

    inspect_notebook(sys.argv[1])
