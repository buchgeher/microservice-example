#!/usr/bin/env python3
"""Bundle specs/openapi.json by inlining relative $ref JSON schema files."""

import json
from pathlib import Path

SPECS_DIR = Path(__file__).resolve().parent.parent / "specs"
SOURCE = SPECS_DIR / "openapi.json"
TARGET = SPECS_DIR / "openapi.bundled.json"


def resolve_refs(node, base_dir: Path):
    if isinstance(node, dict):
        if "$ref" in node and isinstance(node["$ref"], str) and node["$ref"].startswith("./"):
            ref_path = (base_dir / node["$ref"]).resolve()
            ref_data = json.loads(ref_path.read_text(encoding="utf-8"))
            ref_data.pop("$schema", None)
            ref_data.pop("$id", None)
            return resolve_refs(ref_data, ref_path.parent)
        return {k: resolve_refs(v, base_dir) for k, v in node.items()}
    if isinstance(node, list):
        return [resolve_refs(item, base_dir) for item in node]
    return node


def main():
    spec = json.loads(SOURCE.read_text(encoding="utf-8"))
    bundled = resolve_refs(spec, SPECS_DIR)
    TARGET.write_text(json.dumps(bundled, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {TARGET}")


if __name__ == "__main__":
    main()
