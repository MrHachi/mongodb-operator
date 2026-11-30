"""Render the Helm CRD template from the controller-gen manifest."""

import argparse
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()

    manifest = args.source.read_text(encoding="utf-8")
    manifest = manifest.removeprefix("---\n")

    annotations = "\nmetadata:\n  annotations:\n"
    if annotations not in manifest:
        parser.error(
            f"{args.source} is missing the generated metadata.annotations block"
        )

    manifest = manifest.replace(
        annotations,
        annotations
        + "    {{- if .Values.crd.keep }}\n"
        + '    "helm.sh/resource-policy": keep\n'
        + "    {{- end }}\n",
        1,
    )
    template = (
        "{{- if .Values.crd.enabled }}\n" + manifest.rstrip("\n") + "\n{{- end }}\n"
    )
    args.destination.write_text(template, encoding="utf-8")


if __name__ == "__main__":
    main()
