#!/usr/bin/env python3
"""One delightql-duckdb wheel around one platform's DuckDB adapter.

    wheel.py ADAPTER VERSION TAGS OUT

TAGS are the wheel's platform tags, dot-joined as a wheel's name joins them
(manylinux_2_17_x86_64.manylinux2014_x86_64.musllinux_1_2_x86_64). The wheel,
OUT/delightql_duckdb-VERSION-py3-none-TAGS.whl, holds the adapter inside the
package (delightql_duckdb/bin/dql-fatboy-duckdb, mode 755, which pip keeps)
and one module, delightql_duckdb, whose adapter_dir() names that directory
for delightql.Database(adapter_dir=...). It imports nothing of delightql and
delightql imports nothing of it: the two packages meet only through that
path. The entries carry a fixed time, so the same adapter always makes the
same wheel.
"""

import base64
import hashlib
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
LICENSE = HERE.parent.parent / "LICENSE"
EPOCH = (1980, 1, 1, 0, 0, 0)


def entry(name: str, data: bytes, mode: int) -> tuple[zipfile.ZipInfo, bytes]:
    info = zipfile.ZipInfo(name, EPOCH)
    info.external_attr = (0o100000 | mode) << 16
    info.compress_type = zipfile.ZIP_DEFLATED
    return info, data


def record_line(name: str, data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
    return f"{name},sha256={digest},{len(data)}"


def main() -> int:
    if len(sys.argv) != 5:
        print(__doc__, file=sys.stderr)
        return 2
    adapter, version, tags, out = Path(sys.argv[1]), sys.argv[2], sys.argv[3], Path(sys.argv[4])
    stem = f"delightql_duckdb-{version}"
    metadata = "".join(f"{line}\n" for line in (
        "Metadata-Version: 2.4",
        "Name: delightql-duckdb",
        f"Version: {version}",
        "Summary: The DuckDB adapter for the delightql library",
        "Project-URL: Homepage, https://delightql.org",
        "Project-URL: Repository, https://github.com/reverendpaco/delightql",
        "License-Expression: Apache-2.0",
        "License-File: LICENSE",
        "Requires-Python: >=3.8",
        "Description-Content-Type: text/markdown",
    )) + "\n" + (HERE / "package-readme.md").read_text()
    wheel_file = "".join(f"{line}\n" for line in (
        "Wheel-Version: 1.0",
        "Generator: delightql hosts/duckdb/wheel.py",
        "Root-Is-Purelib: false",
        *(f"Tag: py3-none-{tag}" for tag in tags.split(".")),
    ))
    entries = [
        entry("delightql_duckdb/__init__.py", (HERE / "delightql_duckdb" / "__init__.py").read_bytes(), 0o644),
        entry(f"delightql_duckdb/bin/{adapter.name}", adapter.read_bytes(), 0o755),
        entry(f"{stem}.dist-info/METADATA", metadata.encode(), 0o644),
        entry(f"{stem}.dist-info/WHEEL", wheel_file.encode(), 0o644),
        entry(f"{stem}.dist-info/licenses/LICENSE", LICENSE.read_bytes(), 0o644),
    ]
    record = "".join(f"{record_line(info.filename, data)}\n" for info, data in entries)
    record += f"{stem}.dist-info/RECORD,,\n"
    entries.append(entry(f"{stem}.dist-info/RECORD", record.encode(), 0o644))
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{stem}-py3-none-{tags}.whl"
    with zipfile.ZipFile(path, "w") as wheel:
        for info, data in entries:
            wheel.writestr(info, data)
    print(f"✓ {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
