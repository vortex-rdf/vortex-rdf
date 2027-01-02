#!/usr/bin/env bash
# Verifies the relative markdown links in the hand-written docs: every linked
# file exists, and a link into the source names a symbol that file defines, so
# that code that moves to another file breaks the link and code that moves
# within its file doesn't. The name comes from, in this order:
#   - the link title ([in memory](path "deleted"));
#   - the label, when it is a single backticked identifier ([`foo`](path));
#   - the identifier that opens the table row the link sits in
#     (| `FOO` | 4 | [`file.rs`](path) |).
# A file also defines the modules its path names. A link with no name stands
# for the whole file. A link to a line (`path#Lnn`) is an error.
#
# Prints one `doc:line: message` per failure and exits 1 if there is any.
# Run directly (`scripts/check-doc-links.sh`) or through scripts/ci-check.sh.
# Needs only bash and python3.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

docs=(README.md CONTRIBUTING.md docs/*.md encoded-search/README.md
  {java,js,python}/{,bench/}README.md)

existing=()
for doc in "${docs[@]}"; do
  [ -f "$doc" ] && existing+=("$doc")
done

python3 - "${existing[@]}" <<'PY'
import os
import re
import sys

LINK = re.compile(r"\]\(([^)\s]+)(?:\s+\"([^\"]*)\")?\)")
LINE = re.compile(r"^L\d+")
SOURCE = (".rs", ".py", ".pyi", ".java", ".ts")
IDENT = r"[A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)*"
LABEL_IDENT = re.compile(rf"^`({IDENT})`$")
ROW_KEY = re.compile(rf"^\s*\|\s*`({IDENT})`\s*\|")

failures = 0
file_text = {}


def text_of(path):
    if path not in file_text:
        with open(path, encoding="utf-8", errors="replace") as f:
            file_text[path] = f.read()
    return file_text[path]


def defines(path, name):
    """Whether `path` defines `name`: an item, a field or a variant, a macro,
    a re-export, a name given to a binding, or a module of its path."""
    n = re.escape(name)
    return name in os.path.splitext(path)[0].split("/") or re.search(
        rf"\b(?:fn|struct|enum|union|trait|type|const|static|mod|def|class|interface|record)\s+{n}\b"
        rf"|^\s*(?:pub(?:\([^)]*\))?\s+)?{n}\s*(?::(?!:)|,|\(|\{{)"
        rf"|\bmacro_rules!\s*{n}\b"
        rf"|^\s*pub\s+use\s+(?:\w+::)*{n}\s*;"
        rf"|\b(?:js_)?name\s*=\s*\"?{n}\b",
        text_of(path),
        re.MULTILINE,
    )


def label_before(line, close):
    """The text of the bracket pair that closes at line[close]."""
    depth = 0
    for i in range(close - 1, -1, -1):
        if line[i] == "]":
            depth += 1
        elif line[i] == "[":
            if depth == 0:
                return line[i + 1 : close]
            depth -= 1
    return None


def fail(doc, lineno, msg):
    global failures
    failures += 1
    print(f"{doc}:{lineno}: {msg}")


for doc in sys.argv[1:]:
    base = os.path.dirname(doc)
    in_fence = False
    with open(doc, encoding="utf-8") as f:
        for lineno, line in enumerate(f, 1):
            if line.lstrip().startswith("```"):
                in_fence = not in_fence
                continue
            if in_fence:
                continue
            row_key = ROW_KEY.match(line)
            for m in LINK.finditer(line):
                target, title = m.group(1), m.group(2)
                label = label_before(line, m.start())
                shown = f"[{label}]({target})"
                if re.match(r"^[a-z][a-z0-9+.-]*:", target) or target.startswith("#"):
                    continue  # external URL or same-document heading
                path, _, frag = target.partition("#")
                resolved = os.path.normpath(os.path.join(base, path))
                if not os.path.isfile(resolved):
                    fail(doc, lineno, f"{shown}: {resolved} does not exist")
                    continue
                if LINE.match(frag):
                    fail(
                        doc,
                        lineno,
                        f"{shown}: lines move: link the file, and name the symbol "
                        "in the label or the title",
                    )
                    continue
                if not resolved.endswith(SOURCE):
                    continue
                ident = LABEL_IDENT.match((label or "").strip()) or row_key
                name = title or (ident and ident.group(1).rsplit("::", 1)[-1])
                if name and not defines(resolved, name):
                    fail(doc, lineno, f"{shown}: {path} doesn't define `{name}`")

if failures:
    print(f"{failures} broken doc link(s)")
    sys.exit(1)
PY
