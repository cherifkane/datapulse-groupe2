#!/usr/bin/env bash
# Lignes de code « utiles » (sans commentaires ni lignes vides, docstrings exclues).
cd "$(dirname "$0")"
count() { python3 - "$@" <<'PY'
import sys, ast, io, tokenize
for path in sys.argv[1:]:
    src = open(path).read()
    doc_lines = set()
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and ast.get_docstring(node, clean=False):
            d = node.body[0]
            doc_lines.update(range(d.lineno, d.end_lineno + 1))
    n = sum(1 for i, l in enumerate(src.splitlines(), 1)
            if l.strip() and not l.strip().startswith("#") and i not in doc_lines)
    print(f"{path}: {n}")
PY
}
echo "== MapReduce =="; count mapper.py reducer.py
echo "== Spark ==";     count spark_compare.py
