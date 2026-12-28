#!/usr/bin/env python3
"""env-setup.py : crée l'environnement conda « datapulse » et lance tout avec la bonne version de Spark.

Rien de permanent : ni ~/.bashrc, ni variable conda. Le script ne modifie que les processus qu'il lance.
Il est écrit en bibliothèque standard seule, donc il se lance avec n'importe quel Python (même 3.14).

    python env-setup.py                      # crée l'env si besoin, installe les dépendances, vérifie Spark, lance pytest
    python env-setup.py setup --skip-tests   # idem sans pytest
    python env-setup.py setup --with-airflow # ajoute apache-airflow 2.10.5 (tests de DAG)
    python env-setup.py setup --recreate     # supprime puis recrée l'env
    python env-setup.py check                # vérifie seulement (Java, Spark 3.5.x, imports)
    python env-setup.py run -- pytest tests/test_gold.py -q      # une commande dans l'env propre
    python env-setup.py run -- python apply_changes.py --no-tests
    eval "$(python env-setup.py shell)"      # propre au terminal courant : retire SPARK_HOME, règle JAVA_HOME et PATH
                                             # (disparaît à la fermeture du terminal)

Ce que fait l'« environnement propre » (identique pour setup, check, run et shell) :
  * SPARK_HOME est retiré (sinon pyspark charge les JARs d'une autre version de Spark)
  * PYTHONPATH est nettoyé de toute entrée « spark » / « py4j » venant d'une autre installation
  * JAVA_HOME pointe vers le Java 17 de l'env, PATH commence par le bin/ de l'env
  * PYSPARK_PYTHON et PYSPARK_DRIVER_PYTHON pointent vers le Python de l'env
"""
from __future__ import annotations

import argparse
import json
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
AIRFLOW_VERSION = "2.10.5"
EXPECTED_SPARK = "3.5"          # pyspark==3.5.3 dans requirements-dev.txt


# ------------------------------------------------------------------------------------------ affichage
def say(sym: str, msg: str) -> None:
    print(f"  {sym:<4} {msg}", flush=True)


def title(msg: str) -> None:
    print(f"\n== {msg} ==", flush=True)


def die(msg: str, code: int = 1) -> None:
    print(f"\nERREUR : {msg}", file=sys.stderr)
    sys.exit(code)


# ------------------------------------------------------------------------------------------ conda
def find_conda() -> str:
    for cand in (os.environ.get("CONDA_EXE"), shutil.which("conda"),
                 str(Path.home() / "anaconda3/bin/conda"), str(Path.home() / "miniconda3/bin/conda")):
        if cand and Path(cand).exists():
            return cand
    die("conda introuvable. Installer Miniconda/Anaconda ou définir CONDA_EXE.")
    return ""


def run(cmd: list[str], env: dict | None = None, check: bool = True, cwd: Path | None = None,
        dry: bool = False) -> subprocess.CompletedProcess:
    print("      $ " + " ".join(shlex.quote(c) for c in cmd), flush=True)
    if dry:
        return subprocess.CompletedProcess(cmd, 0)
    r = subprocess.run(cmd, env=env, cwd=cwd)
    if check and r.returncode != 0:
        die(f"commande en échec (code {r.returncode}) : {' '.join(cmd)}", r.returncode)
    return r


def env_prefix(conda: str, name: str) -> Path | None:
    out = subprocess.run([conda, "env", "list", "--json"], capture_output=True, text=True)
    if out.returncode != 0:
        die(f"conda env list a échoué : {out.stderr.strip()}")
    for p in json.loads(out.stdout).get("envs", []):
        if Path(p).name == name:
            return Path(p)
    return None


# ------------------------------------------------------------------------------------------ env propre
def clean_env(prefix: Path) -> dict:
    """Copie de os.environ sans l'influence d'une autre installation de Spark. N'agit que sur les enfants."""
    env = dict(os.environ)
    old_spark = env.pop("SPARK_HOME", None)
    env.pop("PYSPARK_SUBMIT_ARGS", None)

    def foreign(entry: str) -> bool:
        low = entry.lower()
        return bool(entry) and (("spark" in low or "py4j" in low) and str(prefix) not in entry)

    if "PYTHONPATH" in env:
        kept = [e for e in env["PYTHONPATH"].split(os.pathsep) if not foreign(e)]
        if kept:
            env["PYTHONPATH"] = os.pathsep.join(kept)
        else:
            env.pop("PYTHONPATH")

    path = [e for e in env.get("PATH", "").split(os.pathsep)
            if e and not (old_spark and e.startswith(old_spark)) and str(prefix / "bin") != e]
    env["PATH"] = os.pathsep.join([str(prefix / "bin")] + path)
    env["JAVA_HOME"] = str(prefix)
    env["CONDA_PREFIX"] = str(prefix)
    env["PYSPARK_PYTHON"] = env["PYSPARK_DRIVER_PYTHON"] = str(prefix / "bin" / "python")
    env.setdefault("SPARK_LOCAL_IP", "127.0.0.1")       # évite l'avertissement « hostname resolves to a loopback »
    env["_DATAPULSE_OLD_SPARK_HOME"] = old_spark or ""
    return env


def exports_for_shell(prefix: Path) -> str:
    """Lignes `eval`-ables : valables uniquement pour le terminal qui les évalue."""
    env = clean_env(prefix)
    lines = ["unset SPARK_HOME PYSPARK_SUBMIT_ARGS"]
    if "PYTHONPATH" in env:
        lines.append(f"export PYTHONPATH={shlex.quote(env['PYTHONPATH'])}")
    else:
        lines.append("unset PYTHONPATH")
    for k in ("JAVA_HOME", "PATH", "PYSPARK_PYTHON", "PYSPARK_DRIVER_PYTHON", "SPARK_LOCAL_IP"):
        lines.append(f"export {k}={shlex.quote(env[k])}")
    lines.append(f"echo 'datapulse : SPARK_HOME retiré, JAVA_HOME={prefix} (ce terminal uniquement)' >&2")
    return "\n".join(lines)


# ------------------------------------------------------------------------------------------ étapes
def step_create(a, conda: str) -> Path:
    title(f"1. Environnement conda « {a.name} »")
    prefix = env_prefix(conda, a.name)
    if prefix and a.recreate:
        say("..", "--recreate : suppression de l'environnement existant")
        run([conda, "env", "remove", "-n", a.name, "-y"], dry=a.dry_run)
        prefix = None
    if prefix:
        say("=", f"existe déjà : {prefix}")
        return prefix
    spec = [f"python={a.python}", f"openjdk={a.java}", "pip"]
    r = run([conda, "create", "-n", a.name, "-y", *spec], check=False, dry=a.dry_run)
    if r.returncode != 0:
        say("..", "canal par défaut en échec, nouvel essai avec conda-forge")
        run([conda, "create", "-n", a.name, "-y", "-c", "conda-forge", "--override-channels", *spec],
            dry=a.dry_run)
    if a.dry_run:
        return Path(f"/fake/{a.name}")
    prefix = env_prefix(conda, a.name)
    if not prefix:
        die("l'environnement a été créé mais reste introuvable")
    say("OK", f"créé : {prefix}")
    return prefix


def step_install(a, prefix: Path, env: dict) -> None:
    title("2. Dépendances")
    py = str(prefix / "bin" / "python")
    req = ROOT / a.requirements
    run([py, "-m", "pip", "install", "-q", "--upgrade", "pip"], env=env, dry=a.dry_run)
    if req.exists():
        run([py, "-m", "pip", "install", "-q", "-r", str(req)], env=env, dry=a.dry_run)
    else:
        say("!", f"{a.requirements} introuvable : installation minimale")
        run([py, "-m", "pip", "install", "-q", "pyspark==3.5.3", "pytest", "pyarrow", "numpy",
             "fastapi", "httpx"], env=env, dry=a.dry_run)
    run([py, "-m", "pip", "install", "-q", "pyyaml"], env=env, dry=a.dry_run)      # validation du compose
    api_req = ROOT / "api" / "requirements.txt"
    if api_req.exists() and a.with_api:
        run([py, "-m", "pip", "install", "-q", "-r", str(api_req)], env=env, dry=a.dry_run)
    if a.with_airflow:
        pyver = a.python
        constraint = (f"https://raw.githubusercontent.com/apache/airflow/constraints-{AIRFLOW_VERSION}/"
                      f"constraints-{pyver}.txt")
        say("..", f"apache-airflow {AIRFLOW_VERSION} (contraintes officielles, peut prendre quelques minutes)")
        run([py, "-m", "pip", "install", "-q", f"apache-airflow=={AIRFLOW_VERSION}",
             "--constraint", constraint], env=env, dry=a.dry_run)
    say("OK", "dépendances installées")


def step_check(prefix: Path, env: dict) -> bool:
    title("3. Vérification")
    ok = True
    py = str(prefix / "bin" / "python")
    if env.get("_DATAPULSE_OLD_SPARK_HOME"):
        say("OK", f"SPARK_HOME={env['_DATAPULSE_OLD_SPARK_HOME']} ignoré pour ce script et ses enfants")
    else:
        say("OK", "SPARK_HOME n'est pas défini")

    java = prefix / "bin" / "java"
    if java.exists():
        v = subprocess.run([str(java), "-version"], capture_output=True, text=True, env=env)
        first = (v.stderr or v.stdout).splitlines()[0] if (v.stderr or v.stdout) else "?"
        say("OK" if '"17' in first else "!", f"Java de l'env : {first}")
        ok &= '"17' in first
    else:
        say("KO", f"java absent de {prefix}/bin")
        ok = False

    code = ("import pyspark, sys\n"
            "from pyspark.sql import SparkSession as S\n"
            "s = S.builder.master('local[1]').config('spark.ui.enabled','false').getOrCreate()\n"
            "print('pyspark', pyspark.__version__, '| JVM Spark', s.version); s.stop()\n")
    r = subprocess.run([py, "-c", code], capture_output=True, text=True, env=env)
    if r.returncode == 0 and f"JVM Spark {EXPECTED_SPARK}" in r.stdout:
        say("OK", r.stdout.strip().splitlines()[-1])
    else:
        say("KO", "démarrage de Spark en échec :")
        print("\n".join("        " + l for l in (r.stdout + r.stderr).strip().splitlines()[-12:]))
        ok = False

    for mod in ("pytest", "yaml", "fastapi", "httpx"):
        r = subprocess.run([py, "-c", f"import {mod}"], capture_output=True, env=env)
        say("OK" if r.returncode == 0 else "!", f"import {mod}" + ("" if r.returncode == 0 else " : absent"))
    r = subprocess.run([py, "-c", "import airflow"], capture_output=True, env=env)
    say("OK" if r.returncode == 0 else "..",
        "apache-airflow présent" if r.returncode == 0 else "apache-airflow absent (tests de DAG ignorés ; --with-airflow)")
    return ok


def step_tests(a, prefix: Path, env: dict) -> int:
    title("4. Tests")
    py = str(prefix / "bin" / "python")
    r = run([py, "-m", "pytest", "tests", "-q", "-p", "no:cacheprovider", *a.pytest_args],
            env=env, check=False, cwd=ROOT, dry=a.dry_run)
    say("OK" if r.returncode == 0 else "KO", "pytest " + ("réussi" if r.returncode == 0 else f"code {r.returncode}"))
    return r.returncode


def need_prefix(conda: str, name: str) -> Path:
    prefix = env_prefix(conda, name)
    if not prefix:
        die(f"l'environnement « {name} » n'existe pas : lancer d'abord `python env-setup.py setup`")
    return prefix  # type: ignore[return-value]


# ------------------------------------------------------------------------------------------ main
def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--name", default="datapulse", help="nom de l'environnement conda (défaut : datapulse)")
    sub = ap.add_subparsers(dest="cmd")

    s = sub.add_parser("setup", help="crée l'env, installe, vérifie, teste (défaut)")
    s.add_argument("--python", default="3.11")
    s.add_argument("--java", default="17")
    s.add_argument("--requirements", default="requirements-dev.txt")
    s.add_argument("--recreate", action="store_true")
    s.add_argument("--with-airflow", action="store_true", help=f"installe apache-airflow {AIRFLOW_VERSION}")
    s.add_argument("--with-api", action="store_true", help="installe aussi api/requirements.txt (cassandra-driver...)")
    s.add_argument("--skip-tests", action="store_true")
    s.add_argument("--dry-run", action="store_true", help="affiche les commandes sans les exécuter")
    s.add_argument("pytest_args", nargs="*", help="arguments passés à pytest (après --)")

    sub.add_parser("check", help="vérifie Java, Spark et les imports")
    r = sub.add_parser("run", help="exécute une commande dans l'env propre : run -- <commande>")
    r.add_argument("command", nargs=argparse.REMAINDER)
    sub.add_parser("shell", help="affiche les lignes à `eval` pour le terminal courant")
    return ap


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    a = ap.parse_args(argv if argv is not None else sys.argv[1:])
    if a.cmd is None:
        a = ap.parse_args(["--name", a.name, "setup"] if "--name" in sys.argv else ["setup"])
    conda = find_conda()

    if a.cmd == "setup":
        if a.dry_run:
            print("[dry-run] aucune commande ne sera exécutée")
        prefix = step_create(a, conda)
        env = clean_env(prefix)
        step_install(a, prefix, env)
        if a.dry_run:
            return 0
        ok = step_check(prefix, env)
        rc = 0
        if ok and not a.skip_tests:
            rc = step_tests(a, prefix, env)
        elif not ok:
            say("KO", "tests non lancés : corriger d'abord la vérification ci-dessus")
            rc = 1
        title("Pour la suite (sans rien rendre permanent)")
        print("  Une commande dans l'env propre :")
        print("      python env-setup.py run -- pytest tests -q")
        print("  Ou, pour ce terminal seulement (disparaît à sa fermeture) :")
        print('      eval "$(python env-setup.py shell)"')
        return rc

    prefix = need_prefix(conda, a.name)
    if a.cmd == "check":
        return 0 if step_check(prefix, clean_env(prefix)) else 1
    if a.cmd == "shell":
        print(exports_for_shell(prefix))
        return 0
    if a.cmd == "run":
        cmd = a.command[1:] if a.command and a.command[0] == "--" else a.command
        if not cmd:
            die("rien à exécuter : python env-setup.py run -- pytest tests -q")
        env = clean_env(prefix)
        if cmd[0] == "python":
            cmd[0] = str(prefix / "bin" / "python")
        return subprocess.run(cmd, env=env, cwd=ROOT).returncode
    return 0


if __name__ == "__main__":
    sys.exit(main())
