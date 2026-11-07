"""Every lambdas/ package a function imports must be copied into its zip by cdk/wx_stack.py.
make_lambda copies only shared/ and the function's own folder unless extra_packages names more.
WxClimateUpdater imports wx_climate_bootstrap.noaa and .era5 and failed every nightly run from at
least Sep 19 to Nov 7 2026 with "No module named 'wx_climate_bootstrap'"."""
import ast
import os

ROOT = os.path.join(os.path.dirname(__file__), "..")
LAMBDAS = os.path.join(ROOT, "lambdas")
PACKAGES = {d for d in os.listdir(LAMBDAS) if os.path.isfile(os.path.join(LAMBDAS, d, "__init__.py"))
            or os.path.isfile(os.path.join(LAMBDAS, d, "handler.py"))}


def _make_lambda_calls():
    tree = ast.parse(open(os.path.join(ROOT, "cdk", "wx_stack.py")).read())
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "make_lambda":
            pkg = node.args[1].value.split(".")[0]
            extra = next((ast.literal_eval(k.value) for k in node.keywords if k.arg == "extra_packages"), ())
            yield pkg, {"shared", pkg, *extra}


def _imported_packages(pkg):
    found = set()
    folder = os.path.join(LAMBDAS, pkg)
    for name in os.listdir(folder):
        if not name.endswith(".py"):
            continue
        for node in ast.walk(ast.parse(open(os.path.join(folder, name)).read())):
            if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                found.add(node.module.split(".")[0])
            elif isinstance(node, ast.Import):
                found.update(a.name.split(".")[0] for a in node.names)
    return found & PACKAGES


def test_every_imported_lambda_package_is_packaged():
    calls = list(_make_lambda_calls())
    assert len(calls) >= 10
    missing = {pkg: sorted(_imported_packages(pkg) - packaged) for pkg, packaged in calls}
    assert {k: v for k, v in missing.items() if v} == {}
