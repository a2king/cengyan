"""Build the installable SDK ZIP with Python 3.11 or newer."""

import json
import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile


def main():
    root = Path(__file__).resolve().parent
    settings = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    build = settings["build-system"]
    project = settings["project"]

    # JSON string and string-array literals are also valid TOML literals.
    release_config = f"""\
[build-system]
requires = {json.dumps(build["requires"], ensure_ascii=False)}
build-backend = {json.dumps(build["build-backend"], ensure_ascii=False)}

[project]
name = {json.dumps(project["name"], ensure_ascii=False)}
version = {json.dumps(project["version"], ensure_ascii=False)}
description = {json.dumps(project["description"], ensure_ascii=False)}
requires-python = {json.dumps(project["requires-python"], ensure_ascii=False)}
dependencies = {json.dumps(project["dependencies"], ensure_ascii=False)}

[tool.setuptools.packages.find]
where = ["."]
include = ["pycengyan*"]
"""
    source = root / "src"
    package = source / "pycengyan"
    if not (package / "__init__.py").is_file():
        raise FileNotFoundError(package / "__init__.py")

    target = root / "dist" / f"{project['name']}-{project['version']}.zip"
    target.parent.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as temporary:
        staged = Path(temporary) / target.name
        with ZipFile(staged, "w", compression=ZIP_DEFLATED) as archive:
            archive.writestr("pyproject.toml", release_config)
            for path in sorted(package.rglob("*.py")):
                archive.write(path, path.relative_to(source).as_posix())
        staged.replace(target)
    print(target)


if __name__ == "__main__":
    main()
