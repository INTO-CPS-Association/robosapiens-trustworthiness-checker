"""Exercise a packaged module-based FMU after removing its original sources."""

import os
import zipfile
from pathlib import Path
from xml.etree import ElementTree

import numpy as np
import pytest
from fmpy import simulate_fmu


def test_packaged_modules_are_relocatable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fmu = Path(os.environ["TC_FMU_MODULE_PATH"]).resolve()
    with zipfile.ZipFile(fmu) as archive:
        names = set(archive.namelist())
        assert {
            "resources/spec.root.dsrv",
            "resources/spec.dsrv",
            "resources/local.dsrv",
            "resources/local/nested.dsrv",
            "resources/remote.dsrv",
            "resources/dsrv.toml",
        } <= names
        assert b"out verdict" in archive.read("resources/spec.root.dsrv")
        assert b"const enabled" in archive.read("resources/spec.dsrv")
        assert b"const active" in archive.read("resources/local/nested.dsrv")
        assert not any(name.endswith("unrelated.dsrv") for name in names)
        assert archive.read("resources/dsrv.toml").decode() == 'search = ["."]\n'
        xml = ElementTree.fromstring(archive.read("modelDescription.xml"))
        variables = {var.get("name"): var for var in xml.find("ModelVariables")}
        assert variables["velocity"].get("valueReference") == "7"
        assert variables["velocity"].find("Real").get("unit") == "m/s"
        assert variables["verdict"].get("valueReference") == "9"
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PYTHONPATH", raising=False)
    monkeypatch.delenv("VIRTUAL_ENV", raising=False)
    inputs = np.array(
        [(0.0, 3.0, False), (1.0, 8.0, False), (2.0, 8.0, False)],
        dtype=[
            ("time", np.float64),
            ("velocity", np.float64),
            ("emergency_stop", np.bool_),
        ],
    )
    result = simulate_fmu(
        filename=str(fmu),
        start_time=0.0,
        stop_time=2.0,
        step_size=1.0,
        input=inputs,
        output=["verdict"],
        validate=True,
    )
    assert bool(result["verdict"][0]) is True
    assert bool(result["verdict"][-1]) is False
