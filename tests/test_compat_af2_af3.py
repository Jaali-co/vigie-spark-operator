"""Tests for AF2/AF3 BaseOperator resolution."""

from __future__ import annotations

import importlib
import sys
import types
from unittest.mock import MagicMock


def _install_af2_stub():
    airflow = types.ModuleType("airflow")
    airflow.__version__ = "2.10.5"
    models = types.ModuleType("airflow.models")

    class BaseOperator:
        template_fields = ()

        def __init__(self, **kwargs):
            self.log = MagicMock()

    class Variable:
        @staticmethod
        def get(*a, **k):
            return {}

    models.BaseOperator = BaseOperator
    models.Variable = Variable
    sys.modules["airflow"] = airflow
    sys.modules["airflow.models"] = models
    sys.modules.pop("airflow.sdk", None)
    sys.modules.pop("vigie_spark_operator.compat", None)


def _install_af3_stub():
    airflow = types.ModuleType("airflow")
    airflow.__version__ = "3.2.2"
    sdk = types.ModuleType("airflow.sdk")

    class BaseOperator:
        template_fields = ()

        def __init__(self, **kwargs):
            self.log = MagicMock()

    class Variable:
        @staticmethod
        def get(*a, **k):
            return {}

    sdk.BaseOperator = BaseOperator
    sdk.Variable = Variable
    models = types.ModuleType("airflow.models")
    models.BaseOperator = object  # must not be used on AF3 path
    sys.modules["airflow"] = airflow
    sys.modules["airflow.sdk"] = sdk
    sys.modules["airflow.models"] = models
    sys.modules.pop("vigie_spark_operator.compat", None)


def test_compat_af2_uses_models():
    _install_af2_stub()
    compat = importlib.import_module("vigie_spark_operator.compat")
    importlib.reload(compat)
    assert compat.AIRFLOW_V_3_0_PLUS is False
    assert compat.BaseOperator is sys.modules["airflow.models"].BaseOperator


def test_compat_af3_uses_sdk():
    _install_af3_stub()
    compat = importlib.import_module("vigie_spark_operator.compat")
    importlib.reload(compat)
    assert compat.AIRFLOW_V_3_0_PLUS is True
    assert compat.BaseOperator is sys.modules["airflow.sdk"].BaseOperator
    assert compat.Variable is sys.modules["airflow.sdk"].Variable


def test_compat_af2_variable_lazy():
    _install_af2_stub()
    models = sys.modules["airflow.models"]

    class Variable:
        @staticmethod
        def get(*a, **k):
            return "x"

    models.Variable = Variable
    compat = importlib.import_module("vigie_spark_operator.compat")
    importlib.reload(compat)
    assert compat.Variable is Variable
