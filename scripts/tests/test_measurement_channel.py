"""Check the optional helper from the exact source exposed to a root shell."""

from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import runpy
import unittest
from unittest.mock import Mock


HELPER = (Path(__file__).resolve().parents[2]
          / "crates/engine/bamboo-tools/src/tools/exec_command/compare.py")
emit = runpy.run_path(str(HELPER))["emit_observation"]


class MeasurementChannel(unittest.TestCase):
    def test_one_call_emits_one_measured_scalar(self):
        for value, encoded in [(False, "false"), (True, "true"), (0, "0"),
                               (-(1 << 63), "-9223372036854775808"),
                               ((1 << 63) - 1, "9223372036854775807")]:
            observer = Mock(return_value=value)
            with redirect_stdout(StringIO()) as output:
                emit("actual", observer)
            observer.assert_called_once_with()
            self.assertEqual(output.getvalue(), "BAMBOO_OBSERVATION actual=" + encoded + "\n")

    def test_no_literal_value_or_invalid_field_can_start_a_measurement(self):
        observer = Mock()
        for name in ["", "1st", "a b", "a=b", "a\nb", "é", "a" * 65,
                     "BAMBOO_OBSERVATION", "BAMBOO_ACCEPTANCE", None]:
            with self.assertRaises(ValueError):
                emit(name, observer)
        observer.assert_not_called()
        with self.assertRaises(ValueError):
            emit("total", 7)

    def test_unsupported_values_and_exceptions_do_not_emit_a_result(self):
        with redirect_stdout(StringIO()) as output:
            for value in [1.0, "7", 1 << 63, -(1 << 63) - 1, {}, None]:
                with self.assertRaises(ValueError):
                    emit("n", lambda: value)
            with self.assertRaises(RuntimeError):
                emit("n", Mock(side_effect=RuntimeError()))
        self.assertEqual(output.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
