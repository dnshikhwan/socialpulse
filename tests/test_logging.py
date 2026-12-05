import json
import logging

import pytest

from socialpulse.logging import configure_logging, get_logger


@pytest.fixture(autouse=True)
def restore_root_logger():
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


def read_lines(capsys) -> list[dict]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_writes_one_json_object_per_line_with_extra_fields(capsys):
    configure_logging("INFO")

    get_logger("socialpulse.test").info("fetched %s", "videos", extra={"count": 3})

    [record] = read_lines(capsys)
    assert record["message"] == "fetched videos"
    assert record["level"] == "INFO"
    assert record["logger"] == "socialpulse.test"
    assert record["count"] == 3
    assert record["timestamp"].endswith("+00:00")


def test_exception_stays_on_one_line(capsys):
    configure_logging("INFO")

    try:
        raise RuntimeError("boom")
    except RuntimeError:
        get_logger("socialpulse.test").exception("failed")

    [record] = read_lines(capsys)
    assert "RuntimeError: boom" in record["exception"]


def test_level_defaults_to_setting_and_is_case_insensitive(capsys, monkeypatch):
    monkeypatch.setenv("LOG_LEVEL", "warning")
    configure_logging()

    logger = get_logger("socialpulse.test")
    logger.info("hidden")
    logger.warning("shown")

    assert [record["message"] for record in read_lines(capsys)] == ["shown"]


def test_configuring_twice_does_not_duplicate_lines(capsys):
    configure_logging("INFO")
    configure_logging("INFO")

    get_logger("socialpulse.test").info("once")

    assert len(read_lines(capsys)) == 1
