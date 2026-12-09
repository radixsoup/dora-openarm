# Copyright 2026 Enactic, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests for the node's event loop."""

import datetime
import itertools
import threading
import time
from unittest import mock

import numpy as np
import pyarrow as pa

from dora_openarm.main import POLL_TIMEOUT_S, QPOS_TYPE, parse_args, run


# Unix time in nanoseconds, like time.time_ns(). The driver sends commands
# from this time, and observations are made 1 second later.
_TIMESTAMP = (
    int(datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc).timestamp())
    * 1_000_000_000
)
_OBSERVATION_TIMESTAMP = _TIMESTAMP + 1_000_000_000

# Long enough for a worker thread to finish when nothing blocks it.
_WAIT_LIMIT_S = 5.0


def _now():
    return datetime.datetime.now(datetime.timezone.utc)


class _Wait:
    """Script item: report timeouts until `predicate(node)` holds."""

    def __init__(self, predicate):
        self.predicate = predicate


class _Node:
    """Plays a script of events and records the outputs.

    The script holds events, `_Wait`s, and callables, which are called
    when reached. An event's `timestamp` is set to the time it is
    delivered, like Dora's, unless the event has one; a callable
    `timestamp` is called at delivery. After the script, the inputs are
    closed.
    """

    def __init__(self, script):
        self.script = list(script)
        self.outputs = []
        self.timeouts = []
        self.deadline = None

    def next(self, timeout=None):
        self.timeouts.append(timeout)
        while self.script:
            item = self.script[0]
            if isinstance(item, _Wait):
                if item.predicate(self):
                    self.script.pop(0)
                    self.deadline = None
                    continue
                if self.deadline is None:
                    self.deadline = time.monotonic() + _WAIT_LIMIT_S
                elif time.monotonic() > self.deadline:
                    raise AssertionError("the node did not reach the state")
                time.sleep(0.001)
                return {"type": "ERROR", "error": "Timeout event stream error"}
            self.script.pop(0)
            if callable(item):
                item()
                continue
            metadata = dict(item["metadata"])
            timestamp = metadata.get("timestamp", _now)
            metadata["timestamp"] = timestamp() if callable(timestamp) else timestamp
            return {**item, "metadata": metadata}
        return None

    def timestamp(self):
        return _now()

    def send_output(self, output_id, data, metadata):
        self.outputs.append((output_id, data.to_pylist(), metadata))

    def statuses(self):
        return [
            (value[0], metadata)
            for output_id, value, metadata in self.outputs
            if output_id == "status"
        ]

    def phases(self, phase):
        return [
            (value, metadata)
            for value, metadata in self.statuses()
            if metadata.get("phase") == phase
        ]


def _completed(count=1):
    """Wait until `count` operations completed."""
    return _Wait(lambda node: len(node.phases("completed")) >= count)


def _phase(phase, count=1):
    return _Wait(lambda node: len(node.phases(phase)) >= count)


class _Driver:
    """Sends targets clipped to [-1, 1], except for the targets in `rejected`.

    Fails to start if `started` is False. `start()` and `stop()` wait for
    `release` and raise `error` if set.
    """

    def __init__(self, started=True, rejected=(), blocked=False, error=None):
        self.started = started
        self.rejected = rejected
        self.release = threading.Event()
        if not blocked:
            self.release.set()
        self.error = error
        self.calls = []
        self.safety_stop_reason = None
        self._clock = itertools.count(_TIMESTAMP)
        self.last_command = np.zeros(8)
        self.last_command_dispatch_timestamp_ns = None

    def start(self):
        self.calls.append("start")
        self.release.wait()
        if self.error is not None:
            raise self.error
        # The startup motion sends the current position.
        self.last_command_dispatch_timestamp_ns = next(self._clock)
        self.calls.append("started")
        return self.started

    def stop(self):
        self.calls.append("stop")
        self.release.wait()
        self.calls.append("stopped")

    def move_to_start_position(self):
        self.calls.append("move_to_start_position")

    def fetch_position(self, refresh=True):
        return np.zeros(8)

    def send_position(self, position):
        if any(np.array_equal(position, target) for target in self.rejected):
            return False
        self.calls.append(("send_position", list(position)))
        self.last_command = np.clip(position, -1, 1)
        self.last_command_dispatch_timestamp_ns = next(self._clock)
        return True

    def sent(self):
        return [call for call in self.calls if call[0] == "send_position"]


def _input(event_id, value=None, **metadata):
    if value is None:
        value = pa.array([])
    return {"type": "INPUT", "id": event_id, "value": value, "metadata": metadata}


def _command(command, **metadata):
    return _input("command", pa.array([command]), **metadata)


def _move(position, **metadata):
    value = pa.array([{"qpos": position}], type=QPOS_TYPE)
    return _input("move_position", value, **metadata)


def _node(script, argv, driver):
    node = _Node(script)
    # Don't depend on the STOP and MAX_INPUT_AGE_MS environment variables.
    args = parse_args(["--stop", "--max-input-age-ms", "0", *argv])
    create_driver = driver if callable(driver) else lambda name: driver
    # Use a fixed wall-clock time.
    with mock.patch("time.time_ns", return_value=_OBSERVATION_TIMESTAMP):
        run(node, args, create_driver)
    return node


def _run(script, argv, driver):
    return _node(script, argv, driver).outputs


def _without_status(outputs):
    return [output for output in outputs if output[0] != "status"]


def test_commanded_position():
    """commanded_position reports the target that the driver sent last."""
    outputs = _run(
        [
            _completed(),
            _input("request_position", tag="startup"),
            _move([2.0] * 8),
            _input("request_position", tag="move"),
        ],
        ["--no-align", "--start-on-startup"],
        _Driver(),
    )
    assert _without_status(outputs) == [
        (
            "position",
            [{"qpos": [0.0] * 8}],
            {
                "tag": "startup",
                "start_epoch": 1,
                "observation_timestamp": _OBSERVATION_TIMESTAMP,
            },
        ),
        (
            "commanded_position",
            [{"qpos": [0.0] * 8}],
            {
                "tag": "startup",
                "start_epoch": 1,
                "observation_timestamp": _OBSERVATION_TIMESTAMP,
                "dispatch_timestamp": _TIMESTAMP,
            },
        ),
        (
            "position",
            [{"qpos": [0.0] * 8}],
            {
                "tag": "move",
                "start_epoch": 1,
                "observation_timestamp": _OBSERVATION_TIMESTAMP,
            },
        ),
        # The driver clipped the target.
        (
            "commanded_position",
            [{"qpos": [1.0] * 8}],
            {
                "tag": "move",
                "start_epoch": 1,
                "observation_timestamp": _OBSERVATION_TIMESTAMP,
                "dispatch_timestamp": _TIMESTAMP + 1,
            },
        ),
    ]


def test_start_on_startup_status():
    """--start-on-startup reports the start like a start command."""
    node = _node([_completed()], ["--no-align", "--start-on-startup"], _Driver())
    statuses = node.statuses()
    assert statuses[0] == ("stopped", {"start_epoch": 0})
    (requested, completed) = statuses[1:3]
    assert requested[0] == "starting"
    assert completed[0] == "started"
    assert completed[1]["result"] == "succeeded"
    assert completed[1]["start_epoch"] == 1
    # The node made an operation_id and used it for both phases.
    assert completed[1]["operation_id"] == requested[1]["operation_id"]


def test_start_failure():
    """A failed start keeps the arm stopped and the epoch unchanged."""
    driver = _Driver(started=False)
    node = _node(
        [
            _command("start"),
            _completed(),
            _input("request_position"),
            _move([0.5] * 8),
        ],
        ["--no-align"],
        driver,
    )
    assert _without_status(node.outputs) == []
    assert driver.sent() == []
    assert [value for value, _ in node.statuses()] == [
        "stopped",  # The initial status.
        "starting",
        "stopped",
    ]
    (_, completed) = node.phases("completed")[0]
    assert completed["start_epoch"] == 0
    assert completed["result"] == "failed"
    assert completed["reason"] == "the driver failed to start"
    # The failed arm is kept and stopped on exit, disabling its motors.
    assert driver.calls[-2:] == ["stop", "stopped"]


def _commanded_position_metadata(outputs):
    return [
        metadata
        for output_id, _, metadata in outputs
        if output_id == "commanded_position"
    ]


def test_commanded_position_command_metadata():
    """Only the move_position that the driver sent last adds its metadata."""
    outputs = _run(
        [
            _completed(),
            _input("request_position"),
            # _Node adds Dora's timestamp.
            _move([0.25] * 8, chunk_id="A", observation_timestamp=1),
            _input("request_position"),
            _move([0.5] * 8, chunk_id="B"),
            _input("request_position"),
        ],
        ["--no-align", "--start-on-startup"],
        _Driver(rejected=[[0.5] * 8]),
    )
    assert _commanded_position_metadata(outputs) == [
        # The startup motion has no move_position metadata.
        {
            "start_epoch": 1,
            "observation_timestamp": _OBSERVATION_TIMESTAMP,
            "dispatch_timestamp": _TIMESTAMP,
        },
        # Dora's timestamp is dropped, and observation_timestamp is this
        # node's, not A's.
        {
            "start_epoch": 1,
            "observation_timestamp": _OBSERVATION_TIMESTAMP,
            "chunk_id": "A",
            "dispatch_timestamp": _TIMESTAMP + 1,
        },
        # The driver rejected B, so A is still the last sent command.
        {
            "start_epoch": 1,
            "observation_timestamp": _OBSERVATION_TIMESTAMP,
            "chunk_id": "A",
            "dispatch_timestamp": _TIMESTAMP + 1,
        },
    ]


def test_commanded_position_alignment_metadata():
    """An intermediate alignment step adds its move_position metadata."""
    outputs = _run(
        [
            _completed(),
            _move([0.5] * 8, chunk_id="A"),
            _input("request_position"),
        ],
        ["--align", "--start-on-startup"],
        _Driver(),
    )
    assert _commanded_position_metadata(outputs) == [
        {
            "start_epoch": 1,
            "observation_timestamp": _OBSERVATION_TIMESTAMP,
            "chunk_id": "A",
            "dispatch_timestamp": _TIMESTAMP + 1,
        },
    ]


def test_commanded_position_metadata_after_restart():
    """Metadata from a previous session is not added."""
    outputs = _run(
        [
            _completed(),
            _move([0.25] * 8, chunk_id="A"),
            _command("start"),
            _completed(2),
            _input("request_position"),
        ],
        ["--no-align", "--start-on-startup"],
        _Driver(),
    )
    assert _commanded_position_metadata(outputs) == [
        # The new session's startup motion has no move_position metadata.
        {
            "start_epoch": 2,
            "observation_timestamp": _OBSERVATION_TIMESTAMP,
            "dispatch_timestamp": _TIMESTAMP + 2,
        },
    ]


def test_inputs_dropped_during_start():
    """Inputs that arrive while starting are dropped and counted."""
    driver = _Driver(blocked=True)
    node = _node(
        [
            _command("start", operation_id="op-1"),
            _phase("requested"),
            _move([0.5] * 8),
            _input("request_state"),
            _input("request_position"),
            driver.release.set,
            _completed(),
        ],
        ["--no-align"],
        driver,
    )
    assert driver.sent() == []
    assert _without_status(node.outputs) == []
    (value, completed) = node.phases("completed")[0]
    assert value == "started"
    assert completed["operation_id"] == "op-1"
    assert completed["dropped_inputs"] == 3
    assert completed["duration_ms"] >= 0
    assert completed["max_loop_gap_ms"] >= 0


def test_stopped_after_driver_stop():
    """`stopped` is published only after the driver finished stopping."""
    driver = _Driver()
    stopped_when_published = []

    def check():
        # The worker is in stop(), and nothing says stopped yet.
        assert node.phases("completed")[-1][1]["operation"] == "start"
        assert node.statuses()[-1][0] == "stopping"
        driver.release.set()

    node = _Node(
        [
            _completed(),
            driver.release.clear,
            _command("stop", operation_id="op-stop"),
            _Wait(lambda node: driver.calls[-1] == "stop"),
            check,
            _completed(2),
        ]
    )
    original_send_output = node.send_output

    def send_output(output_id, data, metadata):
        if output_id == "status" and data.to_pylist() == ["stopped"]:
            stopped_when_published.append(list(driver.calls))
        original_send_output(output_id, data, metadata)

    node.send_output = send_output
    args = parse_args(["--stop", "--max-input-age-ms", "0", "--start-on-startup"])
    try:
        run(node, args, lambda name: driver)
    finally:
        driver.release.set()
    requested = node.phases("requested")[1]
    assert requested == (
        "stopping",
        {
            "start_epoch": 1,
            "operation": "stop",
            "operation_id": "op-stop",
            "phase": "requested",
        },
    )
    (value, completed) = node.phases("completed")[1]
    assert value == "stopped"
    assert completed["operation_id"] == "op-stop"
    assert completed["result"] == "succeeded"
    # The initial status and the stop's completion.
    assert stopped_when_published[1][-1] == "stopped"


def test_stop_reserved_during_start():
    """A stop during the start runs right after it, without following."""
    driver = _Driver(blocked=True)
    node = _node(
        [
            _command("start", operation_id="op-start"),
            _phase("requested"),
            _command("stop", operation_id="op-stop"),
            _phase("reserved"),
            driver.release.set,
            _completed(2),
            _move([0.5] * 8),
        ],
        ["--no-align"],
        driver,
    )
    assert [value for value, _ in node.statuses()] == [
        "stopped",
        "starting",
        "stop_reserved",
        # The start completed, but the reserved stop runs next.
        "stopping",
        "stopping",
        "stopped",
    ]
    reserved = node.phases("reserved")[0][1]
    assert reserved["operation_id"] == "op-stop"
    completed = [metadata for _, metadata in node.phases("completed")]
    assert [m["operation_id"] for m in completed] == ["op-start", "op-stop"]
    assert [m["result"] for m in completed] == ["succeeded", "succeeded"]
    assert driver.calls == ["start", "started", "stop", "stopped"]
    assert driver.sent() == []


def test_start_stop_start_during_start():
    """While starting, a start is rejected, and a reserved stop is kept."""
    driver = _Driver(blocked=True)
    node = _node(
        [
            _command("start", operation_id="A"),
            _phase("requested"),
            _command("start", operation_id="A2"),
            _command("stop", operation_id="B"),
            _command("stop", operation_id="B2"),
            _command("start", operation_id="C"),
            _phase("rejected", 2),
            driver.release.set,
            _completed(2),
        ],
        ["--no-align"],
        driver,
    )
    rejected = {m["operation_id"]: m["reason"] for _, m in node.phases("rejected")}
    assert rejected == {"A2": "a start is in progress", "C": "a stop is reserved"}
    merged = node.phases("merged")
    assert [(m["operation_id"], m["merged_into"]) for _, m in merged] == [("B2", "B")]
    completed = [m["operation_id"] for _, m in node.phases("completed")]
    # The stop reserved before C is neither overwritten nor dropped.
    assert completed == ["A", "B"]
    assert node.statuses()[-1][0] == "stopped"
    assert driver.calls.count("start") == 1


def test_start_while_stopping():
    """A start while stopping is rejected, and a second stop is merged."""
    driver = _Driver()
    node = _node(
        [
            _completed(),
            driver.release.clear,
            _command("stop", operation_id="S"),
            _phase("requested", 2),
            _command("start", operation_id="T"),
            _command("stop", operation_id="S2"),
            driver.release.set,
            _completed(2),
        ],
        ["--no-align", "--start-on-startup"],
        driver,
    )
    (value, rejected) = node.phases("rejected")[0]
    assert value == "stopping"
    assert rejected["operation_id"] == "T"
    assert rejected["reason"] == "a stop is in progress"
    assert node.phases("merged")[0][1]["merged_into"] == "S"
    assert node.statuses()[-1][0] == "stopped"
    assert driver.calls.count("start") == 1


def test_inputs_closed_during_operation():
    """When the inputs close, the start and the reserved stop finish first."""
    driver = _Driver(blocked=True)
    timer = threading.Timer(0.1, driver.release.set)
    node = _node(
        [
            _command("start", operation_id="A"),
            _command("stop", operation_id="B"),
            _phase("reserved"),
            timer.start,
        ],
        ["--no-align"],
        driver,
    )
    completed = [m["operation_id"] for _, m in node.phases("completed")]
    assert completed == ["A", "B"]
    # The reserved stop stopped the arm, so there is no other stop on exit.
    assert driver.calls == ["start", "started", "stop", "stopped"]


def test_completion_without_inputs():
    """Completion is reported while no input arrives."""
    driver = _Driver(blocked=True)
    node = _node(
        [
            _command("start"),
            _phase("requested"),
            driver.release.set,
            # Only timeouts from here.
            _completed(),
        ],
        ["--no-align"],
        driver,
    )
    assert node.phases("completed")[0][0] == "started"
    assert set(node.timeouts) == {POLL_TIMEOUT_S}


def test_driver_exception():
    """A driver error fails the start, and a later stop disables the motors."""
    driver = _Driver(error=RuntimeError("CAN interface is down"))
    node = _node(
        [
            _command("start"),
            _completed(),
            _command("stop"),
            _completed(2),
        ],
        ["--no-align"],
        driver,
    )
    (value, completed) = node.phases("completed")[0]
    assert value == "stopped"
    assert completed["result"] == "failed"
    assert completed["reason"] == "RuntimeError: CAN interface is down"
    assert node.phases("completed")[1][1]["result"] == "succeeded"
    assert driver.calls == ["start", "stop", "stopped"]


def test_driver_creation_exception():
    """An error while creating the driver also fails the start."""

    def create_driver(name):
        raise OSError("No such device")

    node = _node([_command("start"), _completed()], ["--no-align"], create_driver)
    (value, completed) = node.phases("completed")[0]
    assert value == "stopped"
    assert completed["reason"] == "OSError: No such device"


def test_inputs_sent_before_completion_dropped():
    """Inputs that Dora sent before the start completed are dropped."""
    driver = _Driver(blocked=True)
    sent_before = _now()
    node = _node(
        [
            _command("start"),
            _phase("requested"),
            driver.release.set,
            _completed(),
            _move([0.25] * 8, timestamp=sent_before),
            _move([0.5] * 8),
        ],
        ["--no-align"],
        driver,
    )
    assert driver.sent() == [("send_position", [0.5] * 8)]
    assert node.phases("completed")[0][1]["dropped_inputs"] == 0


def test_max_input_age(capsys):
    """Inputs older than --max-input-age-ms are dropped."""
    driver = _Driver()

    def ago(ms):
        return lambda: _now() - datetime.timedelta(milliseconds=ms)

    _node(
        [
            _completed(),
            # Make the old input newer than the completion.
            lambda: time.sleep(0.2),
            _move([0.25] * 8, timestamp=ago(100)),
            _move([0.5] * 8, timestamp=ago(10)),
        ],
        ["--no-align", "--start-on-startup", "--max-input-age-ms", "50"],
        driver,
    )
    assert driver.sent() == [("send_position", [0.5] * 8)]
    assert "dropped inputs: too_old=1" in capsys.readouterr().out
