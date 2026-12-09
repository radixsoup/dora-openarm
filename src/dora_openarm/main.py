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

"""Node to control OpenArm."""

import argparse
import concurrent.futures
import dataclasses
import datetime
import enum
import dora
import openarm_driver
import os
import pathlib
import time
import uuid
import pyarrow as pa
import numpy as np


class ArmStatus(str, enum.Enum):
    """Arm control states."""

    STOPPED = "stopped"
    STARTED = "started"
    ALIGNED = "aligned"
    # Published while a start or a stop runs on the worker thread.
    STARTING = "starting"
    STOPPING = "stopping"
    # A stop arrived while starting. It runs as soon as the start finishes.
    STOP_RESERVED = "stop_reserved"


class Phase(str, enum.Enum):
    """Phases of a start or stop operation reported on `status`."""

    REQUESTED = "requested"
    RESERVED = "reserved"
    COMPLETED = "completed"
    REJECTED = "rejected"
    MERGED = "merged"


# Inputs that touch the driver. They are dropped while a start or a stop runs.
DRIVER_INPUTS = ("move_position", "request_state", "request_position")

# How long the loop waits for an input before checking the worker again.
POLL_TIMEOUT_S = 0.05

# How often the number of dropped inputs is logged.
DROP_LOG_INTERVAL_S = 1.0

_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)


def _timestamp_ns(value) -> int | None:
    """Convert Dora's timestamp (a UTC datetime) to Unix nanoseconds."""
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=datetime.timezone.utc)
        return (value - _EPOCH) // datetime.timedelta(microseconds=1) * 1000
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


@dataclasses.dataclass
class Operation:
    """A start or a stop that runs, or will run, on the worker thread."""

    kind: str  # "start" or "stop"
    operation_id: str
    metadata: dict
    started_at_s: float = 0.0
    future: concurrent.futures.Future | None = None
    dropped_inputs: int = 0
    max_loop_gap_s: float = 0.0


@dataclasses.dataclass
class AlignState:
    """State for alignment."""

    align_target: np.ndarray = None
    step_limit: float = 0.001


def _align(arm, state, new_position, name, threshold, trigger=None):
    """Safety: Align OpenArm with the position."""
    if trigger == "gripper":  # Check if gripper is active (threshold ~ -10 deg)
        gripper_position = new_position[-1]  # Last value is gripper's position
        if name == "right_arm":
            is_gripping = gripper_position > np.deg2rad(-5)
        elif name == "left_arm":
            is_gripping = gripper_position < np.deg2rad(5)
        if not is_gripping:
            return False

    current_position = np.array(arm.fetch_position(), dtype=np.float32)

    if state.align_target is None:
        state.align_target = current_position.copy()

    def is_aligned(position1, position2):
        return np.all(np.abs(position1[:-1] - position2[:-1]) < threshold)

    # If OpenArm is already aligned, alignment completes once the driver
    # accepts the final target.
    if is_aligned(new_position, current_position):
        return arm.send_position(new_position)
    diff = new_position - state.align_target
    step_move = np.clip(diff, -state.step_limit, state.step_limit)
    next_target = state.align_target + step_move

    # Advance only when the driver accepts the target, so that a rejected
    # step is retried instead of skipped.
    if arm.send_position(next_target):
        state.align_target = next_target

    # Check the physical position on the next command after the arm has moved.
    return False


def _env_flag(name, default=False):
    v = os.getenv(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


QPOS_TYPE = pa.struct([("qpos", pa.list_(pa.float32()))])

# Counters openarm_can keeps per interface. They latch, so a consumer that
# wants "during this episode" has to difference them against a baseline of
# its own rather than expect them to fall back to zero.
BUS_TYPE = pa.struct(
    [
        # The only instantaneous field. A bus-off with no auto-restart shows
        # up here; one that auto-restarts only moves the counters.
        ("carrier", pa.bool_()),
        ("bus_off", pa.int64()),
        ("error_passive", pa.int64()),
        ("error_warning", pa.int64()),
        ("ack_error", pa.int64()),
        ("tx_overflow", pa.int64()),
        ("rx_overflow", pa.int64()),
        ("net_down", pa.int64()),
    ]
)

STATE_TYPE = pa.struct(
    [
        ("qpos", pa.list_(pa.float32())),
        ("qvel", pa.list_(pa.float32())),
        ("qtorque", pa.list_(pa.float32())),
        ("tmos", pa.list_(pa.int32())),
        ("trotor", pa.list_(pa.int32())),
        # One entry per motor, in the same order as qpos: the motor's own
        # status nibble by name, or "SILENT" when it has stopped answering.
        ("motor_status", pa.list_(pa.string())),
        ("bus", BUS_TYPE),
    ]
)


_EMPTY_BUS = {
    "carrier": True,
    "bus_off": 0,
    "error_passive": 0,
    "error_warning": 0,
    "ack_error": 0,
    "tx_overflow": 0,
    "rx_overflow": 0,
    "net_down": 0,
}


def build_qpos_output(qpos: np.ndarray) -> pa.Array:
    """Wrap a qpos array as a length-1 StructArray: [{"qpos": [...]}]."""
    return pa.array([{"qpos": qpos}], type=QPOS_TYPE)


def _bus_snapshot(bus: dict) -> dict:
    """Narrow openarm_driver's get_health() bus dict to what `state` publishes.

    get_health() reports every counter openarm_can tracks; `state` only ever
    surfaced the subset an operator acts on, so this keeps that surface
    unchanged rather than growing STATE_TYPE (and every UI reading it) every
    time openarm_driver's own diagnostics grow.
    """
    if not bus:
        return dict(_EMPTY_BUS)
    return {
        "carrier": bus["carrier"],
        "bus_off": bus["bus_off"],
        "error_passive": bus["error_passive"],
        "error_warning": bus["error_warning"],
        "ack_error": bus["ack_error"],
        "tx_overflow": bus["tx_overflow"],
        "rx_overflow": bus["rx_overflow"],
        "net_down": bus["write_net_down"],
    }


def build_state_output(state, health: tuple[list[str], dict]) -> pa.Array:
    """Wrap a state dict as a length-1 StructArray: [{"qpos": [...], ...}].

    `health` is `arm.get_health()`'s return value, forwarded as-is: this
    node reports what openarm_driver already knows and does not read
    openarm_can itself.
    """
    motor_status, bus = health
    bus = _bus_snapshot(bus)
    return pa.array(
        [
            {
                "qpos": state["qpos"],
                "qvel": state["qvel"],
                "qtorque": state["qtorque"],
                "tmos": state["tmos"],
                "trotor": state["trotor"],
                "motor_status": motor_status,
                "bus": bus,
            }
        ],
        type=STATE_TYPE,
    )


def extract_position(value: pa.Array) -> np.ndarray:
    """Read a position from a struct, or a flat array as-is.

    The struct is a length-1 struct containing `qpos` (`[{"qpos": [...]}]`),
    or a legacy struct with one `new_position` row per joint.
    """
    if pa.types.is_struct(value.type):
        if "qpos" in value.type.names:
            value = value.field("qpos")[0].values
        else:
            value = value.field("new_position")
    return np.array(value, dtype=np.float32)


def command_epoch_matches(metadata: dict, start_epoch: int) -> bool:
    """Accept legacy commands or commands addressed to the current start."""
    if "start_epoch" not in metadata:
        return True
    value = metadata["start_epoch"]
    return (
        isinstance(value, int) and not isinstance(value, bool) and value == start_epoch
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the node's command line arguments."""
    parser = argparse.ArgumentParser(description="Control OpenArm")
    parser.add_argument(
        "--side",
        choices=["right", "left"],
        default="right",
        help="right or left",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="The configuration file for this OpenArm",
        type=pathlib.Path,
    )
    parser.add_argument(
        "--can-interface",
        default=None,
        help=(
            "SocketCAN interface, overriding the config. Which interface an "
            "arm is on is a property of the machine rather than of the arm, "
            "so a host that names them differently can be handled without "
            "editing the config (default: the config's)."
        ),
    )
    parser.add_argument(
        "--align-trigger",
        choices=["gripper"],
        default=None,
        help="Alignment trigger: gripper (default: None)",
    )
    parser.add_argument(
        "--align-threshold",
        default=0.1,
        help="Alignment threshold [rad] (default: 0.1)",
        type=float,
    )
    parser.add_argument(
        "--align-delta-limit",
        default=0.001,
        help="Maximum joint delta per alignment command [rad] (default: 0.001).",
        type=float,
    )
    parser.add_argument(
        "--align",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Align to incoming position commands after start (default: enabled).",
    )
    parser.add_argument(
        "--stop",
        action=argparse.BooleanOptionalAction,
        default=_env_flag("STOP", True),
        help="Stop the arm on exit.",
    )
    parser.add_argument(
        "--refresh-every-request",
        action=argparse.BooleanOptionalAction,
        default=_env_flag("REFRESH", True),
        help="Refresh OpenArm on every request to make it more accurate.",
    )
    parser.add_argument(
        "--start-on-startup",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Start the arm on startup.",
    )
    parser.add_argument(
        "--max-input-age-ms",
        default=float(os.getenv("MAX_INPUT_AGE_MS", "200")),
        help=(
            "Drop move_position, request_state and request_position inputs "
            "older than this, measured from when Dora sent them. 0 disables "
            "the check (default: the MAX_INPUT_AGE_MS environment variable, "
            "or 200)."
        ),
        type=float,
    )
    args = parser.parse_args(argv)
    if args.align_delta_limit <= 0.0:
        parser.error("--align-delta-limit must be positive")
    if args.max_input_age_ms < 0.0:
        parser.error("--max-input-age-ms must not be negative")
    return args


def run(node, args: argparse.Namespace, create_driver):
    """Move to the given position and output the current position.

    `create_driver(name)` creates a new, not yet started, OpenArm driver
    for the arm `name`.

    Starting and stopping move the arm for a few seconds, so they run on a
    worker thread while this loop keeps taking events off Dora's queue. Only
    the worker touches the driver while an operation runs, and only this
    loop calls `node`, so the two never use the CAN bus or the node at the
    same time.
    """
    name = f"{args.side}_arm"
    align_threshold = args.align_threshold
    arm = None
    start_epoch = 0
    ready_status = ArmStatus.ALIGNED if args.align else ArmStatus.STARTED
    max_input_age_ns = int(args.max_input_age_ms * 1_000_000)

    if hasattr(node, "timestamp"):

        def now_ns() -> int:
            # Dora's own clock, the one that stamps the inputs.
            return _timestamp_ns(node.timestamp())
    else:

        def now_ns() -> int:
            # This Dora has no Node.timestamp(). The wall clock is what
            # Dora's HLC follows on one host, so it is close enough to
            # compare against the inputs' timestamps.
            return time.time_ns()

    def output_metadata(metadata: dict | None = None) -> dict:
        result = dict(metadata or {})
        # Let Dora stamp the output.
        result.pop("timestamp", None)
        result["start_epoch"] = start_epoch
        return result

    # The dispatch timestamp and metadata of the last move_position whose
    # target the driver sent.
    sent_command = None

    def send_commanded_position(metadata: dict):
        # The driver resets this on start, so it is None until the
        # first position command of this session is dispatched.
        dispatch_timestamp = arm.last_command_dispatch_timestamp_ns
        if dispatch_timestamp is None:
            return
        # Add the metadata only if the last sent target came from a
        # move_position, not from e.g. the driver's startup motion.
        command_metadata = {}
        if sent_command is not None and sent_command[0] == dispatch_timestamp:
            command_metadata = sent_command[1]
        node.send_output(
            "commanded_position",
            build_qpos_output(np.asarray(arm.last_command, dtype=np.float32)),
            {
                **metadata,
                **command_metadata,
                # Keys this node sets take precedence over the command's.
                "start_epoch": metadata["start_epoch"],
                "observation_timestamp": metadata["observation_timestamp"],
                "dispatch_timestamp": dispatch_timestamp,
            },
        )

    align_state = None
    status = ArmStatus.STOPPED

    # The running operation, and a stop that waits for the running start.
    running: Operation | None = None
    reserved_stop: Operation | None = None
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=1, thread_name_prefix=f"{name}-worker"
    )

    # Inputs that Dora sent before this time belong to the time before the
    # last operation completed, so they are dropped.
    accept_after_ns = None
    dropped = {"during_operation": 0, "before_completion": 0, "too_old": 0}
    last_drop_log_s = time.monotonic()

    def published_status():
        if reserved_stop is not None:
            return ArmStatus.STOP_RESERVED
        if running is not None:
            return ArmStatus.STARTING if running.kind == "start" else ArmStatus.STOPPING
        return status

    def send_status(value, metadata: dict | None = None):
        node.send_output("status", pa.array([value]), output_metadata(metadata))

    def send_phase(operation: Operation, phase: Phase, value, **extra):
        send_status(
            value,
            {
                **operation.metadata,
                "operation": operation.kind,
                "operation_id": operation.operation_id,
                "phase": phase.value,
                **extra,
            },
        )

    def new_operation(kind: str, metadata: dict) -> Operation:
        metadata = dict(metadata)
        metadata.pop("timestamp", None)
        operation_id = metadata.pop("operation_id", None)
        if not isinstance(operation_id, str) or not operation_id:
            # Commands from senders that don't set one.
            operation_id = uuid.uuid4().hex
        return Operation(kind, operation_id, metadata)

    # The worker's jobs. They return (arm, succeeded, reason) and never raise,
    # so that a driver error fails the operation instead of the node.

    def start_job(old_arm):
        # The driver that a later stop has to disable if this fails.
        kept = old_arm
        try:
            if old_arm is not None:
                old_arm.stop()  # Stop the existing session before replacing it
                kept = None
            # Re-initialize the arm to ensure a fresh start
            kept = create_driver(name)
            # Keep the failed arm so that a later stop disables its motors.
            if not kept.start():
                reason = getattr(kept, "safety_stop_reason", None)
                if not isinstance(reason, str) or not reason:
                    reason = "the driver failed to start"
                return kept, False, reason
            return kept, True, ""
        except Exception as error:  # Reported as a failed start.
            return kept, False, f"{type(error).__name__}: {error}"

    def stop_job(old_arm):
        try:
            if old_arm is not None:
                old_arm.stop()
            return None, True, ""
        except Exception as error:
            # Keep it so that the next stop tries to disable the motors again.
            return old_arm, False, f"{type(error).__name__}: {error}"

    def launch(operation: Operation):
        nonlocal running, align_state, status
        running = operation
        if not operation.started_at_s:  # A reserved stop counts from then.
            operation.started_at_s = time.monotonic()
        # Nothing reads the old session while the worker replaces or stops
        # it.
        align_state = None
        status = ArmStatus.STOPPED
        job = start_job if operation.kind == "start" else stop_job
        operation.future = executor.submit(job, arm)
        send_phase(operation, Phase.REQUESTED, published_status())

    def finish(operation: Operation):
        """Apply a finished operation's result and report it."""
        nonlocal running, reserved_stop, arm, start_epoch, align_state, status
        nonlocal sent_command, accept_after_ns
        arm, succeeded, reason = operation.future.result()
        running = None
        if operation.kind == "start" and succeeded:
            start_epoch += 1
            sent_command = None
            if reserved_stop is None:
                align_state = (
                    AlignState(step_limit=args.align_delta_limit)
                    if args.align
                    else None
                )
                status = ArmStatus.STARTED
        accept_after_ns = now_ns()
        stop = reserved_stop
        reserved_stop = None
        send_phase(
            operation,
            Phase.COMPLETED,
            # Neither `started` nor alignment: the reserved stop runs next.
            ArmStatus.STOPPING if stop is not None else published_status(),
            result="succeeded" if succeeded else "failed",
            reason=reason,
            duration_ms=round((time.monotonic() - operation.started_at_s) * 1000),
            dropped_inputs=operation.dropped_inputs,
            max_loop_gap_ms=round(operation.max_loop_gap_s * 1000, 1),
        )
        if stop is not None:
            # Run the reserved stop before anything else reaches the arm.
            launch(stop)

    def handle_command(event):
        nonlocal reserved_stop
        command = event["value"][0].as_py()
        if command not in ("start", "stop"):
            return
        operation = new_operation(command, event["metadata"])
        if command == "start":
            if running is not None or reserved_stop is not None:
                if reserved_stop is not None:
                    reason = "a stop is reserved"
                elif running.kind == "start":
                    reason = "a start is in progress"
                else:
                    reason = "a stop is in progress"
                send_phase(operation, Phase.REJECTED, published_status(), reason=reason)
                return
            launch(operation)
        else:
            pending = reserved_stop
            if pending is None and running is not None and running.kind == "stop":
                pending = running
            if pending is not None:
                send_phase(
                    operation,
                    Phase.MERGED,
                    published_status(),
                    merged_into=pending.operation_id,
                )
                return
            if running is not None:
                # Starting: stop as soon as the start finishes.
                reserved_stop = operation
                operation.started_at_s = time.monotonic()
                send_phase(operation, Phase.RESERVED, published_status())
                return
            launch(operation)

    def drop_reason(event) -> str | None:
        if running is not None:
            running.dropped_inputs += 1
            return "during_operation"
        sent_ns = _timestamp_ns(event["metadata"].get("timestamp"))
        if sent_ns is None:
            return None
        if accept_after_ns is not None and sent_ns < accept_after_ns:
            return "before_completion"
        if max_input_age_ns > 0 and now_ns() - sent_ns > max_input_age_ns:
            return "too_old"
        return None

    def log_drops(force=False):
        nonlocal last_drop_log_s
        now_s = time.monotonic()
        if not force and now_s - last_drop_log_s < DROP_LOG_INTERVAL_S:
            return
        last_drop_log_s = now_s
        if any(dropped.values()):
            details = ", ".join(f"{k}={v}" for k, v in dropped.items() if v)
            print(f"{name}: dropped inputs: {details}", flush=True)
            for key in dropped:
                dropped[key] = 0

    send_status(status)
    if args.start_on_startup:
        launch(new_operation("start", {}))

    returned_s = time.monotonic()
    while True:
        called_s = time.monotonic()
        event = node.next(timeout=POLL_TIMEOUT_S)
        returned_s, previous_s = time.monotonic(), returned_s
        if running is not None:
            # How long the loop did not take events: the time it spent on
            # the previous event, and how much later than the timeout
            # next() returned. Waiting for an input does not count.
            gap_s = max(called_s - previous_s, returned_s - called_s - POLL_TIMEOUT_S)
            running.max_loop_gap_s = max(running.max_loop_gap_s, gap_s)
        if running is not None and running.future.done():
            finish(running)
        log_drops()
        if event is None:  # All inputs are closed.
            break
        if event["type"] != "INPUT":
            # ERROR is also how Dora reports that the timeout passed.
            continue

        event_id = event["id"]
        if event_id == "command":
            handle_command(event)
            continue
        if event_id in DRIVER_INPUTS:
            reason = drop_reason(event)
            if reason is not None:
                dropped[reason] += 1
                continue

        if event_id == "request_position":
            if status is ArmStatus.STOPPED:
                continue
            current_position = arm.fetch_position(
                refresh=args.refresh_every_request,
            )
            snapshot_timestamp = time.time_ns()
            metadata = output_metadata(event["metadata"])
            metadata["observation_timestamp"] = snapshot_timestamp
            node.send_output(
                "position",
                build_qpos_output(np.asarray(current_position, dtype=np.float32)),
                metadata,
            )
            send_commanded_position(metadata)
        elif event_id == "request_state":
            if status is ArmStatus.STOPPED:
                continue
            state = arm.fetch_state(refresh=args.refresh_every_request)
            health = arm.get_health()
            snapshot_timestamp = time.time_ns()
            metadata = output_metadata(event["metadata"])
            metadata["observation_timestamp"] = snapshot_timestamp
            node.send_output("state", build_state_output(state, health), metadata)
            send_commanded_position(metadata)
        elif event_id == "move_position":
            if status is ArmStatus.STOPPED:
                continue
            if not command_epoch_matches(event["metadata"], start_epoch):
                print(
                    "Ignoring move_position with malformed or stale "
                    f"start_epoch: {event['metadata'].get('start_epoch')!r} "
                    f"(current={start_epoch})",
                    flush=True,
                )
                continue
            new_position = extract_position(event["value"])

            dispatch_timestamp = arm.last_command_dispatch_timestamp_ns
            if status is ready_status:
                arm.send_position(new_position)
            elif status is ArmStatus.STARTED:
                is_aligned = _align(
                    arm,
                    align_state,
                    new_position,
                    name,
                    align_threshold,
                    trigger=args.align_trigger,
                )
                if is_aligned:
                    status = ArmStatus.ALIGNED
                    send_status(ArmStatus.ALIGNED, event["metadata"])
            # The dispatch timestamp changes only when the driver sends a
            # target, including an intermediate alignment step.
            if arm.last_command_dispatch_timestamp_ns != dispatch_timestamp:
                command_metadata = dict(event["metadata"])
                command_metadata.pop("timestamp", None)
                sent_command = (
                    arm.last_command_dispatch_timestamp_ns,
                    command_metadata,
                )

    # The inputs are closed. Let the running operation and a reserved stop
    # finish before the final stop.
    while running is not None:
        running.future.result()
        finish(running)
    executor.shutdown(wait=True)
    log_drops(force=True)
    if arm is not None:
        if args.stop:
            arm.stop()
        else:
            arm.move_to_start_position()


def main():
    """Run the node."""
    args = parse_args()
    node = dora.Node()
    config = openarm_driver.Config(args.config)
    run(
        node,
        args,
        lambda name: openarm_driver.SingleArmDriver(
            name, config, can_interface=args.can_interface
        ),
    )


if __name__ == "__main__":
    main()
