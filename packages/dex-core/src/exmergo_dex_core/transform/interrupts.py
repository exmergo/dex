"""Holding off a second interrupt while a failed write is taken back (#1823).

``transform init``'s two writers remove what they made when a write fails or
is interrupted. A second Ctrl-C during that rollback used to stop it where it
stood, leaving the entries later in the list behind and raising the second
interrupt instead of the first. :func:`run_rollback_steps` runs each rollback
step to completion: in the main thread a ``SIGINT`` handler notes the
interrupt for the rollback's duration instead of raising, and a
``KeyboardInterrupt`` a step raises anyway is noted and the step retried
once, so the entries after it are still taken back. Off the main thread
there is no handler to install (a Python ``SIGINT`` handler runs only there),
and the rollback runs as it did, with the retry alone holding off an
interrupt raised as an exception.

The caller raises the error that started the rollback, with
:func:`note_second_interrupt` on it where this returns true.
"""

from __future__ import annotations

import contextlib
import signal
import threading
from collections.abc import Callable, Iterable, Iterator

_SECOND_INTERRUPT_NOTE = (
    "a second interrupt arrived while this write was being taken back; "
    "the rollback finished first, so nothing of it was kept"
)


def note_second_interrupt(exc: BaseException) -> None:
    """Say on ``exc``, the error a rollback is raising, that another
    interrupt arrived while the rollback ran and was held off."""

    exc.add_note(_SECOND_INTERRUPT_NOTE)


def run_rollback_steps(steps: Iterable[Callable[[], None]]) -> bool:
    """Run each rollback step, newest first as the caller ordered them, and
    return whether another interrupt arrived while they ran.

    A step that raises ``KeyboardInterrupt`` is retried once: the interrupt
    can land after the step partly ran, and every step here is safe to run
    again over what it already took back. A step interrupted twice is left
    as it stands and the steps after it still run, so one entry cannot keep
    the rest of the rollback from happening.
    """

    arrived = False
    with _held_interrupt() as held:
        for step in steps:
            for _attempt in range(2):
                try:
                    step()
                except KeyboardInterrupt:
                    arrived = True
                    continue
                break
    return arrived or held[0]


@contextlib.contextmanager
def _held_interrupt() -> Iterator[list[bool]]:
    """Note a ``SIGINT`` instead of raising it, for the block's duration.

    Yields a one-item list the handler sets where an interrupt arrived. The
    previous handler is restored on the way out, whatever it was; where
    ``SIGINT`` is ignored it stays ignored, since the rollback is already
    safe from it and the person's setting is not this module's to change. A
    handler Python did not install reads back as ``None`` and cannot be
    restored by name, so it is left alone the same way.
    """

    held = [False]
    if threading.current_thread() is not threading.main_thread():
        yield held
        return
    previous = signal.getsignal(signal.SIGINT)
    if previous is signal.SIG_IGN or previous is None:
        yield held
        return

    def note(signum: int, frame: object) -> None:
        held[0] = True

    try:
        signal.signal(signal.SIGINT, note)
    except (OSError, ValueError):
        # No handler can be installed here (an embedded interpreter, say):
        # the rollback runs as it did before this module.
        yield held
        return
    try:
        yield held
    finally:
        signal.signal(signal.SIGINT, previous)
