"""Named crash points, used only by tests and fault injection.

Set DJS_CRASH_POINT=<name> and the process kills itself there with SIGKILL, which
skips all cleanup, just like a real crash.
"""

import os
import signal

_POINT = os.environ.get("DJS_CRASH_POINT")


def crash_point(name: str) -> None:
    if _POINT == name:
        os.kill(os.getpid(), signal.SIGKILL)
