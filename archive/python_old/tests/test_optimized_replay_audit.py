import subprocess
import sys


def test_optimized_python_still_validates_persisted_deadlines():
    result = subprocess.run([sys.executable, "-O", "-c", '''
from solaris_agent.core import _validate
from solaris_agent.errors import ServiceError
records = {
    "init": {"kind": "generation", "sessionId": "00000000-0000-0000-0000-000000000001",
             "owner": {"namespace": "test", "id": "owner", "scope": "test"}},
    "input:q": {"requestId": "q", "acceptedAt": 2, "deadlineAt": 1},
}
try:
    _validate(records)
except ServiceError as error:
    if error.code != "corrupt-session":
        raise RuntimeError(error.code)
else:
    raise RuntimeError("optimized replay accepted a deadline preceding admission")
'''], capture_output=True, text=True, timeout=5)
    assert result.returncode == 0, result.stderr
