#!/usr/bin/env python3
"""Compatibility entry for historical imports and direct worker invocation."""
import sys
from pathlib import Path

if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import event_scan_runtime as _runtime

if __name__ == "__main__":
    raise SystemExit(_runtime.main())

from event_worker_legacy import EXPORTS
for _name, _value in EXPORTS.items():
    setattr(_runtime, _name, _value)
sys.modules[__name__] = _runtime
