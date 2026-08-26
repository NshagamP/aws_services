"""Ensures the project root is importable as `src.*` no matter where pytest/python is invoked from."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
