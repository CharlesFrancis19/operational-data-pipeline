import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

# Point Spark at the project-local JRE if one is present.
_jre = PROJECT_ROOT / ".jre"
if _jre.exists():
    os.environ.setdefault("JAVA_HOME", str(_jre))
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
