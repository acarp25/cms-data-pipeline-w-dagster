import io
import sys
import zipfile
from pathlib import Path

import pytest

# pytest imports pdb, which caches the stdlib `code` module under our package name
sys.path.insert(0, str(Path(__file__).parent.parent))
sys.modules.pop("code", None)

CSV = "Contract ID,SSA Code,FIPS Code,Enrolled\nH0104,1000,1001,909\n"


@pytest.fixture
def cms_zip():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("folder/enrollment.csv", CSV)
    return buffer.getvalue()
