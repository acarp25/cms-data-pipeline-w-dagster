import io
import zipfile

import pytest

CSV = "Contract ID,SSA Code,FIPS Code,Enrolled\nH0104,1000,1001,909\n"


@pytest.fixture
def cms_zip():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("folder/enrollment.csv", CSV)
    return buffer.getvalue()
