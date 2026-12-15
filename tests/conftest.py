import io
import zipfile
from types import SimpleNamespace

import pytest
import requests

CSV = "Contract ID,SSA Code,FIPS Code,Enrolled\nH0104,1000,1001,909\n"


def make_zip(csv):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("folder/enrollment.csv", csv)
    return buffer.getvalue()


@pytest.fixture
def fake_cms(monkeypatch):
    """Serve the zip only at the URLs passed in; everything else is a 404."""
    def serve(*available, csv=CSV):
        content = make_zip(csv)

        def respond(url, **kwargs):
            if url in available:
                return SimpleNamespace(status_code=200, content=content)
            return SimpleNamespace(status_code=404, content=b"")

        monkeypatch.setattr(requests, "head", respond)
        monkeypatch.setattr(requests, "get", respond)

    return serve
