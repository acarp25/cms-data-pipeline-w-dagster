import io
import zipfile
from types import SimpleNamespace

import pytest
import requests

CSV = "Contract ID,SSA Code,FIPS Code,Enrolled\nH0104,1000,1001,909\n"


@pytest.fixture
def cms_zip():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("folder/enrollment.csv", CSV)
    return buffer.getvalue()


@pytest.fixture
def fake_cms(monkeypatch, cms_zip):
    """Serve the zip only at the URLs passed in; everything else is a 404."""
    def serve(*available):
        def respond(url, **kwargs):
            if url in available:
                return SimpleNamespace(status_code=200, content=cms_zip)
            return SimpleNamespace(status_code=404, content=b"")

        monkeypatch.setattr(requests, "head", respond)
        monkeypatch.setattr(requests, "get", respond)

    return serve
