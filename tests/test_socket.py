# tests/test_socket.py

import pytest


@pytest.mark.skip(reason="Socket.IO client tests require running the ASGI server (uvicorn) on a real port.")
def test_socketio_connect_smoke():
    # Kept as a documented placeholder so the suite stays runnable in CI/offline.
    assert True

