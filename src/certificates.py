import ssl

import certifi


def https_context() -> ssl.SSLContext:
    """Verifying HTTPS context that also works on macOS Pythons with no CA list."""
    context = ssl.create_default_context()
    context.load_verify_locations(cafile=certifi.where())
    return context
