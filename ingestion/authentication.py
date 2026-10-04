import hashlib
import hmac
import time

from django.conf import settings


class IntegrationAuthenticationError(Exception):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def verify_gui_request(request):
    """Verify a short-lived HMAC request from the GUI service."""
    secret = settings.GUI_IMPORT_HMAC_SECRET
    if not secret:
        raise IntegrationAuthenticationError('integration_not_configured')

    timestamp = request.headers.get('X-DataHub-Timestamp', '')
    signature = request.headers.get('X-DataHub-Signature', '')
    try:
        request_time = int(timestamp)
    except (TypeError, ValueError) as exc:
        raise IntegrationAuthenticationError('invalid_signature') from exc
    if abs(int(time.time()) - request_time) > 300:
        raise IntegrationAuthenticationError('expired_signature')

    expected = hmac.new(
        secret.encode('utf-8'),
        timestamp.encode('ascii') + b'.' + request.body,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(signature, expected):
        raise IntegrationAuthenticationError('invalid_signature')
