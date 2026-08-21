from __future__ import annotations

import ipaddress
import re
import socket
from urllib.parse import urlsplit


ALLOWED_METHODS = {"POST", "PUT", "PATCH"}
HEADER_NAME_RE = re.compile(r"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
BLOCKED_HEADERS = {
    "connection",
    "content-length",
    "host",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "x-notification-id",
}


class ValidationError(ValueError):
    pass


def validate_method(method: object) -> str:
    if not isinstance(method, str):
        raise ValidationError("method must be a string")
    method = method.upper()
    if method not in ALLOWED_METHODS:
        raise ValidationError(f"method must be one of {sorted(ALLOWED_METHODS)}")
    return method


def validate_headers(value: object) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValidationError("headers must be an object")
    result: dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not isinstance(item, str):
            raise ValidationError("header names and values must be strings")
        name = key.strip()
        if not HEADER_NAME_RE.fullmatch(name):
            raise ValidationError("invalid header name")
        if "\r" in item or "\n" in item or "\0" in item:
            raise ValidationError("invalid header value")
        try:
            item.encode("latin-1")
        except UnicodeEncodeError as exc:
            raise ValidationError("header values must contain only ISO-8859-1 characters") from exc
        if name.lower() in BLOCKED_HEADERS:
            raise ValidationError(f"header {name!r} is managed by the service")
        result[name] = item
    return result


def validate_target(url: object, *, allow_http: bool, allow_private: bool) -> str:
    if not isinstance(url, str) or not url:
        raise ValidationError("url must be a non-empty string")
    if any(ord(character) < 32 or ord(character) == 127 for character in url):
        raise ValidationError("url must not contain control characters")
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError as exc:
        raise ValidationError("url is invalid") from exc
    allowed_schemes = {"https", "http"} if allow_http else {"https"}
    if parsed.scheme.lower() not in allowed_schemes:
        raise ValidationError("url must use HTTPS" if not allow_http else "url must use HTTP or HTTPS")
    if not parsed.hostname or parsed.username is not None or parsed.password is not None:
        raise ValidationError("url must have a host and must not contain credentials")
    if parsed.fragment:
        raise ValidationError("url must not contain a fragment")
    if port is not None and not (1 <= port <= 65535):
        raise ValidationError("url port is invalid")
    if allow_private:
        return url
    try:
        addresses = socket.getaddrinfo(parsed.hostname, port or (443 if parsed.scheme == "https" else 80))
    except socket.gaierror as exc:
        raise ValidationError("url host cannot be resolved") from exc
    if not addresses:
        raise ValidationError("url host cannot be resolved")
    for address in addresses:
        ip = ipaddress.ip_address(address[4][0])
        if not ip.is_global:
            raise ValidationError("url resolves to a private or reserved address")
    return url
