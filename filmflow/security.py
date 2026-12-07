"""封管凭据与移交回执的轻量签名（模拟学校内部共用密钥的封条体系）。

凭据形如 ``SF1.<base64url(管号|序号|封管时刻)>.<HMAC-SHA256 前20位>``，
目标台可用同一共享密钥验真；回执号由 handoff_id 确定性派生，
因此「回执重送」必然保留原结果。
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
from typing import Any, Optional

CRED_PREFIX = "SF1"


def _b64encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def sign_seal(tube_id: str, seq: int, issued_at: int, secret: str) -> str:
    body = f"{tube_id}|{seq}|{issued_at}".encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()[:20]
    return f"{CRED_PREFIX}.{_b64encode(body)}.{sig}"


def verify_seal(credential: str, secret: str) -> Optional[dict[str, Any]]:
    try:
        prefix, payload_b64, sig = credential.split(".")
        if prefix != CRED_PREFIX:
            return None
        body = _b64decode(payload_b64)
        tube_id, seq_s, issued_s = body.decode("utf-8").split("|")
        expected = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()[:20]
        if not hmac.compare_digest(sig, expected):
            return None
        return {"tube_id": tube_id, "seq": int(seq_s), "issued_at": int(issued_s)}
    except Exception:
        return None


def receipt_id_for(handoff_id: str) -> str:
    return f"RCPT-{handoff_id}"


def receipt_token_for(handoff_id: str, secret: str) -> str:
    msg = f"receipt:{handoff_id}".encode("utf-8")
    return hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()[:24]


def make_receipt(handoff_id: str, secret: str) -> dict[str, str]:
    return {
        "receipt_id": receipt_id_for(handoff_id),
        "receipt_token": receipt_token_for(handoff_id, secret),
    }


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
