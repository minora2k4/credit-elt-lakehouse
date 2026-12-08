"""Sự kiện thay đổi của B3: định dạng message Kafka ``{op, event_ts, key, data}``, đọc và kiểm tra từng message, kiểm tra khoá tham chiếu."""

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

OP_CREATE: str = "c"
OP_UPDATE: str = "u"
# Giao dịch đã ghi nhận không sửa, không xoá: điều chỉnh bằng giao dịch hoàn tiền (số tiền âm)
ALLOWED_OPS: dict[str, tuple[str, ...]] = {"users": (OP_CREATE, OP_UPDATE), "cards": (OP_CREATE, OP_UPDATE), "transactions": (OP_CREATE,)}
# users.json không có trường ID: khoá là ``user`` = vị trí; thẻ và giao dịch lấy khoá từ chính các cột của bản ghi
KEY_FIELDS: dict[str, list[str]] = {"users": ["user"], "cards": ["User", "CARD INDEX"], "transactions": ["User", "Card"]}
KEY_SEPARATOR: str = "|"
ENVELOPE_FIELDS: set[str] = {"op", "event_ts", "key", "data"}
PARENT_MISSING: str = "bản ghi cha"  # đầu lý do khi thẻ chưa có user, giao dịch chưa có thẻ (có thể bản ghi cha chỉ đến chậm)


class EventError(Exception):
    """Message không đúng định dạng: không nạp, chuyển sang dead letter kèm lý do."""


@dataclass
class Event:
    """Một sự kiện đã đọc được từ Kafka."""

    topic: str
    partition: int
    offset: int
    op: str
    event_ts: datetime
    key: dict[str, str]
    data: dict[str, str | None]


def message_key(source: str, key: dict[str, object]) -> str:
    """Khoá Kafka của bản ghi: các giá trị khoá nối bằng ``|``. Cùng khoá thì cùng partition, nên Kafka giữ đúng thứ tự thay đổi của bản ghi.

    Args:
        source: ``users``, ``cards`` hoặc ``transactions``.
        key: Trường khoá → giá trị.

    Returns:
        Khoá dạng chuỗi.
    """
    values = []
    for field in KEY_FIELDS[source]:
        values.append(str(key[field]))
    return KEY_SEPARATOR.join(values)


def build_message(source: str, op: str, key: dict[str, object], data: dict[str, str | None], event_ts: datetime) -> tuple[str, str]:
    """Tạo (khoá, nội dung JSON) của một sự kiện.

    Args:
        source: ``users``, ``cards`` hoặc ``transactions``.
        op: ``c`` (thêm) hoặc ``u`` (sửa).
        key: Trường khoá → giá trị.
        data: Bản ghi đầy đủ sau thay đổi, đúng tên trường và định dạng của file nguồn.
        event_ts: Thời điểm phát sinh, có múi giờ.

    Returns:
        (khoá Kafka, nội dung JSON).
    """
    body = {"op": op, "event_ts": event_ts.isoformat(), "key": {field: str(key[field]) for field in KEY_FIELDS[source]}, "data": data}
    return message_key(source, key), json.dumps(body, ensure_ascii=False)


def parse_event(source: str, topic: str, partition: int, offset: int, raw_key: bytes | None, raw_value: bytes | None) -> Event:
    """Đọc và kiểm tra vỏ của một message: JSON hợp lệ, đủ trường, ``op`` được phép, thời điểm có múi giờ, khoá là số nguyên không âm và khớp bản ghi.

    Args:
        source: ``users``, ``cards`` hoặc ``transactions``.
        topic: Topic của message.
        partition: Partition của message.
        offset: Offset của message.
        raw_key: Khoá Kafka (bytes).
        raw_value: Nội dung (bytes).

    Returns:
        Sự kiện.

    Raises:
        EventError: Khi message sai định dạng (kèm lý do).
    """
    try:
        body = json.loads(raw_value or b"")
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise EventError(f"không phải JSON: {error}") from error
    if not isinstance(body, dict) or set(body) != ENVELOPE_FIELDS:
        raise EventError(f"cần đúng các trường {sorted(ENVELOPE_FIELDS)}")

    op = body["op"]
    if op not in ALLOWED_OPS[source]:
        raise EventError(f"op {op!r} không được phép với {source} (cho phép {list(ALLOWED_OPS[source])})")
    try:
        event_ts = datetime.fromisoformat(str(body["event_ts"]))
    except ValueError as error:
        raise EventError(f"event_ts không đúng ISO 8601: {body['event_ts']!r}") from error
    if event_ts.tzinfo is None:
        raise EventError("event_ts thiếu múi giờ")

    key, data = body["key"], body["data"]
    if not isinstance(key, dict) or set(key) != set(KEY_FIELDS[source]):
        raise EventError(f"key cần đúng các trường {KEY_FIELDS[source]}")
    key = {field: str(value) for field, value in key.items()}
    for field, value in key.items():
        if not value.isdigit():
            raise EventError(f"key {field}={value!r} không phải số nguyên không âm")
    if not isinstance(data, dict):
        raise EventError("data phải là object JSON")
    for field, value in data.items():
        if value is not None and not isinstance(value, str):
            raise EventError(f"data.{field} phải là chuỗi như file nguồn")
    for field in KEY_FIELDS[source]:
        if field in data and data[field] != key[field]:
            raise EventError(f"data.{field}={data[field]!r} khác key {key[field]!r}")
    if raw_key is None or raw_key.decode(errors="replace") != message_key(source, key):
        raise EventError(f"khoá Kafka {raw_key!r} khác key trong message")
    return Event(topic, partition, offset, op, event_ts, key, data)


def reference_problems(
    events: list[Event],
    key_of: Callable[[Event], tuple],
    existing: set[tuple],
    unique: bool,
    parent_of: Callable[[Event], tuple] | None = None,
    parents: set[tuple] | None = None,
    allowed: Callable[[Event], str | None] | None = None,
) -> list[str | None]:
    """Kiểm tra khoá của từng sự kiện theo thứ tự đọc: thêm bản ghi đã có, sửa bản ghi chưa có, bản ghi cha không tồn tại.

    Args:
        events: Sự kiện hợp lệ về định dạng, theo thứ tự đọc.
        key_of: Lấy khoá bản ghi của sự kiện.
        existing: Khoá đã có (bronze gốc ∪ bảng thay đổi).
        unique: Khoá có phải duy nhất không (user, thẻ: có; giao dịch: không, nhiều giao dịch cùng thẻ).
        parent_of: Lấy khoá bản ghi cha (thẻ → user, giao dịch → thẻ).
        parents: Khoá bản ghi cha đã có.
        allowed: Kiểm tra thêm, trả về lý do nếu không đạt.

    Returns:
        Mỗi sự kiện một phần tử: None nếu đạt, hoặc lý do bị loại.
    """
    known = set(existing)
    problems = []
    for event in events:
        key = key_of(event)
        problem = None
        if parent_of is not None and parent_of(event) not in parents:
            problem = f"{PARENT_MISSING} {parent_of(event)} không tồn tại"
        elif allowed is not None:
            problem = allowed(event)
        if problem is None and unique:
            if event.op == OP_CREATE and key in known:
                problem = f"thêm bản ghi đã có {key}"
            elif event.op == OP_UPDATE and key not in known:
                problem = f"sửa bản ghi chưa có {key}"
        if problem is None:
            known.add(key)
        problems.append(problem)
    return problems
