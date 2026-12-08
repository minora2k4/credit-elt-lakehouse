"""Producer giả lập core banking (B3): bắn sự kiện thêm / sửa user, thẻ và thêm giao dịch vào Kafka để demo dữ liệu sống.

Bản ghi hiện tại của user, thẻ lấy từ file nguồn trong ``data/`` rồi áp các sự kiện đã có trên topic, nên sự kiện sửa luôn mang bản ghi đầy đủ mới nhất.
Chạy trong container scheduler: ``python -m src.stream.produce <lệnh> [tham số]``; ``python -m src.stream.produce -h`` để xem các lệnh.
"""

import argparse
import csv
import json
import random
import time
from datetime import date, datetime, timezone
from decimal import Decimal

import duckdb
from airflow.sdk import Variable

from src.elt.load.config import STREAM, source_path
from src.stream import broker
from src.stream.events import KEY_FIELDS, OP_CREATE, OP_UPDATE, build_message, parse_event

WAREHOUSE_RETRIES: int = 30
HISTORY_TIMEOUT_SECONDS: float = 2.0
HISTORY_MAX_MESSAGES: int = 1_000_000
CHANNELS: dict[str, str] = {"Swipe": "Swipe Transaction", "Chip": "Chip Transaction", "Online": "Online Transaction"}
ERROR_TYPES: list[str] = ["Insufficient Balance", "Bad PIN", "Technical Glitch", "Bad Card Number", "Bad CVV", "Bad Expiration", "Bad Zipcode"]
BRANDS: list[str] = ["Visa", "Mastercard", "Amex", "Discover"]
CARD_TYPES: list[str] = ["Credit", "Debit", "Debit (Prepaid)"]
BRAND_PREFIX: dict[str, str] = {"Visa": "4", "Mastercard": "5", "Amex": "37", "Discover": "6011"}
FIRST_NAMES: list[str] = ["Linh", "Minh", "An", "Bao", "Chi", "Duc", "Ha", "Khanh", "Lan", "Nam", "Phuong", "Quang", "Thao", "Tuan", "Vy"]
LAST_NAMES: list[str] = ["Nguyen", "Tran", "Le", "Pham", "Hoang", "Vo", "Dang", "Bui", "Do", "Ngo"]
STREETS: list[str] = ["Oak Street", "Maple Avenue", "Pine Road", "Cedar Lane", "Elm Drive", "Lake View", "Hill Street"]
CITIES: dict[str, tuple[str, str, str, str]] = {  # bang → (thành phố, zip, vĩ độ, kinh độ)
    "CA": ("Los Angeles", "90012", "34.05", "-118.24"),
    "NY": ("New York", "10001", "40.75", "-73.99"),
    "TX": ("Houston", "77002", "29.76", "-95.37"),
    "FL": ("Miami", "33130", "25.77", "-80.20"),
    "WA": ("Seattle", "98101", "47.61", "-122.33"),
    "IL": ("Chicago", "60601", "41.88", "-87.62"),
}
REFERENCE_YEAR: int = 2020  # dữ liệu nguồn tính tuổi theo năm 2020 (rule SU1)


# ---------- Trạng thái hiện tại: file nguồn + sự kiện đã có trên topic ----------

def read_history(source: str) -> dict[str, dict]:
    """Bản ghi mới nhất theo khoá trên topic của nguồn (đọc từ đầu topic bằng group riêng, không ảnh hưởng offset của cc_stream).

    Args:
        source: ``users`` hoặc ``cards``.

    Returns:
        Khoá Kafka → bản ghi ``data`` mới nhất.
    """
    consumer = broker.create_consumer(group_id=f"produce-history-{time.time_ns()}")
    try:
        messages, _ = broker.read_batch(consumer, STREAM["topics"][source], HISTORY_MAX_MESSAGES, HISTORY_TIMEOUT_SECONDS, from_beginning=True)
    finally:
        consumer.close()
    latest = {}
    for message in sorted(messages, key=lambda item: (item.partition, item.offset)):
        try:
            event = parse_event(source, message.topic, message.partition, message.offset, message.key, message.value)
        except Exception:  # message lỗi đã sang dead letter, bỏ qua
            continue
        latest[message.key.decode()] = event.data
    return latest


def current_users() -> dict[int, dict]:
    """User hiện có: users.json (khoá = vị trí) áp thêm sự kiện trên topic cc.users.

    Returns:
        user_id → bản ghi đầy đủ.
    """
    with source_path("users").open(encoding="utf-8") as file:
        users = dict(enumerate(json.load(file)))
    for key, data in read_history("users").items():
        users[int(key)] = data
    return users


def current_cards() -> dict[tuple[int, int], dict]:
    """Thẻ hiện có: cards.csv áp thêm sự kiện trên topic cc.cards.

    Returns:
        (user, card_index) → bản ghi đầy đủ.
    """
    cards = {}
    with source_path("cards").open(newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            cards[(int(row["User"]), int(row["CARD INDEX"]))] = row
    for key, data in read_history("cards").items():
        user_id, card_index = key.split("|")
        cards[(int(user_id), int(card_index))] = data
    return cards


def last_data_date() -> date:
    """Ngày dữ liệu cuối trong gold, để giao dịch mới nối tiếp dữ liệu lịch sử (thử lại khi dbt đang ghi warehouse).

    Returns:
        Ngày cuối có giao dịch.

    Raises:
        RuntimeError: Khi không đọc được warehouse.
    """
    for _ in range(WAREHOUSE_RETRIES):
        try:
            connection = duckdb.connect(Variable.get("warehouse_path"), read_only=True)
        except duckdb.IOException:
            time.sleep(2)  # dbt đang ghi
            continue
        try:
            return connection.sql("SELECT max(txn_date) FROM gold.agg_txn_daily").fetchone()[0]
        finally:
            connection.close()
    raise RuntimeError("Warehouse đang bận, chạy lại hoặc truyền --date YYYY-MM-DD")


# ---------- Gửi sự kiện ----------

def send(source: str, events: list[tuple[str, dict, dict]]) -> None:
    """Gửi các sự kiện (op, khoá, bản ghi) của một nguồn và in tóm tắt.

    Args:
        source: ``users``, ``cards`` hoặc ``transactions``.
        events: Danh sách (op, khoá, bản ghi đầy đủ).
    """
    now = datetime.now(timezone.utc)
    messages = []
    for op, key, data in events:
        messages.append(build_message(source, op, key, data, now))
    broker.ensure_topics()
    broker.send_all(broker.create_producer(), STREAM["topics"][source], messages)
    for op, key, _ in events[:5]:
        print(f"  → {STREAM['topics'][source]} op={op} key={'|'.join(str(key[field]) for field in KEY_FIELDS[source])}")
    if len(events) > 5:
        print(f"  … và {len(events) - 5} sự kiện khác")


def money(amount: float | Decimal | int, decimals: bool = False) -> str:
    """Định dạng tiền như file nguồn: ``$59696`` (users, cards) hoặc ``$134.09`` (giao dịch).

    Args:
        amount: Số tiền.
        decimals: Có 2 chữ số thập phân không.

    Returns:
        Chuỗi tiền.
    """
    return f"${Decimal(str(amount)):.2f}" if decimals else f"${int(round(float(amount)))}"


def new_user_record(args: argparse.Namespace) -> dict:
    """Bản ghi user mới đủ trường như users.json: giá trị chỉ định qua tham số, còn lại ngẫu nhiên.

    Args:
        args: Tham số dòng lệnh của ``new-user``.

    Returns:
        Bản ghi user.
    """
    age = args.age or random.randint(22, 70)
    state = args.state or random.choice(list(CITIES))
    city, zipcode, latitude, longitude = CITIES.get(state, CITIES["CA"])
    income = args.income or random.randint(25, 150) * 1000
    return {
        "Person": f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}",
        "Current Age": str(age),
        "Retirement Age": str(random.randint(62, 70)),
        "Birth Year": str(REFERENCE_YEAR - age),
        "Birth Month": str(random.randint(1, 12)),
        "Gender": args.gender or random.choice(["Female", "Male"]),
        "Address": f"{random.randint(10, 9999)} {random.choice(STREETS)}",
        "City": args.city or city,
        "State": state,
        "Zipcode": args.zipcode or zipcode,
        "Latitude": latitude,
        "Longitude": longitude,
        "Per Capita Income - Zipcode": money(income * 0.5),
        "Yearly Income - Person": money(income),
        "Total Debt": money(args.debt if args.debt is not None else income * random.uniform(0.2, 1.5)),
        "FICO Score": str(args.fico or random.randint(600, 820)),
        "Num Credit Cards": "0",
    }


def cmd_new_user(args: argparse.Namespace) -> int:
    """Thêm user mới với ``user`` nối tiếp user lớn nhất hiện có.

    Args:
        args: Tham số dòng lệnh của ``new-user``.

    Returns:
        user_id của user mới.
    """
    users = current_users()
    user_id = max(users) + 1
    record = new_user_record(args)
    send("users", [(OP_CREATE, {"user": user_id}, record)])
    print(f"Đã thêm user {user_id}: thu nhập {record['Yearly Income - Person']}, FICO {record['FICO Score']}, bang {record['State']}")
    return user_id


def cmd_update_user(args: argparse.Namespace) -> None:
    """Sửa các trường được chỉ định của một user; gửi bản ghi đầy đủ sau khi sửa.

    Args:
        args: Tham số dòng lệnh của ``update-user``.
    """
    users = current_users()
    if args.user not in users:
        raise SystemExit(f"Không có user {args.user}")
    record = dict(users[args.user])
    changes = {
        "Yearly Income - Person": money(args.income) if args.income is not None else None,
        "Total Debt": money(args.debt) if args.debt is not None else None,
        "FICO Score": str(args.fico) if args.fico is not None else None,
        "Address": args.address, "City": args.city, "State": args.state, "Zipcode": args.zipcode,
        "Num Credit Cards": str(args.num_cards) if args.num_cards is not None else None,
    }
    applied = {name: value for name, value in changes.items() if value is not None}
    if not applied:
        raise SystemExit("Cần ít nhất một trường cần sửa (--income, --debt, --fico, --address, --city, --state, --zipcode, --num-cards)")
    for name, value in applied.items():
        print(f"  user {args.user}.{name}: {record.get(name)} → {value}")
        record[name] = value
    send("users", [(OP_UPDATE, {"user": args.user}, record)])


def pan_for(brand: str) -> str:
    """Số thẻ giả: đúng độ dài theo hãng (Amex 15 số, còn lại 16 số).

    Args:
        brand: Hãng thẻ.

    Returns:
        PAN toàn số.
    """
    prefix = BRAND_PREFIX[brand]
    length = 15 if brand == "Amex" else 16
    return prefix + "".join(random.choice("0123456789") for _ in range(length - len(prefix)))


def cmd_new_card(args: argparse.Namespace) -> tuple[int, int]:
    """Thêm thẻ mới cho user (CARD INDEX nối tiếp), rồi sửa ``Num Credit Cards`` của user như core banking.

    Args:
        args: Tham số dòng lệnh của ``new-card``.

    Returns:
        (user, card_index) của thẻ mới.
    """
    users = current_users()
    if args.user not in users:
        raise SystemExit(f"Không có user {args.user}")
    cards = current_cards()
    card_index = max([index for (owner, index) in cards if owner == args.user], default=-1) + 1
    brand = args.brand or random.choice(BRANDS)
    opened = date(REFERENCE_YEAR - random.randint(1, 5), random.randint(1, 12), 1)  # mở trước ngày dữ liệu cuối, để giao dịch nằm trong hạn thẻ (ST3)
    record = {
        "User": str(args.user), "CARD INDEX": str(card_index), "Card Brand": brand, "Card Type": args.type or random.choice(CARD_TYPES),
        "Card Number": pan_for(brand), "Expires": f"{opened.month:02d}/{opened.year + 6}", "CVV": f"{random.randint(0, 999):03d}",
        "Has Chip": args.chip or "YES", "Cards Issued": "1", "Credit Limit": money(args.limit or random.randint(5, 30) * 1000),
        "Acct Open Date": f"{opened.month:02d}/{opened.year}", "Year PIN last Changed": str(opened.year), "Card on Dark Web": "No",
    }
    send("cards", [(OP_CREATE, {"User": args.user, "CARD INDEX": card_index}, record)])
    # core banking cập nhật luôn số thẻ của chủ thẻ
    owner = dict(users[args.user])
    owner["Num Credit Cards"] = str(int(owner["Num Credit Cards"]) + 1)
    send("users", [(OP_UPDATE, {"user": args.user}, owner)])
    print(f"Đã thêm thẻ {args.user}-{card_index}: {brand} {record['Card Type']}, hạn mức {record['Credit Limit']}")
    return args.user, card_index


def cmd_update_card(args: argparse.Namespace) -> None:
    """Sửa các trường được chỉ định của một thẻ; gửi bản ghi đầy đủ sau khi sửa (gồm PAN, CVV như nguồn).

    Args:
        args: Tham số dòng lệnh của ``update-card``.
    """
    cards = current_cards()
    key = (args.user, args.card)
    if key not in cards:
        raise SystemExit(f"Không có thẻ {args.user}-{args.card}")
    record = dict(cards[key])
    changes = {
        "Credit Limit": money(args.limit) if args.limit is not None else None,
        "Year PIN last Changed": str(args.pin_year) if args.pin_year is not None else None,
        "Card on Dark Web": args.dark_web, "Expires": args.expires, "Has Chip": args.chip,
    }
    applied = {name: value for name, value in changes.items() if value is not None}
    if not applied:
        raise SystemExit("Cần ít nhất một trường cần sửa (--limit, --pin-year, --dark-web, --expires, --chip)")
    for name, value in applied.items():
        print(f"  thẻ {args.user}-{args.card}.{name}: {record.get(name)} → {value}")
        record[name] = value
    send("cards", [(OP_UPDATE, {"User": args.user, "CARD INDEX": args.card}, record)])


def transaction_record(owner: dict, user_id: int, card_index: int, txn_date: date, args: argparse.Namespace) -> dict:
    """Bản ghi giao dịch đủ cột như file CSV; giao dịch tại chỗ lấy thành phố, bang, zip của chủ thẻ.

    Args:
        owner: Bản ghi của chủ thẻ.
        user_id: user của chủ thẻ.
        card_index: CARD INDEX của thẻ.
        txn_date: Ngày giao dịch.
        args: Tham số dòng lệnh của ``txn``.

    Returns:
        Bản ghi giao dịch.
    """
    channel = args.channel or random.choice(["Chip", "Chip", "Swipe", "Online"])
    online = channel == "Online"
    amount = args.amount if args.amount is not None else round(random.uniform(5, 300), 2)
    minute = random.randint(0, 24 * 60 - 1)
    return {
        "User": str(user_id), "Card": str(card_index), "Year": str(txn_date.year), "Month": str(txn_date.month), "Day": str(txn_date.day),
        "Time": args.time or f"{minute // 60:02d}:{minute % 60:02d}", "Amount": money(amount, decimals=True), "Use Chip": CHANNELS[channel],
        "Merchant Name": str(random.randint(-(2 ** 62), 2 ** 62)),
        "Merchant City": "ONLINE" if online else owner["City"],
        "Merchant State": "" if online else owner["State"],
        "Zip": "" if online else f"{owner['Zipcode']}.0",
        "MCC": str(args.mcc or random.choice([5411, 5812, 5541, 5310, 4829, 5912])),
        "Errors?": args.error or "",
        "Is Fraud?": "Yes" if args.fraud else "No",
    }


def cmd_txn(args: argparse.Namespace) -> None:
    """Thêm ``--count`` giao dịch cho một thẻ, mặc định vào ngày dữ liệu cuối để nối tiếp biểu đồ xu hướng.

    Args:
        args: Tham số dòng lệnh của ``txn``.
    """
    users = current_users()
    cards = current_cards()
    if (args.user, args.card) not in cards:
        raise SystemExit(f"Không có thẻ {args.user}-{args.card}")
    txn_date = date.fromisoformat(args.date) if args.date else last_data_date()
    events = []
    for _ in range(args.count):
        record = transaction_record(users[args.user], args.user, args.card, txn_date, args)
        events.append((OP_CREATE, {"User": args.user, "Card": args.card}, record))
    send("transactions", events)
    total = sum(Decimal(event[2]["Amount"][1:]) for event in events)
    print(f"Đã thêm {len(events)} giao dịch ngày {txn_date.isoformat()} cho thẻ {args.user}-{args.card}, tổng ${total:,.2f}")


def cmd_demo(args: argparse.Namespace) -> None:
    """Kịch bản demo: user mới có thẻ mới và giao dịch (kèm một giao dịch gian lận), user 0 tăng thu nhập, thẻ 0-0 tăng hạn mức.

    Args:
        args: Tham số dòng lệnh của ``demo``.
    """
    defaults = dict(age=None, gender=None, state="CA", city=None, zipcode=None, income=85000, debt=None, fico=760)
    user_id = cmd_new_user(argparse.Namespace(**defaults))
    _, card_index = cmd_new_card(argparse.Namespace(user=user_id, brand="Visa", type="Credit", chip="YES", limit=15000))
    txn_args = dict(amount=None, channel=None, time=None, mcc=None, error=None, fraud=False, date=args.date, count=args.count, user=user_id, card=card_index)
    cmd_txn(argparse.Namespace(**txn_args))
    cmd_txn(argparse.Namespace(**{**txn_args, "count": 1, "amount": 2500.00, "fraud": True, "channel": "Online", "mcc": 5732}))
    cmd_update_user(argparse.Namespace(user=0, income=120000, debt=None, fico=None, address=None, city=None, state=None, zipcode=None, num_cards=None))
    cmd_update_card(argparse.Namespace(user=0, card=0, limit=40000, pin_year=None, dark_web=None, expires=None, chip=None))


def cmd_bad(args: argparse.Namespace) -> None:
    """Hai message lỗi để thấy dead letter: giao dịch có số tiền sai định dạng (K1) và sửa một user không tồn tại (K2).

    Args:
        args: Tham số dòng lệnh của ``bad``.
    """
    users = current_users()
    txn_date = date.fromisoformat(args.date) if args.date else last_data_date()
    base = argparse.Namespace(amount=12.5, channel="Chip", time="10:00", mcc=5411, error=None, fraud=False)
    bad_amount = transaction_record(users[0], 0, 0, txn_date, base)
    bad_amount["Amount"] = "12.50 USD"
    send("transactions", [(OP_CREATE, {"User": 0, "Card": 0}, bad_amount)])
    missing_user = max(users) + 1000
    send("users", [(OP_UPDATE, {"user": missing_user}, dict(users[0]))])
    print(f"Đã gửi 2 message lỗi (tiền sai định dạng; sửa user {missing_user} chưa có): sẽ sang cc.dead_letter, không vào lake")


def mask(text: str) -> str:
    """Che số thẻ và CVV khi in message ra màn hình.

    Args:
        text: Nội dung message (JSON).

    Returns:
        Nội dung đã che.
    """
    try:
        body = json.loads(text)
    except json.JSONDecodeError:
        return text
    for holder in (body.get("data"), body):
        if isinstance(holder, dict):
            for field in ("Card Number", "CVV"):
                if holder.get(field):
                    holder[field] = "****"
    if isinstance(body.get("original_value"), str):
        body["original_value"] = mask(body["original_value"])
    return json.dumps(body, ensure_ascii=False)


def cmd_peek(args: argparse.Namespace) -> None:
    """In các message cuối của một topic (đọc bằng group riêng, không ảnh hưởng offset của cc_stream).

    Args:
        args: Tham số dòng lệnh của ``peek``.
    """
    consumer = broker.create_consumer(group_id=f"produce-peek-{time.time_ns()}")
    try:
        messages, _ = broker.read_batch(consumer, args.topic, HISTORY_MAX_MESSAGES, HISTORY_TIMEOUT_SECONDS, from_beginning=True)
    finally:
        consumer.close()
    print(f"{args.topic}: {len(messages)} message, {min(args.limit, len(messages))} message cuối:")
    for message in sorted(messages, key=lambda item: (item.partition, item.offset))[-args.limit:]:
        print(f"[p{message.partition} o{message.offset}] {mask((message.value or b'').decode(errors='replace'))}")


def build_parser() -> argparse.ArgumentParser:
    """Các lệnh của producer và tham số.

    Returns:
        Parser dòng lệnh.
    """
    parser = argparse.ArgumentParser(description="Bắn sự kiện thay đổi vào Kafka (giả lập core banking)")
    commands = parser.add_subparsers(dest="command", required=True)

    new_user = commands.add_parser("new-user", help="thêm user mới (thông tin ngẫu nhiên, có thể chỉ định)")
    new_user.add_argument("--age", type=int)
    new_user.add_argument("--gender", choices=["Female", "Male"])
    new_user.add_argument("--state", choices=list(CITIES))
    new_user.add_argument("--city")
    new_user.add_argument("--zipcode")
    new_user.add_argument("--income", type=int, help="thu nhập năm (USD)")
    new_user.add_argument("--debt", type=int, help="tổng nợ (USD)")
    new_user.add_argument("--fico", type=int, choices=range(300, 851), metavar="300-850")
    new_user.set_defaults(handler=cmd_new_user)

    update_user = commands.add_parser("update-user", help="sửa thông tin user")
    update_user.add_argument("--user", type=int, required=True)
    update_user.add_argument("--income", type=int)
    update_user.add_argument("--debt", type=int)
    update_user.add_argument("--fico", type=int, choices=range(300, 851), metavar="300-850")
    update_user.add_argument("--address")
    update_user.add_argument("--city")
    update_user.add_argument("--state")
    update_user.add_argument("--zipcode")
    update_user.add_argument("--num-cards", type=int)
    update_user.set_defaults(handler=cmd_update_user)

    new_card = commands.add_parser("new-card", help="thêm thẻ mới cho user (kèm cập nhật số thẻ của user)")
    new_card.add_argument("--user", type=int, required=True)
    new_card.add_argument("--brand", choices=BRANDS)
    new_card.add_argument("--type", choices=CARD_TYPES)
    new_card.add_argument("--chip", choices=["YES", "NO"])
    new_card.add_argument("--limit", type=int, help="hạn mức (USD)")
    new_card.set_defaults(handler=cmd_new_card)

    update_card = commands.add_parser("update-card", help="sửa thông tin thẻ")
    update_card.add_argument("--user", type=int, required=True)
    update_card.add_argument("--card", type=int, required=True)
    update_card.add_argument("--limit", type=int)
    update_card.add_argument("--pin-year", type=int)
    update_card.add_argument("--dark-web", choices=["Yes", "No"])
    update_card.add_argument("--expires", help="MM/YYYY")
    update_card.add_argument("--chip", choices=["YES", "NO"])
    update_card.set_defaults(handler=cmd_update_card)

    txn = commands.add_parser("txn", help="thêm giao dịch (mặc định vào ngày dữ liệu cuối)")
    txn.add_argument("--user", type=int, required=True)
    txn.add_argument("--card", type=int, required=True)
    txn.add_argument("--count", type=int, default=1)
    txn.add_argument("--amount", type=float, help="số tiền USD, âm là hoàn tiền; bỏ trống thì ngẫu nhiên")
    txn.add_argument("--channel", choices=list(CHANNELS))
    txn.add_argument("--mcc", type=int)
    txn.add_argument("--error", choices=ERROR_TYPES)
    txn.add_argument("--fraud", action="store_true")
    txn.add_argument("--date", help="YYYY-MM-DD")
    txn.add_argument("--time", help="HH:MM")
    txn.set_defaults(handler=cmd_txn)

    demo = commands.add_parser("demo", help="kịch bản demo: user mới + thẻ mới + giao dịch, sửa thu nhập user 0, hạn mức thẻ 0-0")
    demo.add_argument("--count", type=int, default=20)
    demo.add_argument("--date", help="YYYY-MM-DD")
    demo.set_defaults(handler=cmd_demo)

    bad = commands.add_parser("bad", help="gửi 2 message lỗi để thấy dead letter")
    bad.add_argument("--date", help="YYYY-MM-DD")
    bad.set_defaults(handler=cmd_bad)

    peek = commands.add_parser("peek", help="xem message cuối của một topic (che số thẻ, CVV)")
    peek.add_argument("--topic", default=STREAM["dead_letter_topic"])
    peek.add_argument("--limit", type=int, default=10)
    peek.set_defaults(handler=cmd_peek)
    return parser


def main() -> None:
    """Chạy từ dòng lệnh: ``python -m src.stream.produce <lệnh> [tham số]``."""
    args = build_parser().parse_args()
    args.handler(args)


if __name__ == "__main__":
    main()
