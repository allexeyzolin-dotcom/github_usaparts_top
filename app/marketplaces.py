"""Marketplace cabinet and durable Prom synchronization for the existing shop."""
import base64
import hashlib
import json
import os
import secrets
import threading
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from zoneinfo import ZoneInfo
from datetime import timezone

from cryptography.fernet import Fernet, InvalidToken
from flask import abort, flash, jsonify, redirect, render_template, request, session, url_for
from sqlalchemy import Boolean, Column, DateTime, ForeignKey, Integer, Numeric, String, Text, func, or_, text

from . import order_tracking
from .prom_api import PromClient, PromError, money, quantity, sku_key, utc_date
from .inventory_revision import number_key

SITE = None
MODELS = None
LOCK = threading.Lock()
SCHEDULER_STARTED = False
ACTIVE = {"pending": "new", "received": "processing", "paid": "processing", "delivered": "done"}


def dump(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def setting(db, name, default=""):
    row = db.query(SITE.ApiSetting).filter_by(setting_key="mp_" + name).one_or_none()
    return row.setting_value if row else default


def put(db, name, value):
    SITE.set_setting(db, "mp_" + name, str(value))


def cipher():
    secret = str(SITE.app.secret_key or "")
    if len(secret) < 20 or secret in {"dev-secret", "change-me-to-a-long-random-secret"}:
        # Older installations use the example session secret. Never derive a
        # token key from it: retain a random key on the persistent backup volume.
        path = SITE.BACKUP_DIR / ".marketplace-encryption.key"
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            if not path.exists():
                with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".mp-key-", delete=False) as handle:
                    temporary = handle.name
                    os.chmod(temporary, 0o600)
                    handle.write(Fernet.generate_key())
                    handle.flush()
                    os.fsync(handle.fileno())
                try:
                    try:
                        os.link(temporary, path)
                    except FileExistsError:
                        pass
                finally:
                    os.unlink(temporary)
            return Fernet(path.read_bytes().strip())
        except (OSError, ValueError):
            raise PromError("Недоступний постійний ключ шифрування маркетплейсів. Перевірте сховище резервних копій") from None
    key = hashlib.sha256(("marketplaces:v1:" + secret).encode()).digest()
    return Fernet(base64.urlsafe_b64encode(key))


def token(db):
    env = os.getenv("PROM_API_TOKEN", "").strip()
    if env:
        return env
    encrypted = setting(db, "prom_token")
    if not encrypted:
        return ""
    try:
        return cipher().decrypt(encrypted.encode()).decode()
    except (InvalidToken, UnicodeError):
        raise PromError("Токен не розшифровується. Збережіть його повторно після зміни ключа сервера") from None


def log(db, title, body="", *, level="info", order_id=None, event_key=None, notify=False):
    if event_key and db.query(MODELS.Event.id).filter_by(event_key=event_key).first():
        return
    db.add(MODELS.Event(title=title, body=body[:1800], level=level, order_id=order_id,
                        event_key=event_key or secrets.token_hex(20), notify=notify))


def available(part):
    return max(int(part.qty or 0), 0) if part and part.in_stock and not part.is_deleted else 0


def cross_skus(db, part_id):
    return {sku_key(code) for (code,) in db.query(SITE.RevisionCrossOffer.code).join(
        SITE.RevisionPublication, SITE.RevisionPublication.revision_id == SITE.RevisionCrossOffer.revision_id
    ).filter(SITE.RevisionPublication.part_id == part_id)}


def can_map_stock(db, part_id, remote_id, sku):
    linked = {sku_key(code) for (code,) in db.query(MODELS.Link.sku).filter(
        MODELS.Link.part_id == part_id, MODELS.Link.remote_id != remote_id)}
    if not linked:
        return True
    aliases = cross_skus(db, part_id)
    key = sku_key(sku)
    return key not in linked and (key in aliases or linked <= aliases)


def queue_product_change(db, part, *, before_qty, before_price=None, deleted=False, cross_prices=None):
    qty_changed = before_qty != available(part)
    price_changed = before_price is not None and money(before_price) != money(part.price_usd)
    if not (deleted or qty_changed or price_changed or (cross_prices and cross_prices[0] != cross_prices[1])):
        return
    links = db.query(MODELS.Link).filter_by(part_id=part.id).order_by(MODELS.Link.id).with_for_update().all()
    previous_cross, current_cross = cross_prices or ({}, {})
    for link in links:
        key = number_key(link.sku)
        cross = key in previous_cross or key in current_cross
        retired = not deleted and key in previous_cross and key not in current_cross
        removing = deleted or retired
        old_price = previous_cross.get(key) if cross else before_price
        new_price = current_cross.get(key) if cross else part.price_usd
        price_changed = not removing and old_price is not None and money(old_price) != money(new_price)
        if not (removing or qty_changed or price_changed):
            continue
        entry = db.get(MODELS.ProductChange, link.id)
        if entry is None:
            entry = MODELS.ProductChange(link_id=link.id, part_id=part.id, sku=link.sku)
            db.add(entry)
        entry.part_id = part.id
        entry.deleted = removing
        if (qty_changed or removing) and entry.previous_qty is None:
            entry.previous_qty = int(before_qty or 0)
        if removing:
            entry.previous_price = entry.previous_usd = entry.price_usd = entry.attempted_price = None
        elif price_changed:
            if entry.price_usd is None:
                entry.previous_price = link.price
                entry.previous_usd = money(old_price)
            entry.price_usd = money(new_price)
        if retired:
            link.part_id, link.stock_ready, link.synced_qty = None, False, None
            link.issue = "Крос-номер прибрано з картки"
        entry.attempts = 0
        entry.next_attempt_at = datetime.utcnow()


def queue_product_deletion(db, number, parts, templates):
    if not parts and not templates:
        return
    for part in parts:
        queue_product_change(db, part, before_qty=available(part), deleted=True)
    units = sum(available(part) for part in parts) + sum(SITE.template_unassigned_qty(row) for row in templates)
    title = next((part.name for part in parts if not part.is_deleted and part.name), "")
    if not title and templates:
        title = templates[0].name
    SITE.queue_telegram_message(db, "\n".join(filter(None, [
        "Товар видалено з сайту", number, title, f"Залишок: {units} → 0 шт.",
    ])))


def notify_price_change(db, part, before_price, *, before_qty=None, context=""):
    before, after = money(before_price), money(part.price_usd)
    if before == after:
        return
    lines = [context, part.part_number, part.name, f"Ціна: ${before:.2f} → ${after:.2f}"]
    if before_qty is not None:
        lines.append(f"Залишок: {before_qty} → {available(part)} шт.")
    location = SITE.location_line(part)
    if location:
        lines.append(location)
    SITE.queue_telegram_message(db, "\n".join(filter(None, lines)))


def target_product_price(entry, remote):
    currency = str(remote.get("currency") or "").upper()
    if entry.previous_usd and entry.previous_price:
        return money(entry.price_usd * entry.previous_price / entry.previous_usd)
    if currency in {"UAH", "грн".upper(), "₴"}:
        return money(entry.price_usd * Decimal(str(SITE.DEFAULT_UAH_RATE)))
    if currency == "USD":
        return money(entry.price_usd)
    raise PromError("Для цієї валюти відсутня попередня ціна для перерахунку")


def sync_product_changes(db, client, now):
    sent = 0
    due = [key for key, in db.query(MODELS.ProductChange.link_id)
           .filter(MODELS.ProductChange.next_attempt_at <= now)
           .order_by(MODELS.ProductChange.next_attempt_at, MODELS.ProductChange.link_id).limit(100)]
    for link_id in due:
        link = db.query(MODELS.Link).filter_by(id=link_id).with_for_update().one()
        entry = db.get(MODELS.ProductChange, link_id, populate_existing=True)
        if entry is None or entry.next_attempt_at > now:
            db.rollback()
            continue
        # A remap supersedes changes for the formerly linked site card.
        if (entry.deleted and link.part_id not in {None, entry.part_id}) or (not entry.deleted and link.part_id != entry.part_id):
            db.delete(entry)
            db.commit()
            continue
        part = db.get(SITE.Part, entry.part_id) if not entry.deleted else None
        try:
            if not entry.deleted and not part:
                raise PromError("Картку сайту не знайдено. Перевірте відповідник.")
            remote = client.product(link.remote_id)
            if str(remote.get("id") or "") != link.remote_id or sku_key(remote.get("sku")) != sku_key(entry.sku):
                raise PromError("Артикул картки Prom змінено. Перевірте відповідник.")
            if remote.get("status") in {"deleted", "deleted_by_moderator"} or (remote.get("status") == "draft" and not entry.deleted):
                if not entry.deleted:
                    raise PromError("Картка Prom неактивна.")
                db.delete(entry)
                db.commit()
                continue
            qty = 0 if entry.deleted else available(part) if entry.previous_qty is not None else None
            errors = []
            price = None
            if entry.price_usd is not None:
                try:
                    price = target_product_price(entry, remote)
                    if price <= 0:
                        raise PromError("Ціна для Prom має бути більшою за нуль.")
                    if money(remote.get("price")) not in {price, entry.previous_price, entry.attempted_price}:
                        raise PromError("Ціну змінено на Prom. Перевірте ціну картки.")
                except PromError as exc:
                    errors.append(str(exc))
                    price = None
            remote_qty = quantity(remote["quantity_in_stock"]) if remote.get("quantity_in_stock") is not None else None
            expected_presence = "available" if qty else "not_available"
            if qty is not None and not entry.deleted and remote_qty not in {qty, entry.previous_qty, link.synced_qty, entry.attempted_qty}:
                errors.append("Залишок змінено на Prom. Звірте джерело кількості.")
                qty = None
            needs_stock = qty is not None and (remote_qty != qty or remote.get("presence") != expected_presence)
            needs_price = price is not None and money(remote.get("price")) != price
            if needs_stock or needs_price:
                if needs_stock:
                    entry.attempted_qty = qty
                if needs_price:
                    entry.attempted_price = price
                client.edit_product(link.remote_id, qty=qty if needs_stock else None, price=price if needs_price else None)
                remote = client.product(link.remote_id)
            if qty is not None:
                if remote.get("quantity_in_stock") is None or quantity(remote["quantity_in_stock"]) != qty or remote.get("presence") != expected_presence:
                    errors.append("Prom ще не підтвердив залишок.")
                else:
                    link.remote_qty, link.presence = qty, expected_presence
                    link.synced_qty, link.stock_ready = qty, not entry.deleted
                    link.last_stock_at = now
                    entry.previous_qty = entry.attempted_qty = None
            if price is not None:
                if money(remote.get("price")) != price:
                    errors.append("Prom ще не підтвердив ціну.")
                else:
                    link.price = price
                    entry.previous_price = entry.previous_usd = entry.price_usd = entry.attempted_price = None
            if errors:
                raise PromError(" ".join(errors))
            if qty is not None or link.stock_ready:
                link.issue = ""
            log(db, f"Оновлено товар {link.sku} у Prom",
                "Немає в наявності" if entry.deleted else "Зміни товару підтверджено.", level="success")
            db.delete(entry)
            sent += 1
        except PromError as exc:
            link.issue = str(exc)
            entry.attempts += 1
            entry.next_attempt_at = now + timedelta(minutes=min(2 ** min(entry.attempts, 5), 30))
        db.commit()
    return sent


def catalog(db, client, end, full=False):
    params = {}
    previous = setting(db, "prom_catalog_cursor")
    if previous and not full:
        params["last_modified_from"] = (utc_date(previous) - timedelta(minutes=5)).isoformat()
    rows = list(client.pages("products", **params))
    for raw in rows:
        identifier = str(raw["id"])
        link = db.query(MODELS.Link).filter_by(remote_id=identifier).one_or_none()
        if not link:
            link = MODELS.Link(remote_id=identifier)
            db.add(link)
        elif link.sku and sku_key(link.sku) != sku_key(raw.get("sku")):
            link.stock_ready = False
            link.issue = "Артикул картки Prom змінено. Перевірте відповідник на складі"
        link.external_id = str(raw.get("external_id") or "")
        link.sku = str(raw.get("sku") or "")
        link.name = str(raw.get("name") or "")[:500]
        link.currency = str(raw.get("currency") or "")
        link.price = money(raw.get("price"))
        link.presence = str(raw.get("presence") or "")
        link.remote_status = str(raw.get("status") or "")
        link.remote_qty = quantity(raw["quantity_in_stock"]) if raw.get("quantity_in_stock") is not None else None
        link.updated_at = datetime.utcnow()
    db.flush()
    candidates = defaultdict(list)
    parts = {part.id: part for part in db.query(SITE.Part).filter_by(is_deleted=False)}
    for part in parts.values():
        for key in {sku_key(part.part_number), sku_key(part.part_number_export)} - {""}:
            candidates[key].append(part)
    cross_keys = set()
    for part_id, code in db.query(SITE.RevisionPublication.part_id, SITE.RevisionCrossOffer.code).join(
            SITE.RevisionCrossOffer, SITE.RevisionCrossOffer.revision_id == SITE.RevisionPublication.revision_id):
        if part_id in parts:
            key = sku_key(code)
            candidates[key].append(parts[part_id])
            cross_keys.add((part_id, key))
    links = db.query(MODELS.Link).all()
    retiring = {key for key, in db.query(MODELS.ProductChange.link_id).filter_by(deleted=True)}
    sku_counts = defaultdict(int)
    assigned = {link.part_id for link in links if link.part_id}
    assigned_primary = {link.part_id for link in links if link.part_id and
                        (link.part_id, sku_key(link.sku)) not in cross_keys}
    for link in links:
        sku_counts[sku_key(link.sku)] += 1
    matched = 0
    for link in links:
        key = sku_key(link.sku)
        options = candidates.get(key, [])
        if not link.part_id and link.id not in retiring and len(options) == 1 and sku_counts[key] == 1:
            part = options[0]
            cross = (part.id, key) in cross_keys
            if not cross and part.id in assigned_primary:
                continue
            link.part_id = part.id
            if not cross:
                assigned_primary.add(part.id)
            matched += 1
            if link.remote_qty is not None and available(part) == link.remote_qty:
                link.synced_qty = link.remote_qty
                link.stock_ready = True
                link.issue = ""
            else:
                link.issue = "Звірте початковий залишок"
    put(db, "prom_catalog_cursor", end.isoformat())
    db.commit()
    return len(rows), matched


def normalized_lines(db, raw):
    lines = []
    products = raw.get("products")
    if raw.get("status") == "canceled" and products == []:
        return []
    if not isinstance(products, list) or not products:
        raise PromError("У замовленні немає товарів")
    for product in products:
        identifier = str(product.get("id") or "")
        link = db.query(MODELS.Link).filter_by(remote_id=identifier).one_or_none()
        part = db.get(SITE.Part, link.part_id) if link and link.part_id else None
        valid_part = part is not None and not part.is_deleted
        count = quantity(product.get("quantity"))
        if count <= 0:
            raise PromError("У замовленні є позиція з нульовою кількістю")
        lines.append({"remote_id": identifier, "part_id": part.id if valid_part else None,
                      "ready": bool(valid_part and link.stock_ready),
                      "sku": str(product.get("sku") or ""), "name": str(product.get("name") or ""),
                      "qty": count, "amount": money(product.get("price"))})
    return lines


def prom_order_stock_details(db, orders):
    ids = [order.id for order in orders if order.external_source == "prom"]
    if not ids:
        return {}
    details = {}
    remote_ids = set()
    for state in db.query(MODELS.OrderState).filter(MODELS.OrderState.order_id.in_(ids)):
        raw = SITE.json_loads_safe(state.payload_json, {})
        products = {}
        lines = raw.get("products") if isinstance(raw, dict) else None
        if state.status not in {"canceled", "cancelled"} and isinstance(lines, list):
            for product in lines:
                identifier = str(product.get("id") or "") if isinstance(product, dict) else ""
                if identifier.isascii() and identifier.isdigit() and len(identifier) <= 64:
                    products[identifier] = {
                        "id": identifier, "sku": product.get("sku") or "", "name": product.get("name") or "",
                    }
        details[state.order_id] = {"issue": state.issue, "products": products}
        remote_ids.update(products)
    mapped = {
        remote_id for (remote_id,) in db.query(MODELS.Link.remote_id)
        .join(SITE.Part, SITE.Part.id == MODELS.Link.part_id)
        .filter(MODELS.Link.remote_id.in_(remote_ids), SITE.Part.is_deleted.is_(False))
    } if remote_ids else set()
    for detail in details.values():
        detail["unmapped"] = [product for key, product in detail.pop("products").items() if key not in mapped]
    return details


def queue_waybill(db, order, previous_number):
    if order.external_source != "prom" or not (order.external_order_id or "").isdigit():
        return
    job = db.get(MODELS.Waybill, order.id)
    if job and job.number == order.ttn and job.status != "blocked":
        return
    if job is None:
        job = MODELS.Waybill(order_id=order.id, previous_number=previous_number)
        db.add(job)
    elif job.status == "confirmed" or job.number != previous_number:
        job.previous_number = previous_number
    job.number = order.ttn
    job.status = "pending"
    job.attempts = 0
    job.next_attempt_at = datetime.utcnow()
    job.confirmed_modified_at = None
    job.error = ""


def apply_imported_waybill(db, order, number, modified_at):
    job = db.get(MODELS.Waybill, order.id)
    if job and job.number == order.ttn:
        if job.status != "confirmed":
            return
        if job.confirmed_modified_at and (not modified_at or modified_at <= job.confirmed_modified_at):
            return
    order_tracking.set_waybill(order, number)


def waybill_details(db, orders):
    numbers = {order.id: order.ttn for order in orders if order.external_source == "prom" and order.ttn}
    ids = list(numbers)
    details = {}
    for offset in range(0, len(ids), 500):
        for job in db.query(MODELS.Waybill).filter(MODELS.Waybill.order_id.in_(ids[offset:offset + 500])):
            if numbers[job.order_id] != job.number:
                continue
            label = {
                "confirmed": "ТТН передано на Prom",
                "blocked": "Передача ТТН на Prom потребує перевірки",
            }.get(job.status, "Повторимо передачу ТТН на Prom" if job.error else "ТТН очікує передачі на Prom")
            details[job.order_id] = {"label": label, "error": job.error}
    return details


def sync_one_waybill(now):
    with SITE.SessionLocal() as db:
        pending = (
            db.query(SITE.Order, MODELS.Waybill)
            .join(MODELS.Waybill, MODELS.Waybill.order_id == SITE.Order.id)
            .filter(MODELS.Waybill.status == "pending", MODELS.Waybill.next_attempt_at <= now)
            .order_by(MODELS.Waybill.next_attempt_at, SITE.Order.id)
            .with_for_update(of=SITE.Order, skip_locked=True)
            .first()
        )
        if pending is None:
            return
        order, job = pending
        if order.ttn != job.number or order.external_source != "prom" or not (order.external_order_id or "").isdigit():
            job.status = "blocked"
            job.error = "Дані замовлення змінилися. Перевірте ТТН."
        elif order.status == "cancelled" or order.external_status in {"canceled", "cancelled"}:
            job.status = "blocked"
            job.error = "Замовлення скасовано."
        else:
            client = None
            try:
                client = PromClient(token(db))
                send_waybill(client, order, job)
            except PromError as error:
                job.attempts += 1
                job.next_attempt_at = now + timedelta(seconds=min(30 * 2 ** min(job.attempts - 1, 6), 1800))
                job.error = str(error)
            finally:
                if client:
                    client.close()
        db.commit()


def send_waybill(client, order, job):
    remote = client.order(order.external_order_id)
    delivery = remote.get("delivery_provider_data") or {}
    remote_number = order_tracking.number(delivery.get("declaration_number"))
    if remote_number != job.number:
        if remote.get("status") in {"canceled", "cancelled", "delivered"}:
            job.status = "blocked"
            job.error = "Замовлення на Prom уже закрите."
            return
        if delivery.get("provider") not in {None, "", "nova_poshta"}:
            job.status = "blocked"
            job.error = "У замовленні Prom вказано іншу службу доставки."
            return
        if remote_number and remote_number != job.previous_number:
            job.status = "blocked"
            job.error = "У замовленні на Prom уже інша ТТН. Звірте номер у кабінеті Prom."
            return
        client.save_waybill(order.external_order_id, job.number)
        remote = client.order(order.external_order_id)
        delivery = remote.get("delivery_provider_data") or {}
        if order_tracking.number(delivery.get("declaration_number")) != job.number:
            raise PromError("Номер ще не підтвердився в замовленні Prom")
    job.confirmed_modified_at = utc_date(remote.get("date_modified")) or datetime.utcnow()
    job.status = "confirmed"
    job.error = ""


def process_order(db, raw, *, retry=False, adopt=False, confirm_return=False):
    identifier = str(raw.get("id") or "")
    if not identifier.isdigit():
        raise PromError("Замовлення Prom не має ID")
    remote_status = str(raw.get("status") or "")
    fingerprint = hashlib.sha256(dump(raw).encode()).hexdigest()
    state = db.query(MODELS.OrderState).filter_by(remote_id=identifier).with_for_update().one_or_none()
    incoming_modified = utc_date(raw.get("date_modified"))
    if state and state.modified_at and incoming_modified and incoming_modified < state.modified_at:
        return "unchanged"
    created = state is None
    if not state:
        state = MODELS.OrderState(remote_id=identifier)
        db.add(state)
        db.flush()
    elif state.fingerprint == fingerprint and not state.issue and not retry:
        return "unchanged"
    start = utc_date(setting(db, "prom_started_at"))
    created_at = utc_date(raw.get("date_created"))
    if not created_at or not start:
        raise PromError("Не визначено початок обліку замовлень")
    if created:
        state.historical = created_at < start
    if adopt:
        state.historical = False
    order = db.query(SITE.Order).filter_by(id=state.order_id).populate_existing().with_for_update().one_or_none() if state.order_id else None
    if not order:
        order = SITE.Order(external_source="prom", external_order_id=identifier, created_at=created_at)
        db.add(order)
        db.flush()
        state.order_id = order.id
    previous_status = state.status
    previous_payment = state.payment_status
    total = money(raw.get("full_price", raw.get("price")))
    rate = state.fx_rate or Decimal(str(SITE.DEFAULT_UAH_RATE))
    state.total_uah = total
    state.fx_rate = rate
    state.payload_json = dump(raw)
    state.modified_at = utc_date(raw.get("date_modified")) or created_at
    state.status = remote_status
    state.payment_status = str((raw.get("payment_data") or {}).get("status") or "")
    dispatch = db.get(SITE.courier_models.Dispatch, order.id)
    order.prepayment_usd = dispatch.payment if dispatch else (0 if state.payment_status == "paid" else total)
    state.fingerprint = fingerprint
    state.updated_at = datetime.utcnow()
    order.customer_name = " ".join(str(raw.get(k) or "") for k in
                                   ("client_first_name", "client_second_name", "client_last_name")).strip()
    order.phone = str(raw.get("phone") or "")
    address = raw.get("delivery_address")
    order.city = str(address or "")[:255] if not isinstance(address, dict) else str(address.get("city") or "")
    order.comment = f"Prom №{identifier}. {raw.get('client_notes') or ''}".strip()
    order.total_usd = (total / Decimal(rate)).quantize(Decimal("0.01"))
    provider = raw.get("delivery_provider_data") or {}
    order.delivery_type = "nova_poshta" if provider.get("provider") == "nova_poshta" else "pickup"
    order.np_warehouse_ref = str(provider.get("recipient_warehouse_id") or "")
    if isinstance(address, dict):
        address_parts = [address.get(k) for k in ("city", "warehouse", "warehouse_name", "street", "house", "apartment")]
        order.np_warehouse_label = ", ".join(dict.fromkeys(str(v) for v in address_parts if isinstance(v, (str, int)) and v))[:255]
    else:
        order.np_warehouse_label = str(address or "")[:255]
    already_delivered = order.status == "done" and order_tracking.serialize(db, order)["promProcessed"]
    apply_imported_waybill(db, order, provider.get("declaration_number"), incoming_modified)
    order.external_status = remote_status
    order.updated_at = datetime.utcnow()
    state.issue = ""
    stock_changed = False
    line_change = False
    try:
        lines = normalized_lines(db, raw)
        if remote_status not in ACTIVE and remote_status != "canceled":
            raise PromError("Невідомий статус Prom. Потрібна перевірка")
        should_reserve = (not state.historical and remote_status != "canceled"
                          and (not already_delivered or order.stock_reserved or adopt))
        if should_reserve and any(not item["part_id"] for item in lines):
            raise PromError("Зіставте всі товари замовлення зі складом")
        if should_reserve and any(not item["ready"] for item in lines):
            raise PromError("Звірте початкові залишки товарів цього замовлення")
        # Part rows use the same locks as website checkout. A nested transaction
        # keeps previous reservations intact when an edited order cannot fit.
        ids = sorted({item.part_id for item in order.items if item.part_id} |
                     {item["part_id"] for item in lines if item["part_id"]})
        locked = db.query(SITE.Part).filter(SITE.Part.id.in_(ids)).order_by(SITE.Part.id).populate_existing().with_for_update(key_share=True).all()
        by_id = {part.id: part for part in locked}
        old_lines = sorted((item.part_id or 0, item.part_number, item.qty) for item in order.items)
        new_lines = sorted((item["part_id"] or 0, item["sku"], item["qty"]) for item in lines)
        line_change = old_lines != new_lines
        if order.stock_reserved and remote_status == "canceled":
            if order.status in {"done", "shipped"}:
                state.return_pending = True
            if state.return_pending and not confirm_return:
                raise PromError("Після відправки підтвердіть фізичне повернення товару")
            if confirm_return:
                state.return_pending = False
        with db.begin_nested():
            old_demand, new_demand = defaultdict(int), defaultdict(int)
            if order.stock_reserved:
                for item in order.items:
                    if not item.part_id:
                        raise PromError("У попереднього резерву немає прив'язки до складу")
                    old_demand[item.part_id] += item.qty
            if should_reserve:
                for item in lines:
                    new_demand[item["part_id"]] += item["qty"]
            deltas = {identifier: new_demand[identifier] - old_demand[identifier] for identifier in ids}
            for part_id, delta in deltas.items():
                part = by_id.get(part_id)
                if not part or (delta > 0 and (part.is_deleted or available(part) < delta)):
                    raise PromError("Недостатньо товару на складі. Резерв не змінено")
            for part_id, delta in deltas.items():
                if delta:
                    part = by_id[part_id]
                    part.qty = max(int(part.qty or 0), 0) - delta
                    part.in_stock = part.qty > 0 and not part.is_deleted
                    part.updated_at = datetime.utcnow()
                    stock_changed = True
            if old_lines != new_lines:
                order.items.clear()
                db.flush()
                for item in lines:
                    order.items.append(SITE.OrderItem(part_id=item["part_id"], part_number=item["sku"],
                        name=item["name"], qty=item["qty"],
                        price_usd=(item["amount"] / Decimal(rate)).quantize(Decimal("0.01"))))
                db.flush()
            else:
                existing = sorted(order.items, key=lambda item: (item.part_id or 0, item.part_number, item.qty))
                incoming = sorted(lines, key=lambda item: (item["part_id"] or 0, item["sku"], item["qty"]))
                for item, updated in zip(existing, incoming):
                    item.price_usd = (updated["amount"] / Decimal(rate)).quantize(Decimal("0.01"))
                    item.name = updated["name"]
            order.stock_reserved = should_reserve
        internal = ACTIVE.get(remote_status, "cancelled")
        if order.status not in {"shipped", "done"} or internal in {"done", "cancelled"}:
            order.status = internal
        if dispatch and order.status in order_tracking.UNSHIPPED:
            order.status = "awaiting_shipment"
        order.is_processing = order.status in {"processing", "awaiting_shipment", "shipped"}
    except (PromError, ValueError) as error:
        state.issue = str(error)[:500]
        if not order.items:
            for product in raw.get("products", []):
                try:
                    count = quantity(product.get("quantity"))
                except PromError:
                    count = 1
                order.items.append(SITE.OrderItem(part_number=str(product.get("sku") or ""),
                    name=str(product.get("name") or ""), qty=count, price_usd=0))
        if remote_status == "canceled" and not state.return_pending:
            order.status = "cancelled"
    order_tracking.mark_shipped(db, order, datetime.utcnow())
    if not state.historical and (created or previous_status != remote_status or
                                previous_payment != state.payment_status or (line_change and not already_delivered)):
        title = f"Prom №{identifier}: {raw.get('status_name') or remote_status}"
        details = f"Сума {total:.2f} грн. " + "; ".join(
            f"{p.get('sku') or p.get('name')}: {p.get('quantity')} шт." for p in raw.get("products", []))
        for item in order.items:
            part = db.get(SITE.Part, item.part_id) if item.part_id else SITE.find_part_template(db, item.part_number)
            location = SITE.location_line(part, db=db, part_number=item.part_number)
            if location:
                details += "\n" + item.part_number + "\n" + location
        if state.issue:
            details += " · " + state.issue
        log(db, title, details, level="warning" if state.issue else "success", order_id=order.id,
            event_key=f"prom:{identifier}:{fingerprint}:{'issue' if state.issue else 'ok'}", notify=True)
    db.commit()
    if stock_changed:
        SITE.public_cache_clear()
    return "issue" if state.issue else ("created" if created else "updated")


def import_safely(db, raw, retry=False):
    try:
        return process_order(db, raw, retry=retry)
    except (PromError, ValueError) as error:
        db.rollback()
        identifier = str(raw.get("id") or "")
        state = db.query(MODELS.OrderState).filter_by(remote_id=identifier).one_or_none()
        if not state:
            try:
                created_at = utc_date(raw.get("date_created"))
                start = utc_date(setting(db, "prom_started_at"))
                historical = not created_at or not start or created_at < start
            except PromError:
                historical = True
            state = MODELS.OrderState(remote_id=identifier, historical=historical)
            db.add(state)
        state.payload_json = dump(raw)
        state.issue = str(error)[:500]
        state.status = str(raw.get("status") or "")
        state.updated_at = datetime.utcnow()
        log(db, f"Prom №{identifier}: потрібна перевірка", state.issue, level="warning",
            event_key="invalid:" + identifier + ":" + hashlib.sha256(dump(raw).encode()).hexdigest())
        db.commit()
        return "issue"


def sync_orders(db, client, end):
    previous = setting(db, "prom_orders_cursor")
    params = {"sort_dir": "desc"}
    if previous:
        params["last_modified_from"] = (utc_date(previous) - timedelta(minutes=5)).isoformat()
    else:
        params["date_from"] = (end - timedelta(days=30)).isoformat()
    params["last_modified_to"] = end.isoformat()
    rows = list(client.pages("orders", **params))
    counts = defaultdict(int)
    # Creation order makes simultaneous reservations deterministic.
    rows.sort(key=lambda raw: (str(raw.get("date_created") or ""), int(raw["id"])))
    seen = set()
    for raw in rows:
        counts[import_safely(db, raw)] += 1
        seen.add(str(raw["id"]))
    for state in db.query(MODELS.OrderState).filter(MODELS.OrderState.issue != "").all():
        if state.remote_id not in seen:
            counts[import_safely(db, json.loads(state.payload_json), retry=True)] += 1
    put(db, "prom_orders_cursor", end.isoformat())
    db.commit()
    return dict(counts)


def sync_stock(db, client, *, part_id=None):
    sent = 0
    query = db.query(MODELS.Link).filter_by(stock_ready=True).filter(~MODELS.Link.id.in_(
        db.query(MODELS.ProductChange.link_id).filter(MODELS.ProductChange.previous_qty.is_not(None)).statement))
    if part_id is not None:
        query = query.filter_by(part_id=part_id)
    for link in query.order_by(MODELS.Link.id).all():
        part = db.get(SITE.Part, link.part_id) if link.part_id else None
        if not part:
            link.issue = "Товар складу видалено або не зіставлено"
            continue
        target = available(part)
        # Reconciliation never silently overwrites a manual edit on Prom.
        if target == link.synced_qty and link.remote_qty == target and link.presence == ("available" if target else "not_available") and not link.issue:
            continue
        try:
            remote = client.product(link.remote_id)
            remote_qty = quantity(remote["quantity_in_stock"]) if remote.get("quantity_in_stock") is not None else None
            remote_presence = str(remote.get("presence") or "")
            link.remote_qty = remote_qty
            link.presence = remote_presence
            if str(remote.get("status")) in {"deleted", "deleted_by_moderator", "draft"}:
                raise PromError("Картка Prom неактивна; залишок не змінено")
            if remote_qty not in {link.synced_qty, target}:
                raise PromError("Залишок змінено на Prom. Звірте джерело кількості")
            desired_presence = "available" if target else "not_available"
            if remote_qty != target or remote_presence != desired_presence:
                client.stock(link.remote_id, target)
                # Read-back verifies both write permission and zero-stock behavior.
                check = client.product(link.remote_id)
                if quantity(check.get("quantity_in_stock")) != target or check.get("presence") != desired_presence:
                    raise PromError("Prom ще не підтвердив нову кількість. Перевірте облік залишків")
                sent += 1
                put(db, "prom_write_verified", datetime.utcnow().isoformat())
                if target == 0:
                    put(db, "prom_zero_verified", datetime.utcnow().isoformat())
                log(db, f"Залишок {link.sku} → Prom", f"Передано {target} шт.", level="success")
            link.synced_qty = target
            link.remote_qty = target
            link.presence = desired_presence
            link.last_stock_at = datetime.utcnow()
            link.issue = ""
            db.commit()
        except PromError as error:
            link.issue = str(error)
            db.commit()
            if "HTTP 401" in str(error) or "HTTP 403" in str(error) or "Ліміт" in str(error):
                raise
    db.commit()
    return sent


def sync_part_stock(part_id, *, expected_before=None):
    """A stock command uses the same exclusion and conflict rules as scheduled sync."""
    pending = lambda message: {"status": "pending", "message": message}
    if not LOCK.acquire(blocking=False):
        return pending("у черзі передачі; виконується інший обмін")
    connection = client = None
    try:
        if SITE.engine.dialect.name == "postgresql":
            connection = SITE.engine.connect()
            if not connection.execute(text("SELECT pg_try_advisory_lock(77303271)")).scalar():
                return pending("у черзі передачі; виконується інший обмін")
        with SITE.SessionLocal() as db:
            if setting(db, "prom_connected") != "1" or setting(db, "prom_stock", "1") != "1":
                return pending("очікує увімкнення обміну залишками з Prom")
            links = db.query(MODELS.Link).filter_by(part_id=part_id).all()
            if not links:
                return pending("потрібне однозначне зіставлення товару у розділі Маркетплейси")
            part = db.query(SITE.Part).filter_by(id=part_id, is_deleted=False).with_for_update().one_or_none()
            if not part:
                return pending("товар видалено зі складу; перевірте відповідник")
            client = PromClient(token(db))
            aliases = cross_skus(db, part_id)
            if len(links) > 1 and (not aliases or len([link for link in links if sku_key(link.sku) not in aliases]) > 1
                                   or len({sku_key(link.sku) for link in links}) != len(links)):
                return pending("потрібне однозначне зіставлення товару у розділі Маркетплейси")
            for link in links:
                if link.stock_ready:
                    continue
                remote = client.product(link.remote_id)
                remote_qty = quantity(remote["quantity_in_stock"]) if remote.get("quantity_in_stock") is not None else None
                key = sku_key(remote.get("sku"))
                matches = key == sku_key(link.sku) and key in aliases | {sku_key(part.part_number), sku_key(part.part_number_export)}
                if (not matches or remote_qty not in {expected_before, available(part)} or
                        remote_qty is None or remote.get("status") != "on_display"):
                    return pending("початкові залишки або артикул не збігаються; звірте товар у Маркетплейсах")
                link.stock_ready, link.synced_qty, link.remote_qty = True, remote_qty, remote_qty
                link.presence, link.issue = str(remote.get("presence") or ""), ""
                db.commit()
            sync_stock(db, client, part_id=part_id)
            db.refresh(part)
            target = available(part)
            for link in links:
                db.refresh(link)
                if link.issue:
                    return pending(link.issue)
                confirmed = client.product(link.remote_id)
                if (confirmed.get("quantity_in_stock") is None or
                        quantity(confirmed["quantity_in_stock"]) != target or
                        confirmed.get("presence") != ("available" if target else "not_available")):
                    link.remote_qty = quantity(confirmed["quantity_in_stock"]) if confirmed.get("quantity_in_stock") is not None else None
                    link.presence = str(confirmed.get("presence") or "")
                    link.issue = "Prom ще не підтвердив поточний залишок"
                    db.commit()
                    return pending(link.issue)
            return {"status": "confirmed", "message": f"підтверджено {target} шт."}
    except PromError as error:
        return pending(str(error))
    except Exception:
        SITE.app.logger.warning("Targeted Prom stock sync failed")
        return pending("тимчасова помилка передачі; бот повторить спробу автоматично")
    finally:
        if client:
            client.close()
        if connection:
            connection.execute(text("SELECT pg_advisory_unlock(77303271)"))
            connection.close()
        LOCK.release()


def verify_stock_access(db, client):
    """A write/read-back probe that preserves an already matching stock value."""
    links = db.query(MODELS.Link).filter_by(stock_ready=True).order_by(MODELS.Link.remote_qty, MODELS.Link.id).limit(20).all()
    for link in links:
        part = db.query(SITE.Part).filter_by(id=link.part_id).populate_existing().with_for_update(key_share=True).one_or_none()
        if not part or part.is_deleted:
            continue
        qty = available(part)
        expected = "available" if qty else "not_available"
        current = client.product(link.remote_id)
        if current.get("quantity_in_stock") is None or quantity(current["quantity_in_stock"]) != qty or current.get("presence") != expected:
            continue
        processed = client.stock(link.remote_id, qty)
        confirmed = client.product(link.remote_id)
        if quantity(confirmed.get("quantity_in_stock")) != qty or confirmed.get("presence") != expected:
            raise PromError("Prom не підтвердив запис кількості")
        put(db, "prom_endpoint_verified", datetime.utcnow().isoformat())
        if processed:
            put(db, "prom_write_verified", datetime.utcnow().isoformat())
        if not qty:
            put(db, "prom_zero_verified", datetime.utcnow().isoformat())
        log(db, "Перевірка залишків Prom завершена", f"{link.sku}: підтверджено попередні {qty} шт. " +
            ("Prom підтвердив обробку запису." if processed else "API прийняв запит без змін; реальну зміну кількості ще не перевірено."), level="success")
        db.commit()
        return qty
    raise PromError("Для перевірки запису спочатку зіставте й звірте хоча б один товар")


def deliver_notifications(db):
    if setting(db, "prom_notifications", "1") != "1":
        return
    configured = SITE.telegram_settings(db)
    if not configured["bot_token"] or not configured["chat_id"]:
        return
    for entry in db.query(MODELS.Event).filter_by(notify=True, notified=False).filter(
            MODELS.Event.attempts < 5).order_by(MODELS.Event.id).limit(20).all():
        try:
            SITE.send_telegram_message(db, entry.title + "\n" + entry.body)
            entry.notified = True
        except Exception:
            entry.attempts += 1
        db.commit()


def run_sync(kind="sync"):
    if not LOCK.acquire(blocking=False):
        return False
    connection = None
    db = SITE.SessionLocal()
    run = None
    client = None
    try:
        if SITE.engine.dialect.name == "postgresql":
            connection = SITE.engine.connect()
            if not connection.execute(text("SELECT pg_try_advisory_lock(77303271)")).scalar():
                return False
        client = PromClient(token(db))
        run = MODELS.Run(status="running")
        db.add(run)
        db.commit()
        run_id = run.id
        end = datetime.utcnow()
        verification = None
        if kind == "verify":
            verification = verify_stock_access(db, client)
            products, matched, sent, orders = 0, 0, 0, {}
        else:
            products, matched = catalog(db, client, end, full=kind == "catalog")
            orders = sync_orders(db, client, end)
            sent = 0
            if setting(db, "prom_stock", "1") == "1":
                sent = sync_product_changes(db, client, end) + sync_stock(db, client)
            deliver_notifications(db)
        run = db.get(MODELS.Run, run_id)
        run.status = "success"
        run.summary = dump({"products": products, "matched": matched, "orders": orders, "stock": sent, "verification_qty": verification})
        run.finished_at = datetime.utcnow()
        put(db, "prom_last_success", run.finished_at.isoformat())
        put(db, "prom_failures", "0")
        put(db, "prom_last_error", "")
        db.commit()
        return True
    except Exception as error:
        db.rollback()
        message = str(error) if isinstance(error, PromError) else "Помилка обміну. Перевірте журнал сервера"
        if run:
            run = db.get(MODELS.Run, run.id)
            run.status = "error"
            run.summary = message
            run.finished_at = datetime.utcnow()
        failures = min(int(setting(db, "prom_failures", "0")) + 1, 7)
        put(db, "prom_failures", failures)
        put(db, "prom_last_error", message)
        put(db, "prom_retry_after", (datetime.utcnow() + timedelta(seconds=min(120 * 2 ** failures, 1800))).isoformat())
        log(db, "Помилка обміну Prom", message, level="error")
        db.commit()
        SITE.app.logger.warning("Prom synchronization failed (%s)", type(error).__name__)
        return False
    finally:
        if client:
            client.close()
        db.close()
        if connection:
            connection.execute(text("SELECT pg_advisory_unlock(77303271)"))
            connection.close()
        LOCK.release()


def kick(kind="sync"):
    if LOCK.locked():
        return False
    threading.Thread(target=run_sync, args=(kind,), name="prom-sync", daemon=True).start()
    return True


def scheduler_loop():
    while True:
        try:
            sync_one_waybill(datetime.utcnow())
        except Exception:
            SITE.app.logger.warning("Prom waybill synchronization failed")
        try:
            with SITE.SessionLocal() as db:
                pending = (setting(db, "prom_connected") == "1" and setting(db, "prom_stock", "1") == "1"
                           and db.query(MODELS.ProductChange.link_id)
                           .filter(MODELS.ProductChange.next_attempt_at <= datetime.utcnow()).first())
                enabled = setting(db, "prom_auto") == "1" or bool(pending)
                interval = max(120, min(3600, int(setting(db, "prom_interval", "120"))))
                last = db.query(MODELS.Run).order_by(MODELS.Run.id.desc()).first()
                retry = utc_date(setting(db, "prom_retry_after")) if setting(db, "prom_failures", "0") != "0" else None
                due = not last or (datetime.utcnow() - last.started_at).total_seconds() >= interval
                if retry and retry > datetime.utcnow():
                    due = False
            if enabled and due:
                run_sync()
        except Exception:
            SITE.app.logger.warning("Marketplace scheduler check failed")
        time.sleep(15)


def start_scheduler():
    global SCHEDULER_STARTED
    if not SCHEDULER_STARTED:
        threading.Thread(target=scheduler_loop, name="marketplace-scheduler", daemon=True).start()
        SCHEDULER_STARTED = True


def install(app, site):
    global SITE, MODELS
    SITE = site
    asset_bytes = (site.BASE_DIR / "static" / "marketplaces.css").read_bytes() + (site.BASE_DIR / "static" / "marketplaces.js").read_bytes()
    app.jinja_env.globals["marketplace_asset_version"] = hashlib.sha256(asset_bytes).hexdigest()[:12]

    @app.context_processor
    def marketplace_assets():
        if request.path.startswith("/admin/marketplaces") and app.config.get("MARKETPLACE_PREVIEW"):
            contents = (site.BASE_DIR / "static" / "marketplaces.css").read_bytes() + (site.BASE_DIR / "static" / "marketplaces.js").read_bytes()
            return {"marketplace_asset_version": hashlib.sha256(contents).hexdigest()[:12]}
        return {}

    class Link(site.Base):
        __tablename__ = "prom_product_links"
        id = Column(Integer, primary_key=True)
        remote_id = Column(String(64), nullable=False, unique=True, index=True)
        external_id = Column(String(255), default="", nullable=False)
        sku = Column(String(255), default="", nullable=False, index=True)
        name = Column(String(500), default="", nullable=False)
        part_id = Column(Integer, ForeignKey("parts.id"), nullable=True, index=True)
        currency = Column(String(8), default="", nullable=False)
        price = Column(Numeric(14, 2), default=0, nullable=False)
        remote_qty = Column(Integer, nullable=True)
        presence = Column(String(32), default="", nullable=False)
        remote_status = Column(String(64), default="", nullable=False)
        synced_qty = Column(Integer, nullable=True)
        stock_ready = Column(Boolean, default=False, nullable=False)
        issue = Column(Text, default="", nullable=False)
        last_stock_at = Column(DateTime, nullable=True)
        updated_at = Column(DateTime, default=datetime.utcnow, nullable=False)

    class OrderState(site.Base):
        __tablename__ = "prom_order_states"
        id = Column(Integer, primary_key=True)
        remote_id = Column(String(64), unique=True, index=True, nullable=False)
        order_id = Column(Integer, ForeignKey("orders.id"), nullable=True)
        status = Column(String(64), default="", nullable=False)
        payment_status = Column(String(64), default="", nullable=False)
        total_uah = Column(Numeric(14, 2), default=0, nullable=False)
        fx_rate = Column(Numeric(12, 6), nullable=True)
        historical = Column(Boolean, default=True, nullable=False)
        return_pending = Column(Boolean, default=False, nullable=False)
        payload_json = Column(Text, default="{}", nullable=False)
        fingerprint = Column(String(64), default="", nullable=False)
        issue = Column(Text, default="", nullable=False)
        modified_at = Column(DateTime, nullable=True)
        updated_at = Column(DateTime, default=datetime.utcnow, nullable=False)

    class ProductChange(site.Base):
        __tablename__ = "prom_product_changes"
        link_id = Column(Integer, ForeignKey("prom_product_links.id", ondelete="CASCADE"), primary_key=True)
        part_id = Column(Integer, nullable=False)
        sku = Column(String(255), nullable=False)
        deleted = Column(Boolean, default=False, nullable=False)
        previous_qty = Column(Integer)
        attempted_qty = Column(Integer)
        previous_price = Column(Numeric(14, 2))
        attempted_price = Column(Numeric(14, 2))
        previous_usd = Column(Numeric(14, 2))
        price_usd = Column(Numeric(14, 2))
        attempts = Column(Integer, default=0, nullable=False)
        next_attempt_at = Column(DateTime, default=datetime.utcnow, nullable=False, index=True)

    class Waybill(site.Base):
        __tablename__ = "prom_waybills"
        order_id = Column(Integer, ForeignKey("orders.id", ondelete="CASCADE"), primary_key=True)
        number = Column(String(14), nullable=False)
        previous_number = Column(String(64), nullable=False, default="")
        status = Column(String(16), nullable=False, index=True, default="pending")
        attempts = Column(Integer, nullable=False, default=0)
        next_attempt_at = Column(DateTime, nullable=False, default=datetime.utcnow)
        confirmed_modified_at = Column(DateTime)
        error = Column(Text, nullable=False, default="")

    class Event(site.Base):
        __tablename__ = "marketplace_events"
        id = Column(Integer, primary_key=True)
        title = Column(String(500), nullable=False)
        body = Column(Text, default="", nullable=False)
        level = Column(String(16), default="info", nullable=False)
        event_key = Column(String(255), unique=True, nullable=False)
        order_id = Column(Integer, ForeignKey("orders.id"), nullable=True)
        notify = Column(Boolean, default=False, nullable=False)
        notified = Column(Boolean, default=False, nullable=False)
        attempts = Column(Integer, default=0, nullable=False)
        created_at = Column(DateTime, default=datetime.utcnow, nullable=False)

    class Run(site.Base):
        __tablename__ = "marketplace_runs"
        id = Column(Integer, primary_key=True)
        status = Column(String(16), default="running", nullable=False)
        summary = Column(Text, default="", nullable=False)
        started_at = Column(DateTime, default=datetime.utcnow, nullable=False)
        finished_at = Column(DateTime, nullable=True)

    MODELS = SimpleNamespace(Link=Link, OrderState=OrderState, ProductChange=ProductChange, Waybill=Waybill, Event=Event, Run=Run)

    @app.template_filter("mp_time")
    def marketplace_time(value):
        if not value:
            return "Ще не було"
        parsed = utc_date(value) if isinstance(value, str) else value
        return parsed.replace(tzinfo=timezone.utc).astimezone(ZoneInfo("Europe/Kyiv")).strftime("%d.%m · %H:%M")

    def csrf():
        value = session.setdefault("marketplace_csrf", secrets.token_urlsafe(32))
        if request.method == "POST" and not secrets.compare_digest(value, request.form.get("csrf_token", "")):
            abort(403)
        return value

    @app.after_request
    def private_marketplace_responses(response):
        if request.path.startswith("/admin/marketplaces"):
            response.headers["Cache-Control"] = "no-store"
            response.headers["Referrer-Policy"] = "no-referrer"
            response.headers["X-Robots-Tag"] = "noindex, nofollow"
        return response

    @app.route("/admin/marketplaces", methods=["GET", "POST"])
    @site.admin_required
    def admin_marketplaces():
        form_token = csrf()
        tab = request.args.get("tab", "overview")
        if tab not in {"overview", "prom", "products", "orders", "journal", "avtopro"}:
            abort(404)
        db = site.SessionLocal()
        try:
            if request.method == "POST":
                action = request.form.get("action", "")
                try:
                    if action == "connect":
                        new_token = request.form.get("prom_token", "").strip()
                        if new_token:
                            encoded = cipher().encrypt(new_token.encode()).decode()
                            candidate = PromClient(new_token)
                        else:
                            encoded = None
                            candidate = PromClient(token(db))
                        try:
                            candidate.request("GET", "/products/list", params={"limit": 1})
                            candidate.request("GET", "/orders/list", params={"limit": 1})
                            existing_shop = db.query(Link).order_by(Link.id).first()
                            if existing_shop and new_token:
                                candidate.product(existing_shop.remote_id)
                        finally:
                            candidate.close()
                        if encoded:
                            put(db, "prom_token", encoded)
                        if not setting(db, "prom_started_at"):
                            put(db, "prom_started_at", datetime.utcnow().isoformat())
                        put(db, "prom_connected", "1")
                        log(db, "Prom підключено", "Товари й замовлення доступні через API", level="success")
                        db.commit()
                        kick("catalog")
                        flash("Prom підключено. Завантажуємо товари й історію замовлень", "success")
                    elif action == "preferences":
                        if not setting(db, "prom_connected"):
                            raise PromError("Спочатку перевірте підключення Prom")
                        put(db, "prom_auto", "1" if request.form.get("auto") else "0")
                        put(db, "prom_stock", "1" if request.form.get("stock") else "0")
                        put(db, "prom_notifications", "1" if request.form.get("notifications") else "0")
                        interval = int(request.form.get("interval", "120"))
                        if interval not in {120, 300, 600, 900}:
                            raise PromError("Оберіть інтервал зі списку")
                        put(db, "prom_interval", interval)
                        db.commit()
                        flash("Налаштування обміну збережено", "success")
                    elif action in {"sync", "catalog", "verify"}:
                        flash("Обмін запущено" if kick(action) else "Обмін уже виконується", "success")
                    elif action == "map":
                        link = db.get(Link, request.form.get("link_id", type=int))
                        part = db.get(site.Part, request.form.get("part_id", type=int))
                        if not link or not part or part.is_deleted:
                            raise PromError("Оберіть товар зі складу")
                        if not can_map_stock(db, part.id, link.remote_id, link.sku):
                            raise PromError("Ця складська позиція вже прив'язана до іншої картки Prom")
                        if link.part_id and db.query(site.OrderItem.id).join(site.Order).filter(
                                site.Order.external_source == "prom", site.Order.stock_reserved == True,
                                site.OrderItem.part_id == link.part_id).first():
                            raise PromError("Спочатку завершіть активні резерви цієї прив'язки")
                        link.part_id = part.id
                        link.stock_ready = available(part) == link.remote_qty
                        link.synced_qty = link.remote_qty if link.stock_ready else None
                        link.issue = "" if link.stock_ready else "Звірте початковий залишок"
                        db.commit()
                        flash("Товар зіставлено", "success")
                    elif action in {"resolve_site", "resolve_prom"}:
                        link = db.get(Link, request.form.get("link_id", type=int))
                        if not link or not link.part_id:
                            raise PromError("Спочатку зіставте товар")
                        candidate = PromClient(token(db))
                        try:
                            remote = candidate.product(link.remote_id)
                        finally:
                            candidate.close()
                        qty = quantity(remote["quantity_in_stock"]) if remote.get("quantity_in_stock") is not None else None
                        if action == "resolve_prom" and qty is None:
                            raise PromError("Prom не вказав кількість. Для цієї позиції оберіть залишок сайту")
                        part = db.query(site.Part).filter_by(id=link.part_id).populate_existing().with_for_update(key_share=True).one()
                        if action == "resolve_prom":
                            before = available(part)
                            part.qty = qty
                            part.in_stock = qty > 0
                            part.updated_at = datetime.utcnow()
                            site.queue_part_inventory_change(db, part, before, context_label="Звірка з Prom",
                                                             reason="Залишок підтверджено адміністратором")
                        link.synced_qty = qty
                        link.remote_qty = qty
                        link.stock_ready = True
                        link.issue = ""
                        log(db, f"Звірено {link.sku}", "Основою обрано " + ("сайт" if action == "resolve_site" else "Prom"))
                        db.commit()
                        kick()
                        flash("Залишок звірено, обмін запущено", "success")
                    elif action in {"retry_order", "adopt_order", "return_order"}:
                        state = db.get(OrderState, request.form.get("state_id", type=int))
                        if not state:
                            abort(404)
                        if not LOCK.acquire(blocking=False):
                            raise PromError("Дочекайтеся завершення обміну")
                        try:
                            process_order(db, json.loads(state.payload_json), retry=True,
                                          adopt=action == "adopt_order", confirm_return=action == "return_order")
                        finally:
                            LOCK.release()
                        flash("Замовлення оброблено. Перевірте його стан", "success")
                    else:
                        abort(400)
                except (PromError, ValueError) as error:
                    db.rollback()
                    flash(str(error), "error")
                return redirect(url_for("admin_marketplaces", tab=tab))
            links_count = db.query(func.count(Link.id)).scalar() or 0
            mapped_count = db.query(func.count(Link.id)).filter(Link.part_id != None).scalar() or 0
            ready_count = db.query(func.count(Link.id)).filter_by(stock_ready=True).filter(Link.issue == "").scalar() or 0
            issues = db.query(func.count(Link.id)).filter(or_(Link.issue != "", Link.part_id == None)).scalar() or 0
            order_issues = db.query(func.count(OrderState.id)).filter(OrderState.issue != "").scalar() or 0
            config = {key: setting(db, "prom_" + key, default) for key, default in
                      [("connected", ""), ("auto", "0"), ("stock", "1"), ("notifications", "1"),
                       ("interval", "120"), ("last_success", ""), ("last_error", ""), ("started_at", ""),
                       ("write_verified", ""), ("endpoint_verified", ""), ("zero_verified", "")]}
            telegram = site.telegram_settings(db)
            last_run = db.query(Run).order_by(Run.id.desc()).first()
            search = request.args.get("q", "").strip()[:100]
            page = max(1, request.args.get("page", 1, type=int))
            query = db.query(Link)
            if search:
                query = query.filter(or_(Link.sku.ilike(f"%{search}%"), Link.name.ilike(f"%{search}%")))
            if request.args.get("issues"):
                query = query.filter(or_(Link.issue != "", Link.part_id == None))
            total_filtered = query.count() if tab == "products" else 0
            product_rows = []
            if tab == "products":
                for link in query.order_by(Link.id).offset((page - 1) * 40).limit(40).all():
                    part = db.get(site.Part, link.part_id) if link.part_id else None
                    warehouse = db.get(site.Warehouse, part.warehouse_id) if part else None
                    product_rows.append({"link": link, "part": part, "warehouse": warehouse,
                                         "qty": available(part) if part else None})
            order_rows = []
            if tab in {"orders", "overview"}:
                order_query = db.query(OrderState).order_by(OrderState.modified_at.desc())
                if tab == "orders" and request.args.get("issues"):
                    order_query = order_query.filter(OrderState.issue != "")
                for state in order_query.limit(100 if tab == "orders" else 5).all():
                    raw = json.loads(state.payload_json)
                    order_rows.append({"state": state, "order": db.get(site.Order, state.order_id),
                        "items": raw.get("products", []), "label": raw.get("status_name") or state.status})
            feeds = site.avtopro_feeds(db) if tab == "avtopro" else []
            return render_template("admin_marketplaces.html", tab=tab, csrf_token=form_token, config=config,
                preview=bool(site.app.config.get("MARKETPLACE_PREVIEW")),
                telegram_configured=bool(telegram["bot_token"] and telegram["chat_id"]),
                counts={"products": links_count, "mapped": mapped_count, "ready": ready_count,
                        "issues": issues, "order_issues": order_issues,
                        "orders": db.query(func.count(OrderState.id)).scalar() or 0},
                last_run=last_run, product_rows=product_rows, order_rows=order_rows, page=page,
                total_filtered=total_filtered, search=search,
                events=db.query(Event).order_by(Event.id.desc()).limit(80).all() if tab in {"journal", "overview"} else [],
                feeds=feeds, feed_token=session.setdefault("avtopro_feed_form_token", secrets.token_urlsafe(32)),
                news=[])
        finally:
            db.close()

    @app.get("/admin/marketplaces/parts")
    @site.admin_required
    def marketplace_parts_search():
        q = request.args.get("q", "").strip()[:100]
        exact = request.args.get("exact") == "1"
        if not q or (not exact and len(q) < 2):
            return jsonify(results=[])
        with site.SessionLocal() as db:
            if exact:
                key = sku_key(q)
                if not key:
                    return jsonify(results=[])
                codes = (site.Part.part_number, site.Part.part_number_export, site.Part.barcode)
                matches = or_(*(func.lower(func.replace(func.replace(code, " ", ""), "-", "")) == key for code in codes))
            else:
                matches = or_(site.Part.part_number.ilike(f"%{q}%"), site.Part.name.ilike(f"%{q}%"))
            parts = db.query(site.Part).filter(site.Part.is_deleted.is_(False), matches).order_by(site.Part.id).limit(20).all()
            results = []
            for part in parts:
                warehouse = db.get(site.Warehouse, part.warehouse_id)
                results.append({"id": part.id, "label": f"{part.part_number} · {part.name[:60]} · "
                                f"{warehouse.name if warehouse else ''} · {available(part)} шт."})
            return jsonify(results=results)

    @app.post("/admin/orders/<int:order_id>/match-prom-product")
    @site.admin_required
    def admin_order_match_prom_product(order_id):
        csrf()
        with site.SessionLocal() as db:
            order = db.get(site.Order, order_id)
            if not order or order.external_source != "prom":
                abort(404)
            if not LOCK.acquire(blocking=False):
                flash("Триває обмін із Prom. Спробуйте зберегти відповідність ще раз за кілька секунд.", "error")
                return redirect(url_for("admin_orders", group=site.order_group_for_status(order.status), selected=order_id))
            try:
                if db.get_bind().dialect.name == "postgresql" and not db.execute(
                        text("SELECT pg_try_advisory_xact_lock(77303271)")).scalar():
                    raise PromError("Триває обмін із Prom. Спробуйте ще раз за кілька секунд.")
                state = db.query(OrderState).filter_by(order_id=order_id).with_for_update().one_or_none()
                if not state or state.status in {"canceled", "cancelled"}:
                    raise PromError("Замовлення Prom недоступне для зіставлення.")
                remote_id = request.form.get("remote_id", "")
                raw = SITE.json_loads_safe(state.payload_json, {})
                products = raw.get("products") if isinstance(raw, dict) else None
                if not isinstance(products, list) or not remote_id.isascii() or not remote_id.isdigit() or len(remote_id) > 64:
                    raise PromError("Цієї позиції немає в замовленні Prom.")
                product = next((item for item in products if isinstance(item, dict) and str(item.get("id")) == remote_id), None)
                if not product:
                    raise PromError("Цієї позиції немає в замовленні Prom.")
                part_id = request.form.get("part_id", type=int)
                if not part_id or not 0 < part_id <= 2147483647:
                    raise PromError("Оберіть складську позицію зі списку.")
                part = db.query(site.Part).filter_by(id=part_id, is_deleted=False).with_for_update(key_share=True).one_or_none()
                if not part:
                    raise PromError("Оберіть складську позицію зі списку.")
                link = db.query(Link).filter_by(remote_id=remote_id).with_for_update().one_or_none()
                if link and link.part_id and link.part_id != part.id:
                    previous = db.get(site.Part, link.part_id)
                    if (previous and not previous.is_deleted) or db.query(site.OrderItem.id).join(site.Order).filter(
                            site.OrderItem.part_id == link.part_id, site.Order.stock_reserved.is_(True)).first():
                        raise PromError("Для цього товару Prom уже збережено складську відповідність.")
                if not can_map_stock(db, part.id, remote_id, link.sku if link else product.get("sku")):
                    raise PromError("Ця складська позиція вже зіставлена з іншою карткою Prom.")
                if link is None:
                    link = Link(remote_id=remote_id, sku=str(product.get("sku") or "")[:255],
                                name=str(product.get("name") or "")[:500])
                    db.add(link)
                if link.part_id != part.id:
                    link.part_id = part.id
                    link.stock_ready = link.remote_qty is not None and link.remote_qty == available(part)
                    link.synced_qty = link.remote_qty if link.stock_ready else None
                    link.issue = "" if link.stock_ready else "Звірте початковий залишок"
                    link.updated_at = datetime.utcnow()
                db.commit()
                state = db.query(OrderState).filter_by(order_id=order_id).populate_existing().with_for_update().one()
                import_safely(db, json.loads(state.payload_json), retry=True)
                flash(f"Збережено відповідність зі складським номером {part.part_number}.", "success")
            except (PromError, ValueError) as error:
                db.rollback()
                flash(str(error), "error")
            finally:
                LOCK.release()
            return redirect(url_for("admin_orders", group=site.order_group_for_status(order.status), selected=order_id))

    @app.before_request
    def protect_prom_inventory_actions():
        # Prom owns the inbound commercial state. Local fulfillment remains
        # available; cancellation and line edits must arrive through its API.
        if request.method != "POST" or not session.get("admin_auth"):
            return
        if request.endpoint in {"admin_order_cancel", "admin_order_edit", "admin_order_complete", "admin_order_send_to_packing"}:
            identifier = (request.view_args or {}).get("order_id")
            with site.SessionLocal() as db:
                order = db.get(site.Order, identifier) if identifier else None
                if order and order.external_source == "prom":
                    state = db.query(OrderState).filter_by(order_id=order.id).one_or_none()
                    commercial_edit = request.endpoint in {"admin_order_cancel", "admin_order_edit"}
                    blocked = not state or state.issue or (state.historical and not order.stock_reserved)
                    if commercial_edit or blocked:
                        flash("Змініть замовлення у Prom або спочатку перевірте його облік у розділі Маркетплейси", "error")
                        return redirect(url_for("admin_marketplaces", tab="orders"))

    return MODELS
