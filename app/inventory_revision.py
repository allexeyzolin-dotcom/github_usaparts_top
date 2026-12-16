"""Independent, counted inventory. Catalog cards are read-only copy sources."""
import csv
import hashlib
import io
import json
import re
import secrets
import shutil
import unicodedata
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from uuid import UUID, uuid4
from urllib.parse import unquote
from zoneinfo import ZoneInfo

from PIL import Image, UnidentifiedImageError

from flask import g, jsonify, render_template, request, session, Response
from sqlalchemy import Boolean, Column, DateTime, ForeignKey, Integer, Numeric, String, Text, desc, func, inspect, or_, text, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import relationship

from .avtopro_feed import build_download_csv, review_download_records


def number_key(value):
    return "".join(c for c in unicodedata.normalize("NFKC", value).upper() if c.isalnum())


def lock_product_number(db, part_number):
    if db.get_bind().dialect.name == "postgresql":
        key = int.from_bytes(hashlib.sha256(number_key(part_number).encode()).digest()[:8], "big", signed=True)
        db.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": key})


def migrate_revision_condition(engine):
    with engine.begin() as connection:
        columns = {column["name"] for column in inspect(connection).get_columns("revision_parts")}
        if "avtopro_flag_1" not in columns:
            connection.exec_driver_sql("ALTER TABLE revision_parts ADD COLUMN avtopro_flag_1 VARCHAR(32) NOT NULL DEFAULT ''")
        if "guaranteed" not in columns:
            connection.exec_driver_sql("ALTER TABLE revision_parts ADD COLUMN guaranteed BOOLEAN NOT NULL DEFAULT FALSE")


def register_inventory_revision(site):
    from .native_revision_auth import register_native_revision_auth
    site.NativeRevisionSession, revision_access = register_native_revision_auth(site)
    class RevisionPart(site.Base):
        __tablename__ = "revision_parts"
        id = Column(Integer, primary_key=True)
        part_number = Column(String(255), nullable=False)
        part_key = Column(String(255), nullable=False, index=True)
        barcode = Column(String(255), nullable=False, default="")
        name = Column(String(500), nullable=False)
        brand = Column(String(255), nullable=False, default="")
        producer_type = Column(String(32), nullable=False, default="OEM")
        avtopro_flag_1 = Column(String(32), nullable=False, default="")
        description = Column(Text, nullable=False, default="")
        price_usd = Column(Numeric(12, 2), nullable=False, default=0)
        qty = Column(Integer, nullable=False, default=1)
        # Plain text, with no foreign keys or relationships to the live catalog.
        warehouse_name = Column(String(255), nullable=False, default="")
        location = Column(String(255), nullable=False, default="")
        photo_urls = Column(Text, nullable=False, default="[]")
        youtube_url = Column(String(500), nullable=False, default="")
        cross_numbers = Column(Text, nullable=False, default="")
        guaranteed = Column(Boolean, nullable=False, default=False, server_default=text("FALSE"))
        cross_offers = relationship("RevisionCrossOffer", lazy="selectin", order_by="RevisionCrossOffer.id",
                                    cascade="all, delete-orphan")
        verified_at = Column(DateTime, nullable=False, default=datetime.utcnow)
        created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
        version = Column(Integer, nullable=False, default=1)
        created_by = Column(String(100), nullable=False, default="Сайт")
        updated_by = Column(String(100), nullable=False, default="Сайт")
        created_via = Column(String(16), nullable=False, default="website")

    class RevisionCrossOffer(site.Base):
        __tablename__ = "revision_cross_offers"
        id = Column(Integer, primary_key=True)
        revision_id = Column(Integer, ForeignKey("revision_parts.id", ondelete="CASCADE"), index=True, nullable=False)
        code = Column(String(255), nullable=False)
        code_key = Column(String(255), nullable=False, unique=True)
        price_usd = Column(Numeric(12, 2), nullable=False)

    class RevisionOperation(site.Base):
        """A committed request can be retried without counting the same units twice."""
        __tablename__ = "revision_operations"
        request_id = Column(String(36), primary_key=True)
        request_hash = Column(String(64), nullable=False)
        part_id = Column(Integer, nullable=False)
        actor = Column(String(100), nullable=False, default="Сайт")
        action = Column(String(16), nullable=False, default="create")
        qty_delta = Column(Integer, nullable=False, default=0)
        qty_after = Column(Integer, nullable=False, default=0)
        created_at = Column(DateTime, nullable=False, default=datetime.utcnow)

    def photos(value):
        # Keep local upload URLs and ordinary web image URLs; never executable schemes.
        return list(dict.fromkeys(url for url in site.parse_media_urls(value)
                                 if url.startswith(("/uploads/", "https://", "http://"))))[:30]

    def card(row, source="revision"):
        gallery = photos(getattr(row, "showcase_photo_urls", "")) + photos(row.photo_urls)
        gallery = list(dict.fromkeys(gallery))
        warehouse = (row.warehouse.name if source == "part" and row.warehouse else "")
        return {
            "id": row.id, "source": source, "part_number": row.part_number,
            "name": row.name, "brand": row.brand, "barcode": row.barcode,
            "producer_type": row.producer_type, "description": row.description,
            "part_condition": site.part_condition_code(row),
            "price_usd": str(row.price_usd or 0), "qty": int(getattr(row, "qty", 0) or 0),
            "warehouse_name": getattr(row, "warehouse_name", warehouse),
            "location": getattr(row, "location", getattr(row, "storage_location", "")), "photo_urls": gallery,
            "youtube_url": row.youtube_url,
            "cross_numbers": (row.cross_numbers if source == "revision" else
                              "\n".join(site.template_cross_numbers(row)) if source == "template" else ""),
            "guaranteed": source == "revision" and bool(row.guaranteed),
            "cross_offers": [{"code": offer.code, "price_usd": str(offer.price_usd)} for offer in row.cross_offers]
                            if source == "revision" and row.guaranteed else [],
            "verified_at": row.verified_at.isoformat() + "Z" if source == "revision" else "",
            "verified_label": row.verified_at.replace(tzinfo=timezone.utc).astimezone(ZoneInfo("Europe/Kyiv")).strftime("%d.%m.%Y %H:%M") if source == "revision" else "",
            "version": row.version if source == "revision" else None,
            "label": "Перевірена наявність" if source == "revision" else "Основна база",
            "created_by": row.created_by if source == "revision" else "",
            "updated_by": row.updated_by if source == "revision" else "",
            "created_via": row.created_via if source == "revision" else "",
        }

    def error(message, status=400, **extra):
        return jsonify(ok=False, error=message, **extra), status

    def valid_token(allow_form=False):
        if getattr(g, "native_revision_authorized", False):
            return True
        token = request.headers.get("X-Revision-Token", "") or (request.form.get("revision_token", "") if allow_form else "")
        expected = session.get("revision_token", "")
        return bool(token and expected and secrets.compare_digest(token, expected))

    def ensure_barcode(db, row):
        if (row.barcode or "").strip():
            return
        db.flush()
        if db.get_bind().dialect.name == "postgresql":
            # Serialize allocation across different articles and legacy print requests.
            db.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": 726576660001})
        models = (RevisionPart, site.Part, site.PartTemplate, site.ReceivingDraftItem, site.TransitOrder)
        # Revision labels have their own EAN-8 range, separate from stock and transit.
        for offset in range(2_000_000):
            value = site.barcode_from_numeric_id(8_000_000 + (row.id + offset) % 2_000_000)
            if not any(db.query(model.id).filter(model.barcode == value).first() for model in models):
                row.barcode = value
                return
        raise RuntimeError("Вичерпано діапазон штрихкодів ревізії.")

    @site.app.route("/admin/revision/<int:card_id>/labels", methods=["POST"])
    @site.admin_required
    def inventory_revision_print_labels(card_id):
        if not valid_token(allow_form=True):
            return error("Сесію оновлено. Перезавантажте сторінку.", 403)
        raw_qty = request.form.get("label_qty", "").strip()
        if not re.fullmatch(r"[0-9]{1,4}", raw_qty) or not 1 <= int(raw_qty) <= 1000:
            return error("Вкажіть цілу кількість етикеток від 1 до 1000.")
        with site.SessionLocal() as db:
            site.lock_revision_publication(db, card_id)
            row = db.query(RevisionPart).filter_by(id=card_id).with_for_update().first()
            if not row:
                return error("Картку ревізії не знайдено.", 404)
            ensure_barcode(db, row)
            site.publish_revision_part(db, row)
            label = site.build_print_label(headline=row.part_number, title=row.name,
                                          description=row.description, barcode=row.barcode,
                                          context=row.warehouse_name)
            db.commit()
            response = site.app.make_response(render_template("print_labels.html", labels=[label] * int(raw_qty)))
            response.headers["Cache-Control"] = "no-store"
            return response

    def matches(column, query):
        escaped = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        raw = column.ilike(f"%{escaped}%", escape="\\")
        key = number_key(query)
        if not key:
            return raw
        compact = func.upper(column)
        for symbol in (" ", "-", ".", "/", "_"):
            compact = func.replace(compact, symbol, "")
        return or_(raw, compact.like(f"%{key}%"))

    def revision_price_fields(row):
        return {"id": row.id, "brand": (row.brand or "").strip(), "code": row.part_number,
                "price": row.price_usd, "qty": row.qty, "in_stock": row.qty > 0, "deleted": False,
                "used": site.part_condition_code(row) == "USED", "name": row.name}

    def expand_offers(row, record):
        if not row.guaranteed:
            return [record]
        master = {**record, "exact_sku": True, "shared_stock": True, "revision_id": row.id}
        return [master, *[{**master, "id": f"cross-{offer.id}", "code": offer.code,
                           "price": offer.price_usd, "cross_numbers": [row.part_number], "cross_offer": True}
                          for offer in row.cross_offers]]

    def offer_prices(row):
        return {offer.code_key: offer.price_usd for offer in row.cross_offers} if row else {}

    def priced_cross_numbers(payload):
        if not isinstance(payload, list) or len(payload) > 100:
            raise ValueError("Можна додати до 100 крос-номерів.")
        result = {}
        for entry in payload:
            if not isinstance(entry, dict) or not isinstance(entry.get("code"), str):
                raise ValueError("Вкажіть крос-номер і його ціну.")
            code = unicodedata.normalize("NFKC", entry["code"].strip()).upper()
            key = number_key(code)
            if not key or len(code) > 255 or any(char in code for char in "\r\n\t"):
                raise ValueError("Вкажіть коректний крос-номер до 255 символів.")
            if key in result:
                raise ValueError(f"Крос-номер {code} додано двічі.")
            try:
                price = Decimal(str(entry.get("price_usd", "")).strip().replace(",", "."))
                if not price.is_finite() or not 0 < price <= Decimal("9999999999.99") or price.as_tuple().exponent < -2:
                    raise InvalidOperation
            except InvalidOperation:
                raise ValueError(f"Вкажіть ціну для {code} у USD, більшу за нуль, із точністю до сотих.") from None
            result[key] = (code, price)
        return result

    def check_offer_codes(db, target, main_key, changes, guaranteed):
        current_id = target.id if target else 0
        affected = set(changes) | {main_key}
        if main_key in changes:
            raise ValueError("Основний номер уже має власну ціну. Приберіть його зі списку крос-номерів.")
        conflicting_offer = db.query(RevisionCrossOffer).filter(RevisionCrossOffer.code_key.in_(affected),
                                                                RevisionCrossOffer.revision_id != current_id).first()
        if conflicting_offer:
            raise ValueError(f"Номер {conflicting_offer.code} уже належить іншій картці гарантованої наявності.")
        main_keys = affected if guaranteed else set(changes)
        conflicting_card = db.query(RevisionPart).filter(RevisionPart.part_key.in_(main_keys or {main_key}),
                                                         RevisionPart.id != current_id)
        if not main_keys:
            conflicting_card = conflicting_card.filter(RevisionPart.guaranteed.is_(True))
        row = conflicting_card.first()
        if row:
            raise ValueError(f"Номер {row.part_number} уже є основним в іншій картці ревізії.")
        if changes:
            clash = next((code for (code,) in db.query(site.Part.part_number).filter(
                site.Part.is_deleted.is_(False), site.Part.qty > 0)
                          if number_key(code) in changes), None)
            if clash:
                raise ValueError(f"Номер {clash} уже має власний складський залишок. Спочатку звірте ці позиції.")

    def revision_quality_issues(db):
        rows = db.query(RevisionPart).order_by(desc(RevisionPart.verified_at), desc(RevisionPart.id)).all()
        _, blocked = review_download_records(offer for row in rows if row.qty > 0
                                             for offer in expand_offers(row, revision_price_fields(row)))
        export_errors = {}
        for item in blocked:
            identifier = item.get("revision_id", item["id"])
            message = item["error"] if item["id"] == identifier else f'{item["code"]} · {item["error"]}'
            export_errors.setdefault(identifier, []).append(message)
        missing_fields = {
            "part_number": "Не вказано артикул товару.",
            "brand": "Не вказано виробника товару.",
            "name": "Не вказано назву товару.",
            "description": "Не заповнено опис.",
            "location": "Не вказано місце на складі.",
        }
        result = []
        for row in rows:
            notes = [message for field, message in missing_fields.items() if not (getattr(row, field) or "").strip()]
            invalid_price = not row.price_usd.is_finite() or row.price_usd <= 0
            if invalid_price:
                notes.append("Ціна має бути більшою за 0 USD.")
            if not photos(row.photo_urls):
                notes.append("Немає фото.")
            errors = export_errors.get(row.id, [])
            notes[:0] = [message for message in errors if message not in notes and
                         not (invalid_price and message.startswith("Некоректна ціна"))]
            if notes:
                result.append((row, notes, bool(errors)))
        return sorted(result, key=lambda item: not item[2])

    @site.app.route("/admin/revision")
    @site.admin_required
    def admin_inventory_revision():
        mobile = request.args.get("client") == "android"
        if mobile:
            supplied_user = request.headers.get("X-Revision-User", "")
            if supplied_user:
                username = " ".join(unicodedata.normalize("NFKC", unquote(supplied_user)).split())
                if not username or len(username) > 100:
                    return error("Вкажіть користувача в налаштуваннях додатка (до 100 символів).")
                session["revision_mobile_user"] = username
            if not session.get("revision_mobile_user"):
                return error("Вкажіть користувача в налаштуваннях додатка та відкрийте ревізію ще раз.")
        else:
            session.pop("revision_mobile_user", None)
        session.setdefault("revision_token", secrets.token_urlsafe(32))
        with site.SessionLocal() as db:
            issues_tab = request.args.get("tab") == "issues"
            guaranteed_tab = request.args.get("tab") == "guaranteed"
            export_filter = request.args.get("filter") == "avtopro"
            page = max(request.args.get("page", 1, type=int) or 1, 1)
            if issues_tab:
                issues = revision_quality_issues(db)
                blocked_count = sum(blocked for _, _, blocked in issues)
                filtered = [item for item in issues if item[2]] if export_filter else issues
                pages = max((len(filtered) + 49) // 50, 1)
                page = min(page, pages)
                cards = [{**card(row), "issues": notes, "blocks_avtopro": blocked}
                         for row, notes, blocked in filtered[(page - 1) * 50:page * 50]]
                return render_template("admin_inventory_revision.html", cards=cards, page=page, pages=pages,
                                       issues_tab=True, issues_count=len(issues), blocked_count=blocked_count,
                                       export_filter=export_filter, is_mobile_revision=mobile,
                                       revision_token=session["revision_token"],
                                       revision_actor=session.get("revision_mobile_user") or "Сайт")
            stock_scope = db.query(RevisionPart)
            if guaranteed_tab:
                stock_scope = stock_scope.filter(RevisionPart.guaranteed.is_(True))
            total, units, verified_value = stock_scope.with_entities(
                func.count(RevisionPart.id),
                func.coalesce(func.sum(RevisionPart.qty), 0),
                func.coalesce(func.sum(RevisionPart.price_usd * RevisionPart.qty), 0),
            ).one()
            stock = (
                db.query(site.Part.price_usd, site.Warehouse.markup_percent, func.sum(site.Part.qty))
                .select_from(site.Part)
                .join(site.Warehouse, site.Part.warehouse_id == site.Warehouse.id)
                .filter(*site.public_stock_conditions())
                .group_by(site.Part.price_usd, site.Warehouse.markup_percent)
            )
            # Published revision stock is already in Part; each warehouse balance is counted once.
            site_value_usd = Decimal("0.00")
            site_value_uah = Decimal("0.00")
            for price, markup, qty in stock:
                site_value_usd += site.retail_price_usd(price, markup) * qty
                site_value_uah += Decimal(site.display_uah(price, markup)) * qty
            pages = max((total + 49) // 50, 1)
            page = min(page, pages)
            edit_id = request.args.get("edit", type=int)
            editing = db.get(RevisionPart, edit_id) if edit_id else None
            if editing and (not guaranteed_tab or editing.guaranteed):
                preceding = stock_scope.filter(or_(RevisionPart.verified_at > editing.verified_at,
                    (RevisionPart.verified_at == editing.verified_at) & (RevisionPart.id > editing.id))).count()
                page = preceding // 50 + 1
            rows = stock_scope.order_by(desc(RevisionPart.verified_at), desc(RevisionPart.id)).offset((page - 1) * 50).limit(50).all()
            feed_warehouse_id = site.revision_warehouse_setting(db, True) if guaranteed_tab else ""
            feed_url = site.avtopro_feed_url(site.get_api_settings_map(db), int(feed_warehouse_id)) if feed_warehouse_id else ""
            response = site.app.make_response(render_template("admin_inventory_revision.html", cards=[card(row) for row in rows],
                                   total=total, units=units, verified_value=verified_value,
                                   site_value_usd=site_value_usd, site_value_uah=site_value_uah,
                                   page=page, pages=pages,
                                   news=db.query(site.NewsFeed).order_by(desc(site.NewsFeed.created_at)).limit(12).all(),
                                   revision_token=session["revision_token"], is_mobile_revision=mobile,
                                   guaranteed_tab=guaranteed_tab,
                                   feed_warehouse_id=feed_warehouse_id, guaranteed_feed_url=feed_url,
                                   feed_form_token=session.setdefault("avtopro_feed_form_token", secrets.token_urlsafe(32)) if feed_warehouse_id else "",
                                   revision_actor=session.get("revision_mobile_user") or "Сайт",
                                   edit_id=edit_id if editing else None))
            if guaranteed_tab:
                response.headers["Cache-Control"] = "no-store"
                response.headers["Referrer-Policy"] = "no-referrer"
            return response

    @site.app.route("/api/mobile/inventory-revision")
    @revision_access
    def native_inventory_revision_list():
        with site.SessionLocal() as db:
            total, units = db.query(func.count(RevisionPart.id), func.coalesce(func.sum(RevisionPart.qty), 0)).one()
            pages = max((total + 49) // 50, 1)
            page = min(max(request.args.get("page", 1, type=int) or 1, 1), pages)
            rows = db.query(RevisionPart).order_by(desc(RevisionPart.verified_at), desc(RevisionPart.id)).offset((page - 1) * 50).limit(50).all()
            return jsonify(ok=True, cards=[card(row) for row in rows], total=total, units=units, page=page, pages=pages, user_name=g.native_revision_actor)

    @site.app.route("/api/mobile/inventory-revision/<int:card_id>")
    @revision_access
    def native_inventory_revision_card(card_id):
        with site.SessionLocal() as db:
            row = db.get(RevisionPart, card_id)
            if not row:
                return error("Картку не знайдено.", 404)
            return jsonify(ok=True, card=card(row))

    @site.app.route("/api/mobile/inventory-revision/search")
    @site.app.route("/admin/revision/search")
    @revision_access
    def inventory_revision_search():
        query = request.args.get("q", "").strip()[:255]
        if len(query) < 3:
            return jsonify(ok=True, revision=[], catalog=[])
        with site.SessionLocal() as db:
            revision = db.query(RevisionPart).filter(or_(matches(RevisionPart.part_number, query),
                RevisionPart.barcode == query, RevisionPart.cross_offers.any(matches(RevisionCrossOffer.code, query))))
            if request.args.get("scope") == "guaranteed":
                revision = revision.order_by(desc(RevisionPart.guaranteed), RevisionPart.id)
            revision = revision.limit(20).all()
            templates = db.query(site.PartTemplate).filter(or_(matches(site.PartTemplate.part_number, query),
                site.PartTemplate.barcode == query)).order_by(site.PartTemplate.part_number, site.PartTemplate.id).limit(25).all()
            catalog = [card(row, "template") for row in templates]
            # The "all products" view also contains legacy articles that have no
            # master card yet. Use one representative per article, never per warehouse.
            has_master = db.query(site.PartTemplate.id).filter(func.upper(site.PartTemplate.part_number) == func.upper(site.Part.part_number)).exists()
            legacy_ids = db.query(func.min(site.Part.id)).filter(site.Part.is_deleted.is_(False), ~has_master,
                ~site.Part.revision_publication.has(),
                or_(matches(site.Part.part_number, query), site.Part.barcode == query)).group_by(func.upper(site.Part.part_number)).limit(25).subquery()
            legacy = db.query(site.Part).filter(site.Part.id.in_(select(legacy_ids.c[0]))).all()
            catalog += [card(row, "catalog") for row in legacy]
            catalog.sort(key=lambda item: (number_key(item["part_number"]) != number_key(query), item["part_number"]))
            return jsonify(ok=True, revision=[card(row) for row in revision], catalog=catalog[:25])

    def validate(payload, updating):
        values = {}
        for field, limit in {"part_number": 255, "name": 500, "brand": 255, "barcode": 255,
                             "producer_type": 32, "description": 20000, "warehouse_name": 255,
                             "location": 255, "youtube_url": 500, "cross_numbers": 5000}.items():
            value = payload.get(field, "")
            if not isinstance(value, str) or len(value.strip()) > limit:
                raise ValueError(f"Некоректне поле {field} (максимум {limit} символів).")
            values[field] = value.strip()
        condition = payload.get("part_condition")
        if condition is not None:
            if not isinstance(condition, str) or (condition and condition not in site.AVTOPRO_CONDITION_FLAGS):
                raise ValueError("Оберіть стан товару: Б/В або Нове.")
            values["avtopro_flag_1"] = site.AVTOPRO_CONDITION_FLAGS.get(condition, "")
        values["part_number"] = unicodedata.normalize("NFKC", values["part_number"]).upper()
        values["part_key"] = number_key(values["part_number"])
        from .storage_locations import clean_location
        values["location"] = clean_location(values["location"])
        if not values["part_key"] or not values["name"] or len(values["part_number"]) > 255:
            raise ValueError("Вкажіть номер та назву товару.")
        qty = str(payload.get("qty", ""))
        if not re.fullmatch(r"\d{1,10}", qty) or not (0 if updating else 1) <= int(qty) <= 2147483647:
            raise ValueError("Вкажіть цілу фактичну кількість: від 0 при редагуванні, від 1 при додаванні.")
        values["qty"] = int(qty)
        try:
            price = Decimal(str(payload.get("price_usd", "0")).replace(",", "."))
            if not price.is_finite() or price < 0 or price > Decimal("9999999999.99") or price.as_tuple().exponent < -2:
                raise InvalidOperation
        except (InvalidOperation, ValueError):
            raise ValueError("Вкажіть ціну від 0, не більше двох знаків після коми.") from None
        values["price_usd"] = price
        gallery = payload.get("photo_urls", [])
        if not isinstance(gallery, list) or len(gallery) > 30 or any(not isinstance(url, str) or len(url) > 2048 for url in gallery):
            raise ValueError("Дозволено до 30 посилань на фото.")
        values["photo_urls"] = json.dumps(photos(gallery), ensure_ascii=False)
        if values["youtube_url"] and not values["youtube_url"].startswith(("https://", "http://")):
            raise ValueError("Некоректне посилання на відео.")
        return values

    @site.app.route("/api/mobile/inventory-revision/photos", methods=["POST"])
    @site.app.route("/admin/revision/photos", methods=["POST"])
    @revision_access
    def inventory_revision_photos():
        if not valid_token():
            return error("Сесію оновлено. Перезавантажте сторінку.", 403)
        if not request.content_length or request.content_length > 20 * 1024 * 1024:
            return error("Завантажуйте не більше 20 МБ фото за один раз.")
        files = request.files.getlist("photos")
        if not 1 <= len(files) <= 30:
            return error("Оберіть від 1 до 30 фото.")
        prepared = []
        for upload in files:
            content = upload.read(10 * 1024 * 1024 + 1)
            if len(content) > 10 * 1024 * 1024:
                return error("Одне фото має займати не більше 10 МБ.")
            try:
                with Image.open(io.BytesIO(content)) as image:
                    extension = {"JPEG": ".jpg", "PNG": ".png", "WEBP": ".webp"}.get(image.format)
                    if not extension or image.width * image.height > 40000000:
                        raise ValueError
                    image.verify()
            except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError):
                return error("Оберіть коректні фото JPG, PNG або WebP (до 40 мегапікселів).")
            prepared.append((f"revision_{uuid4().hex}{extension}", content))
        for filename, content in prepared:
            (site.UPLOAD_DIR / filename).write_bytes(content)
        return jsonify(ok=True, urls=[f"/uploads/{filename}" for filename, _ in prepared])

    def independent_photos(value):
        urls = []
        for url in photos(value):
            path = site.upload_path_from_url(url)
            if path and path.is_file() and not path.name.startswith("revision_"):
                destination = site.UPLOAD_DIR / f"revision_{uuid4().hex}{path.suffix}"
                shutil.copy2(path, destination)
                url = f"/uploads/{destination.name}"
            urls.append(url)
        return json.dumps(urls, ensure_ascii=False)

    @site.app.route("/api/mobile/inventory-revision/save", methods=["POST"])
    @site.app.route("/admin/revision/save", methods=["POST"])
    @revision_access
    def inventory_revision_save():
        if not valid_token():
            return error("Сесію оновлено. Перезавантажте сторінку.", 403)
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return error("Не вдалося прочитати картку.")
        action = payload.get("action", "create")
        if action not in {"create", "increment", "decrement", "update"}:
            return error("Невідома дія.")
        try:
            request_id = str(UUID(str(payload.get("request_id", ""))))
            values = validate(payload, action == "update")
        except (ValueError, TypeError) as exc:
            return error(str(exc))
        fingerprint = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        actor = getattr(g, "native_revision_actor", None) or session.get("revision_mobile_user") or "Сайт"
        via = "mobile" if getattr(g, "native_revision_authorized", False) or session.get("revision_mobile_user") else "website"
        with site.SessionLocal() as db:
            if action in {"create", "update"} and db.get_bind().dialect.name == "postgresql":
                db.execute(text("SELECT pg_advisory_xact_lock(726576660005)"))
            lock_product_number(db, values["part_number"])
            previous = db.get(RevisionOperation, request_id)
            if previous:
                if previous.request_hash != fingerprint:
                    return error("Цей запит уже використано. Відкрийте картку ще раз.", 409)
                saved = db.get(RevisionPart, previous.part_id)
                if not saved:
                    return error("Картку ревізії видалено.", 404)
                return jsonify(ok=True, card=card(saved), replayed=True)
            target = None
            if action in {"increment", "decrement", "update"}:
                target_id = payload.get("target_id")
                if type(target_id) is not int:
                    return error("Оберіть картку ревізії.")
                site.lock_revision_publication(db, target_id)
                target = db.query(RevisionPart).filter_by(id=target_id).with_for_update().first()
                if not target:
                    return error("Картку ревізії не знайдено.", 404)
                if action in {"increment", "decrement"} and target.part_key != values["part_key"]:
                    return error("Номер товару не збігається з вибраною карткою.")
                if action == "update" and payload.get("version") != target.version:
                    return error("Картку вже змінено. Перезавантажте сторінку та повторіть редагування.", 409)
            guaranteed = bool((target and target.guaranteed) or payload.get("guaranteed") is True)
            old_offers = offer_prices(target)
            changes = None
            if action in {"create", "update"}:
                try:
                    if guaranteed:
                        changes = (priced_cross_numbers(payload["cross_offers"]) if "cross_offers" in payload else
                                   {offer.code_key: (offer.code, offer.price_usd) for offer in target.cross_offers} if target else {})
                    check_offer_codes(db, target, values["part_key"], changes or {}, guaranteed)
                except ValueError as exc:
                    return error(str(exc), 409)
            if not guaranteed and (action == "create" or (action == "update" and target.part_key != values["part_key"])):
                duplicates = db.query(RevisionPart).filter_by(part_key=values["part_key"]).order_by(RevisionPart.id).all()
                if duplicates and payload.get("duplicate_action") != "new_card":
                    return error("Такий товар уже є в ревізії. Додати кількість чи створити нову картку?", 409,
                                 code="duplicate", duplicates=[card(row) for row in duplicates])
            previous_qty = target.qty if target else 0
            previous_price = target.price_usd if target else None
            publication = db.get(site.RevisionPublication, target.id) if target else None
            previous_part = db.get(site.Part, publication.part_id) if publication else None
            if action == "create" and not previous_part:
                previous_part = site.find_part_prefill(db, values["part_number"], None)
            if previous_part and not previous_part.is_deleted:
                previous_qty_on_site = site.marketplaces.available(previous_part)
                previous_site_price = previous_part.price_usd
            else:
                previous_qty_on_site, previous_site_price = previous_qty, previous_price
            if action in {"increment", "decrement"}:
                delta = values["qty"] if action == "increment" else -values["qty"]
                if target.qty + delta > 2147483647:
                    return error("Завелика кількість товару.")
                if target.qty + delta < 0:
                    return error(f"У ревізії доступно лише {target.qty} шт.")
                target.qty += delta
                target.location = values["location"]
            else:
                if target is None:
                    target = RevisionPart()
                    target.created_by = actor
                    target.created_via = via
                    db.add(target)
                    previous_qty = 0
                else:
                    previous_qty = target.qty
                    # An empty field must not invalidate previously printed labels.
                    values["barcode"] = values["barcode"] or target.barcode
                values["photo_urls"] = independent_photos(values["photo_urls"])
                for field, value in values.items():
                    setattr(target, field, value)
                if guaranteed:
                    target.guaranteed = True
                    existing = {offer.code_key: offer for offer in target.cross_offers}
                    for key, offer in existing.items():
                        if key not in changes:
                            target.cross_offers.remove(offer)
                    for key, (code, price) in changes.items():
                        offer = existing.get(key)
                        if offer is None:
                            offer = RevisionCrossOffer(code_key=key)
                            target.cross_offers.append(offer)
                        offer.code, offer.price_usd = code, price
                    target.cross_numbers = "\n".join(code for code, _ in changes.values())
            target.verified_at = datetime.utcnow()
            target.updated_by = actor
            target.version = (target.version or 0) + 1
            db.flush()
            ensure_barcode(db, target)
            part = site.publish_revision_part(db, target)
            site.marketplaces.queue_product_change(db, part, before_qty=previous_qty_on_site, before_price=previous_site_price,
                                                    cross_prices=(old_offers, offer_prices(target)) if target.guaranteed else None)
            if previous_site_price is not None and site.marketplaces.money(part.price_usd) != site.marketplaces.money(previous_site_price):
                site.marketplaces.notify_price_change(db, part, previous_site_price, before_qty=previous_qty_on_site, context="Ревізія")
            else:
                site.queue_part_inventory_change(db, part, previous_qty_on_site, context_label="Ревізія")
            if changes is not None:
                for key, (code, price) in changes.items():
                    if key in old_offers and old_offers[key] != price:
                        site.queue_telegram_message(db, f"Ревізія · {part.part_number}\n{code} · {part.name}\n"
                                                    f"Ціна: ${old_offers[key]:.2f} → ${price:.2f}")
            db.add(RevisionOperation(request_id=request_id, request_hash=fingerprint, part_id=target.id,
                                     actor=actor, action=action, qty_delta=target.qty - previous_qty, qty_after=target.qty))
            try:
                db.commit()
            except IntegrityError:
                db.rollback()
                previous = db.get(RevisionOperation, request_id)
                if previous and previous.request_hash == fingerprint:
                    saved = db.get(RevisionPart, previous.part_id)
                    if not saved:
                        return error("Картку ревізії видалено.", 404)
                    return jsonify(ok=True, card=card(saved), replayed=True)
                raise
            return jsonify(ok=True, card=card(target), warehouse_id=part.warehouse_id)

    @site.app.route("/api/mobile/inventory-revision/export")
    @site.app.route("/admin/revision/export")
    @revision_access
    def inventory_revision_export():
        output = io.StringIO(newline="")
        writer = csv.writer(output, delimiter=";")
        fields = ["id", "part_number", "name", "brand", "producer_type", "barcode", "qty", "price_usd",
                  "warehouse_name", "location", "description", "photo_urls", "youtube_url", "cross_numbers", "verified_at",
                  "created_by", "updated_by", "created_via"]
        guaranteed_scope = request.args.get("scope") == "guaranteed"
        extra_fields = ["main_part_number"] if guaranteed_scope else []
        writer.writerow(fields + ["label", "Стан"] + extra_fields)
        with site.SessionLocal() as db:
            query = db.query(RevisionPart)
            if guaranteed_scope:
                query = query.filter(RevisionPart.guaranteed.is_(True))
            for row in query.order_by(RevisionPart.id).yield_per(500):
                for offer in expand_offers(row, revision_price_fields(row)):
                    overrides = {"part_number": offer["code"], "price_usd": format(offer["price"], ".2f")}
                    values = [overrides[field] if field in overrides else str(getattr(row, field)) for field in fields]
                    values += ["Гарантована наявність" if row.guaranteed else "Перевірена наявність",
                               site.warehouse_condition_label(row)]
                    if guaranteed_scope:
                        values.append(row.part_number)
                    # Text remains text when this file is opened in a spreadsheet.
                    writer.writerow(["'" + value if value.lstrip().startswith(("=", "+", "-", "@")) else value for value in values])
        return Response("\ufeff" + output.getvalue(), mimetype="text/csv; charset=utf-8",
                        headers={"Content-Disposition": 'attachment; filename="verified-inventory.csv"',
                                 "Cache-Control": "no-store"})

    def revision_export_records(db, include_zero=False, *, guaranteed_only=False):
        query = db.query(RevisionPart)
        if guaranteed_only:
            query = query.filter(RevisionPart.guaranteed.is_(True))
        if not include_zero:
            query = query.filter(RevisionPart.qty > 0)
        rows = query.order_by(RevisionPart.id).all()
        # Fill a missing manufacturer only when the original catalog has one unambiguous value.
        # This is read-only: counted cards and their independent prices are never overwritten.
        missing = {row.part_key for row in rows if not (row.brand or "").strip()}
        candidates = {}
        if missing:
            sources = list(db.query(site.PartTemplate.part_number, site.PartTemplate.brand))
            from .revision_publication import MOVED_NOTE_PREFIX
            sources += [(code, exported or brand) for code, exported, brand in db.query(
                site.Part.part_number, site.Part.brand_export, site.Part.brand).filter(or_(
                    site.Part.is_deleted.is_(False), site.Part.stock_check_note.startswith(MOVED_NOTE_PREFIX)))]
            for code, brand in sources:
                key, brand = number_key(code or ""), (brand or "").strip()
                if key in missing and brand:
                    candidates.setdefault(key, {}).setdefault(brand.casefold(), brand)
        inferred = {key: next(iter(values.values())) for key, values in candidates.items() if len(values) == 1}
        publications = {link.revision_id: link.part_id for link in db.query(site.RevisionPublication)}
        records = []
        for row in rows:
            records.extend(expand_offers(row, {**revision_price_fields(row),
                "brand": (row.brand or "").strip() or inferred.get(row.part_key, ""),
                "part_id": publications.get(row.id),
                "cross_numbers": site.normalize_cross_numbers(row.cross_numbers, row.part_number),
                "photos": [site.absolute_public_url(url) for url in photos(row.photo_urls)]}))
        return records

    @site.app.route("/api/mobile/inventory-revision/export/avtopro")
    @site.app.route("/admin/revision/export/avtopro")
    @revision_access
    def inventory_revision_export_avtopro():
        guaranteed_scope = request.args.get("scope") == "guaranteed"
        with site.SessionLocal() as db:
            records = revision_export_records(db, guaranteed_only=guaranteed_scope)
            ready, issues = review_download_records(records)
            if not ready or (issues and request.args.get("ready") != "1"):
                if getattr(g, "native_revision_authorized", False):
                    response = jsonify(ok=False, error="export_validation", ready_count=len(ready),
                        issues=[{"id": row.get("revision_id", row["id"]), "part_number": row["code"], "error": row["error"]} for row in issues])
                    response.status_code = 422
                else:
                    response = site.app.make_response(render_template("revision_export_review.html",
                        issues=issues, ready_count=len(ready), total_count=len(records), guaranteed_scope=guaranteed_scope))
                response.headers["Cache-Control"] = "no-store"
                return response
            payload, count = build_download_csv(ready)
        return Response(payload, content_type="text/csv; charset=utf-8",
                        headers={"Content-Disposition": 'attachment; filename="revision-avtopro.csv"',
                                 "Cache-Control": "no-store", "X-Product-Count": str(count),
                                 "X-Skipped-Card-Count": str(len(issues))})

    from .prom_revision_export import register_prom_revision_export
    register_prom_revision_export(site, revision_access, valid_token, revision_export_records)
    site.serialize_revision_card = card
    site.RevisionCrossOffer = RevisionCrossOffer
    site.expand_revision_offers = expand_offers
    return RevisionPart, RevisionOperation
