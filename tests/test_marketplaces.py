"""Inventory and integration regressions against disposable SQLite and a fake Prom."""
import copy
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock, patch
from uuid import uuid4

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import app.app as site
from app import marketplaces as mp
from app import order_tracking as tracking
from app.prom_api import PromClient, PromError, money, quantity
from app.server_secrets import session_secret


class FakeProm:
    def __init__(self, products=None, orders=None):
        self.products = {str(row["id"]): copy.deepcopy(row) for row in (products or [])}
        self.orders = orders or []
        self.writes = []
        self.price_writes = []

    def pages(self, resource, **params):
        return iter(copy.deepcopy(list(self.products.values()) if resource == "products" else self.orders))

    def product(self, identifier):
        return copy.deepcopy(self.products[str(identifier)])

    def stock(self, identifier, qty):
        self.writes.append((str(identifier), qty))
        row = self.products[str(identifier)]
        row.update(quantity_in_stock=qty, presence="available" if qty else "not_available")
        return True

    def edit_product(self, identifier, *, qty=None, price=None):
        if qty is not None:
            self.stock(identifier, qty)
        if price is not None:
            self.price_writes.append((str(identifier), price))
            self.products[str(identifier)]["price"] = price
        return True

    def close(self):
        pass


class MarketplaceTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        site.Base.metadata.create_all(self.engine)
        self.sessions = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.patch = patch.object(site, "SessionLocal", self.sessions)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.addCleanup(self.engine.dispose)
        self.addCleanup(patch.stopall)
        self.old_secret = site.app.secret_key
        site.app.secret_key = "test-marketplaces-secret-key-at-least-32"
        self.addCleanup(setattr, site.app, "secret_key", self.old_secret)
        site.app.config["TESTING"] = True
        patch.object(site, "track_daily_guest_visit").start()
        patch.object(site, "queue_part_inventory_change").start()
        self.client = site.app.test_client()
        self.start = datetime.utcnow() - timedelta(minutes=10)
        with self.sessions.begin() as db:
            db.add_all([site.Warehouse(id=1, name="Основний"), site.Warehouse(id=2, name="Інший")])
            db.add_all([site.Part(id=1, warehouse_id=1, part_number="OEM-01", name="Запчастина", qty=3,
                                in_stock=True, price_usd=10),
                        site.Part(id=2, warehouse_id=1, part_number="DUP", name="Дубль", qty=1, in_stock=True),
                        site.Part(id=3, warehouse_id=2, part_number="DUP", name="Дубль", qty=1, in_stock=True)])
            mp.put(db, "prom_started_at", self.start.isoformat())
            mp.put(db, "prom_connected", "1")
        self.remote = {"id": 3244000001, "external_id": "640442898363528", "sku": "OEM-01",
                       "name": "Запчастина Prom", "quantity_in_stock": 3, "price": 415,
                       "currency": "UAH", "presence": "available", "status": "on_display"}
        self.fake = FakeProm([self.remote])
        with self.sessions() as db:
            mp.catalog(db, self.fake, datetime.utcnow(), full=True)

    def raw(self, **overrides):
        row = {"id": 437000001, "date_created": (self.start + timedelta(minutes=1)).isoformat(),
               "date_modified": datetime.utcnow().isoformat(), "status": "pending", "status_name": "Нове",
               "client_first_name": "Тест", "client_last_name": "Покупець", "phone": "TEST_PHONE",
               "delivery_address": "Тестова адреса", "delivery_option": {"id": 1, "name": "Нова пошта"},
               "delivery_provider_data": {"provider": "nova_poshta", "recipient_warehouse_id": "abc"},
               "full_price": "4\u00a0416 грн", "products": [{"id": self.remote["id"],
                "sku": "OEM-01", "name": "Запчастина", "quantity": 1.0, "price": "4\u00a0416 грн"}]}
        row.update(overrides)
        return row

    def part_qty(self):
        with self.sessions() as db:
            return db.get(site.Part, 1).qty

    def process(self, row, **kwargs):
        with self.sessions() as db:
            return mp.process_order(db, row, **kwargs)

    def login(self):
        with self.client.session_transaction() as state:
            state["admin_auth"] = True

    def post(self, action, **fields):
        self.login()
        self.client.get("/admin/marketplaces?tab=prom")
        with self.client.session_transaction() as state:
            csrf = state["marketplace_csrf"]
        return self.client.post("/admin/marketplaces?tab=prom", data={"action": action, "csrf_token": csrf, **fields})

    def test_money_uses_uah_and_accepts_real_prom_format_without_truncation(self):
        self.assertEqual(money("4\u00a0416 грн"), Decimal("4416.00"))
        self.assertEqual(money("184,35 грн"), Decimal("184.35"))
        for value in ["NaN", "Infinity", "-5", "150 USD"]:
            with self.assertRaises(PromError):
                money(value)
        self.assertEqual(quantity(1.0), 1)
        for value in [1.5, -1, "nan", None]:
            with self.assertRaises(PromError):
                quantity(value)

    def test_product_update_confirms_stock_and_price_in_existing_currency(self):
        with self.sessions.begin() as db:
            part = db.get(site.Part, 1)
            part.qty, part.price_usd = 5, Decimal("12")
            mp.queue_product_change(db, part, before_qty=3, before_price=10)
        with self.sessions() as db:
            self.assertEqual(mp.sync_product_changes(db, self.fake, datetime.utcnow()), 1)
            self.assertEqual(db.query(mp.MODELS.ProductChange).count(), 0)
        self.assertEqual(self.fake.writes, [(str(self.remote["id"]), 5)])
        self.assertEqual(self.fake.price_writes, [(str(self.remote["id"]), Decimal("498.00"))])

    def test_prom_alias_and_main_share_stock_but_price_changes_target_the_offer(self):
        self.login()
        with self.client.session_transaction() as session:
            session["revision_token"] = "test-revision"
        def save(data, **values):
            return self.client.post("/admin/revision/save", headers={"X-Revision-Token": "test-revision"},
                                    json={**data, "request_id": str(uuid4()), **values})

        created = save({"guaranteed": True, "part_number": "OEM-01", "name": "Запчастина", "brand": "VAG",
                        "price_usd": "10", "qty": "3", "location": "A1",
                        "cross_offers": [{"code": "CROSS-01", "price_usd": "20"}]})
        self.assertEqual(created.status_code, 200, created.text)
        card = created.json["card"]
        alias_id = str(self.remote["id"] + 1)
        self.fake.products[alias_id] = {**self.remote, "id": int(alias_id), "sku": "CROSS-01", "price": 830}
        with self.sessions() as db:
            mp.catalog(db, self.fake, datetime.utcnow(), full=True)
            links = db.query(mp.MODELS.Link).all()
            self.assertEqual({link.part_id for link in links}, {1})
        updated = save(card, action="update", target_id=card["id"], qty="2", price_usd="15",
                       cross_offers=[{"code": "CROSS-01", "price_usd": "25"}])
        self.assertEqual(updated.status_code, 200, updated.text)
        with self.sessions() as db:
            self.assertEqual(mp.sync_product_changes(db, self.fake, datetime.utcnow()), 2)
        self.assertEqual(self.fake.writes, [(str(self.remote["id"]), 2), (alias_id, 2)])
        self.assertEqual(self.fake.price_writes,
                         [(str(self.remote["id"]), Decimal("622.50")), (alias_id, Decimal("1037.50"))])
        card = updated.json["card"]
        removed = save(card, action="update", target_id=card["id"], cross_offers=[])
        self.assertEqual(removed.status_code, 200, removed.text)
        with self.sessions() as db:
            self.assertEqual(mp.sync_product_changes(db, self.fake, datetime.utcnow()), 1)
        self.assertEqual(self.fake.writes[-1], (alias_id, 0))
        self.assertEqual(self.part_qty(), 2)

    def test_price_conflict_does_not_block_stock(self):
        with self.sessions.begin() as db:
            part = db.get(site.Part, 1)
            part.qty, part.price_usd = 0, Decimal("12")
            part.in_stock = False
            mp.queue_product_change(db, part, before_qty=3, before_price=10)
        self.fake.products[str(self.remote["id"])]["price"] = 475
        with self.sessions() as db:
            mp.sync_product_changes(db, self.fake, datetime.utcnow())
            entry = db.query(mp.MODELS.ProductChange).one()
            self.assertIsNone(entry.previous_qty)
            self.assertEqual(entry.price_usd, Decimal("12.00"))
        self.assertEqual(self.fake.writes, [(str(self.remote["id"]), 0)])
        self.assertEqual(self.fake.price_writes, [])

    def test_deletion_notification_and_prom_job_survive_site_card_removal(self):
        with self.sessions.begin() as db, patch.object(site, "queue_telegram_message") as notify:
            site.delete_master_card_everywhere(db, "OEM-01", include_revision=True)
            self.assertIn("OEM-01", notify.call_args.args[1])
            self.assertIn("3 → 0 шт.", notify.call_args.args[1])
        now = datetime.utcnow()
        with self.sessions() as db:
            self.assertIsNone(db.get(site.Part, 1))
            self.assertIsNone(db.query(mp.MODELS.Link).one().part_id)
            with patch.object(self.fake, "edit_product", side_effect=PromError("Недоступно")):
                self.assertEqual(mp.sync_product_changes(db, self.fake, now), 0)
            self.assertEqual(db.query(mp.MODELS.ProductChange).one().attempts, 1)
            self.assertEqual(mp.sync_product_changes(db, self.fake, now + timedelta(minutes=3)), 1)
            self.assertEqual(db.query(mp.MODELS.ProductChange).count(), 0)
        self.assertEqual(self.fake.product(self.remote["id"])["presence"], "not_available")
        self.assertEqual(self.fake.writes, [(str(self.remote["id"]), 0)])

    def test_new_order_reserves_exactly_once_and_keeps_original_uah_total(self):
        row = self.raw()
        self.assertEqual(self.process(row), "created")
        self.assertEqual(self.part_qty(), 2)
        self.assertEqual(self.process(row), "unchanged")
        self.assertEqual(self.part_qty(), 2)
        with self.sessions() as db:
            state = db.query(mp.MODELS.OrderState).one()
            order = db.get(site.Order, state.order_id)
            self.assertEqual(state.total_uah, Decimal("4416.00"))
            self.assertNotEqual(order.total_usd, state.total_uah)
            self.assertTrue(order.stock_reserved)
            self.assertEqual(order.items[0].part_id, 1)
            self.assertEqual(db.query(mp.MODELS.Event).filter_by(notify=True).count(), 1)

    def test_prom_order_with_new_waybill_is_shipped_even_if_prom_still_reports_received(self):
        row = self.raw(status="received")
        self.assertEqual(self.process(row), "created")
        with self.sessions() as db:
            self.assertEqual(db.query(site.Order).one().status, "processing")
        row["delivery_provider_data"]["declaration_number"] = "20450000000001"
        row["date_modified"] = (datetime.utcnow() + timedelta(seconds=1)).isoformat()
        self.assertEqual(self.process(row), "updated")
        self.assertEqual(self.process(row), "unchanged")
        with self.sessions() as db:
            order = db.query(site.Order).one()
            self.assertEqual((order.status, order.ttn, order.external_status),
                             ("shipped", "20450000000001", "received"))
            self.assertTrue(order.stock_reserved)
        self.assertEqual(self.part_qty(), 2)

    def submit_waybill(self, number, *, authenticated_form=True):
        self.login()
        self.client.get("/admin/orders")
        with self.client.session_transaction() as state:
            token = state["marketplace_csrf"] if authenticated_form else "invalid"
        return self.client.post("/admin/orders/1/update", data={"ttn": number, "csrf_token": token})

    def test_admin_waybill_retries_and_verifies_without_duplicate_writes(self):
        old, desired = "20450000000001", "20450000000002"
        row = self.raw(status="received")
        row["delivery_provider_data"]["declaration_number"] = old
        self.assertEqual(self.process(row), "created")
        self.assertEqual(self.submit_waybill(desired, authenticated_form=False).status_code, 403)
        self.assertEqual(self.submit_waybill(desired).status_code, 302)
        self.assertEqual(self.submit_waybill(desired).status_code, 302)
        self.assertIn("ТТН очікує передачі на Prom", self.client.get("/admin/orders?selected=1").text)

        first_run = datetime.utcnow() + timedelta(seconds=1)
        row["date_modified"] = first_run.isoformat()
        self.process(row)
        with self.sessions() as db:
            self.assertEqual(db.get(site.Order, 1).ttn, desired)
            self.assertEqual(db.get(mp.MODELS.Waybill, 1).previous_number, old)
            self.assertEqual(db.query(mp.MODELS.Waybill).count(), 1)

        transport = Mock()
        transport.request.side_effect = [
            Mock(status_code=503),
            Mock(status_code=200, **{"json.return_value": {"order": copy.deepcopy(row)}}),
            Mock(status_code=200, **{"json.return_value": {"status": "success"}}),
            Mock(status_code=200, **{"json.return_value": {"order": copy.deepcopy(row)}}),
        ]
        client = PromClient("FAKE_TOKEN_FOR_LOCAL_TESTS_123456", transport=transport)
        with patch.object(mp, "PromClient", return_value=client):
            mp.sync_one_waybill(first_run)
            mp.sync_one_waybill(first_run + timedelta(seconds=10))
            self.assertEqual(transport.request.call_count, 1)
            mp.sync_one_waybill(first_run + timedelta(seconds=30))
        with self.sessions() as db:
            job = db.get(mp.MODELS.Waybill, 1)
            self.assertEqual((job.status, job.attempts), ("pending", 2))
            self.assertEqual(db.get(site.Order, 1).ttn, desired)

        confirmed = copy.deepcopy(row)
        confirmed["delivery_provider_data"]["declaration_number"] = desired
        confirmed["date_modified"] = (first_run + timedelta(seconds=85)).isoformat()
        transport.request.side_effect = None
        transport.request.return_value = Mock(status_code=200, **{"json.return_value": {"order": confirmed}})
        with patch.object(mp, "PromClient", return_value=client):
            mp.sync_one_waybill(first_run + timedelta(seconds=90))
            mp.sync_one_waybill(first_run + timedelta(seconds=100))
        writes = [call for call in transport.request.call_args_list if call.args[0] == "POST"]
        self.assertEqual(len(writes), 1)
        self.assertTrue(writes[0].args[1].endswith("/delivery/save_declaration_id"))
        self.assertEqual(writes[0].kwargs["json"], {
            "order_id": row["id"], "declaration_id": desired, "delivery_type": "nova_poshta",
        })
        result = self.client.get("/admin/orders/tracking-status?id=1").json["orders"][0]
        self.assertEqual(result["promWaybill"], {"label": "ТТН передано на Prom", "error": ""})

        # A stale snapshot must not undo a TTN confirmed by a newer readback.
        row["date_modified"] = (first_run + timedelta(seconds=40)).isoformat()
        self.process(row)
        with self.sessions() as db:
            self.assertEqual(db.get(site.Order, 1).ttn, desired)
        row["date_modified"] = (first_run + timedelta(seconds=120)).isoformat()
        self.process(row)
        with self.sessions() as db:
            self.assertEqual(db.get(site.Order, 1).ttn, old)
        self.assertEqual(self.part_qty(), 2)

    def test_waybill_conflict_is_visible_and_never_replaces_prom_number(self):
        self.process(self.raw(status="received"))
        self.assertEqual(self.submit_waybill("20450000000002").status_code, 302)
        remote = self.raw(status="received")
        remote["delivery_provider_data"]["declaration_number"] = "20450000000003"
        client = Mock()
        client.order.return_value = remote
        clock = datetime.utcnow() + timedelta(seconds=1)
        with patch.object(mp, "PromClient", return_value=client):
            mp.sync_one_waybill(clock)
            mp.sync_one_waybill(clock + timedelta(hours=1))
        client.save_waybill.assert_not_called()
        self.assertEqual(client.order.call_count, 1)
        result = self.client.get("/admin/orders/tracking-status?id=1").json["orders"][0]
        self.assertIn("уже інша ТТН", result["promWaybill"]["error"])
        self.assertEqual(result["ttn"], "20450000000002")

    def test_cancelled_waybill_is_never_sent(self):
        self.process(self.raw(status="received"))
        self.assertEqual(self.submit_waybill("20450000000002").status_code, 302)
        with self.sessions.begin() as db:
            db.get(site.Order, 1).status = "cancelled"
        with patch.object(mp, "PromClient") as client:
            mp.sync_one_waybill(datetime.utcnow() + timedelta(seconds=1))
            client.assert_not_called()
        with self.sessions() as db:
            self.assertEqual(db.get(mp.MODELS.Waybill, 1).status, "blocked")

    def test_cancel_releases_only_our_reservation_once(self):
        row = self.raw()
        self.process(row)
        row.update(status="canceled", date_modified=(datetime.utcnow()+timedelta(seconds=1)).isoformat())
        self.process(row)
        self.assertEqual(self.part_qty(), 3)
        self.process(row, retry=True)
        self.assertEqual(self.part_qty(), 3)

    def test_historical_orders_do_not_deduct_and_cancellation_does_not_create_stock(self):
        row = self.raw(date_created=(self.start-timedelta(days=1)).isoformat(), status="received")
        self.process(row)
        self.assertEqual(self.part_qty(), 3)
        row.update(status="canceled", date_modified=(datetime.utcnow()+timedelta(seconds=1)).isoformat())
        self.process(row)
        self.assertEqual(self.part_qty(), 3)
        with self.sessions() as db:
            self.assertEqual(db.query(mp.MODELS.Event).filter_by(notify=True).count(), 0)

    def test_historical_active_order_can_be_explicitly_adopted(self):
        row = self.raw(date_created=(self.start-timedelta(days=1)).isoformat(), status="received")
        self.process(row)
        self.process(row, retry=True, adopt=True)
        self.assertEqual(self.part_qty(), 2)
        self.process(row, retry=True, adopt=True)
        self.assertEqual(self.part_qty(), 2)

    def test_edit_changes_only_delta_and_shortage_rolls_back_old_reserve(self):
        row = self.raw()
        self.process(row)
        row["products"][0]["quantity"] = 2
        row["date_modified"] = (datetime.utcnow()+timedelta(seconds=1)).isoformat()
        self.process(row)
        self.assertEqual(self.part_qty(), 1)
        row["products"][0]["quantity"] = 6
        row["date_modified"] = (datetime.utcnow()+timedelta(seconds=2)).isoformat()
        self.assertEqual(self.process(row), "issue")
        self.assertEqual(self.part_qty(), 1)
        with self.sessions() as db:
            order = db.query(site.Order).one()
            self.assertTrue(order.stock_reserved)
            self.assertEqual(order.items[0].qty, 2)

    def test_shipped_cancel_requires_return_confirmation_on_every_retry(self):
        row = self.raw()
        self.process(row)
        with self.sessions.begin() as db:
            db.query(site.Order).one().status = "shipped"
        row.update(status="canceled", date_modified=(datetime.utcnow()+timedelta(seconds=1)).isoformat())
        self.assertEqual(self.process(row), "issue")
        self.assertEqual(self.part_qty(), 2)
        self.assertEqual(self.process(row, retry=True), "issue")
        self.assertEqual(self.part_qty(), 2)
        self.process(row, retry=True, confirm_return=True)
        self.assertEqual(self.part_qty(), 3)
        self.process(row, retry=True)
        self.assertEqual(self.part_qty(), 3)

    def test_unmapped_or_unreconciled_lines_cannot_use_first_sku_match(self):
        row = self.raw()
        row["products"][0]["id"] = 999
        self.assertEqual(self.process(row), "issue")
        self.assertEqual(self.part_qty(), 3)
        with self.sessions() as db:
            item = db.query(site.OrderItem).one()
            self.assertIsNone(site.find_part_for_order_item(db, item))
        with self.sessions.begin() as db:
            link = db.query(mp.MODELS.Link).one()
            link.stock_ready = False
        row = self.raw(id=437000002)
        self.assertEqual(self.process(row), "issue")
        self.assertEqual(self.part_qty(), 3)

    def test_link_from_delivered_order_is_reused_in_new_prom_orders(self):
        remote_id = 3244000002
        remote = dict(self.remote, id=remote_id, external_id="", sku="PROM-OEM", quantity_in_stock=1)
        self.fake.products[str(remote_id)] = remote
        with self.sessions() as db:
            mp.catalog(db, self.fake, datetime.utcnow(), full=True)
        row = self.raw(delivery_provider_data={"provider": "nova_poshta", "declaration_number": "20450000000001"})
        row["products"][0].update(id=remote_id, sku="PROM-OEM")
        self.assertEqual(self.process(row), "issue")
        self.login()
        page = self.client.get("/admin/orders?group=new")
        self.assertIn("Потрібен складський номер", page.text)
        self.assertIn("PROM-OEM", page.text)
        options = self.client.get("/admin/marketplaces/parts?exact=1&q=D-U-P").json["results"]
        self.assertEqual([option["id"] for option in options], [2, 3])
        self.assertIn("Інший", options[1]["label"])
        with self.client.session_transaction() as state:
            csrf = state["marketplace_csrf"]
        snapshot = {"Number": "20450000000001", "StatusCode": "9", "Status": "Відправлення отримано"}
        with self.sessions.begin() as db, patch.object(site, "np_request", return_value=([snapshot], {"success": True})):
            tracking.refresh(db, db.query(site.Order).all())
        route = "/admin/orders/1/match-prom-product"
        response = self.client.post(route, data={"csrf_token": csrf, "remote_id": remote_id + 1, "part_id": 3})
        self.assertEqual(response.status_code, 302)
        with self.sessions() as db:
            self.assertIsNone(db.query(mp.MODELS.Link).filter_by(remote_id=str(remote_id)).one().part_id)
        response = self.client.post(route, data={"csrf_token": csrf, "remote_id": remote_id, "part_id": 3})
        self.assertIn("group=history", response.location)
        self.assertIn("selected=1", response.location)
        with self.sessions() as db:
            order = db.get(site.Order, 1)
            self.assertEqual(order.status, "done")
            self.assertFalse(order.stock_reserved)
            self.assertEqual(order.items[0].part_id, 3)
            self.assertEqual(db.get(site.Part, 3).qty, 1)
        page = self.client.get(response.location)
        self.assertIn("Складський номер DUP", page.text)
        self.assertNotIn("Потрібен складський номер", page.text)
        row["id"] += 1
        row["products"][0]["sku"] = "PROM-OEM-NEW"
        row["delivery_provider_data"].pop("declaration_number")
        self.assertEqual(self.process(row), "created")
        with self.sessions() as db:
            self.assertEqual(db.get(site.Order, 2).items[0].part_id, 3)
            self.assertEqual(db.get(site.Part, 2).qty, 1)
            self.assertEqual(db.get(site.Part, 3).qty, 0)

    def test_unknown_status_and_fractional_units_are_quarantined(self):
        self.assertEqual(self.process(self.raw(status="custom-status")), "issue")
        row = self.raw(id=437000002)
        row["products"][0]["quantity"] = 1.5
        self.assertEqual(self.process(row), "issue")
        self.assertEqual(self.part_qty(), 3)

    def test_old_snapshot_cannot_reopen_a_canceled_order(self):
        row = self.raw()
        self.process(row)
        canceled = copy.deepcopy(row)
        canceled.update(status="canceled", date_modified=(datetime.utcnow()+timedelta(minutes=1)).isoformat())
        self.process(canceled)
        self.process(row)
        self.assertEqual(self.part_qty(), 3)
        with self.sessions() as db:
            self.assertEqual(db.query(mp.MODELS.OrderState).one().status, "canceled")

    def test_unique_sku_mapping_never_chooses_between_warehouses_or_duplicates(self):
        duplicate = {**self.remote, "id": 3244000002, "sku": "DUP", "quantity_in_stock": 1}
        with self.sessions() as db:
            mp.catalog(db, FakeProm([duplicate]), datetime.utcnow())
            self.assertIsNone(db.query(mp.MODELS.Link).filter_by(remote_id=str(duplicate["id"])).one().part_id)

    def test_zero_stock_and_site_sale_are_written_with_readback(self):
        with self.sessions.begin() as db:
            part = db.get(site.Part, 1)
            part.qty = 0
            part.in_stock = False
        with self.sessions() as db:
            self.assertEqual(mp.sync_stock(db, self.fake), 1)
            link = db.query(mp.MODELS.Link).one()
            self.assertEqual(link.synced_qty, 0)
            self.assertEqual(self.fake.products[link.remote_id]["presence"], "not_available")
            self.assertEqual(mp.sync_stock(db, self.fake), 0)
        self.assertEqual(self.fake.writes, [(str(self.remote["id"]), 0)])

    def test_remote_manual_edit_is_not_silently_overwritten(self):
        self.fake.products[str(self.remote["id"])]["quantity_in_stock"] = 9
        with self.sessions.begin() as db:
            db.query(mp.MODELS.Link).one().remote_qty = 9
        with self.sessions() as db:
            self.assertEqual(mp.sync_stock(db, self.fake), 0)
            self.assertTrue(db.query(mp.MODELS.Link).one().issue)
        self.assertEqual(self.fake.writes, [])
        self.assertEqual(self.part_qty(), 3)

    def test_already_deducted_prom_stock_does_not_double_deduct(self):
        self.process(self.raw())
        self.fake.products[str(self.remote["id"])]["quantity_in_stock"] = 2
        with self.sessions() as db:
            mp.sync_stock(db, self.fake)
        self.assertEqual(self.fake.writes, [])
        self.assertEqual(self.part_qty(), 2)

    def test_bad_order_does_not_block_valid_ones_or_advance_inventory(self):
        invalid = self.raw(full_price="unknown currency")
        valid = self.raw(id=437000002)
        self.fake.orders = [invalid, valid]
        with self.sessions() as db:
            counts = mp.sync_orders(db, self.fake, datetime.utcnow())
            self.assertEqual(counts["issue"], 1)
            self.assertEqual(counts["created"], 1)
            self.assertTrue(mp.setting(db, "prom_orders_cursor"))
        self.assertEqual(self.part_qty(), 2)

    def test_private_pages_and_search_require_admin_and_csrf(self):
        self.assertEqual(self.client.get("/admin/marketplaces").status_code, 302)
        self.assertEqual(self.client.get("/admin/marketplaces/parts?q=OEM").status_code, 302)
        self.login()
        self.assertEqual(self.client.post("/admin/marketplaces", data={"action":"sync"}).status_code, 403)
        for tab in ["overview", "prom", "products", "orders", "journal", "avtopro"]:
            response = self.client.get("/admin/marketplaces?tab=" + tab)
            self.assertEqual(response.status_code, 200, tab)
            self.assertEqual(response.headers["Cache-Control"], "no-store")
        self.assertEqual(self.client.get("/admin/marketplaces/parts?q=OEM").json["results"][0]["id"], 1)

    def test_token_is_encrypted_and_never_rendered_back_to_browser(self):
        secret = "TEST_TOKEN_NOT_A_REAL_CREDENTIAL_12345678"
        fake_client = Mock()
        fake_client.request.return_value = {"products": [], "orders": []}
        with patch.object(mp, "PromClient", return_value=fake_client), patch.object(mp, "kick"):
            self.assertEqual(self.post("connect", prom_token=secret).status_code, 302)
        with self.sessions() as db:
            self.assertNotIn(secret, mp.setting(db, "prom_token"))
            self.assertEqual(mp.token(db), secret)
        self.assertNotIn(secret, self.client.get("/admin/marketplaces?tab=prom").text)

    def test_example_session_secret_uses_persistent_random_encryption_key(self):
        with TemporaryDirectory() as directory, patch.object(site, "BACKUP_DIR", Path(directory)):
            site.app.secret_key = "change-me-to-a-long-random-secret"
            first = mp.cipher()
            encrypted = first.encrypt(b"PRIVATE_FAKE_TOKEN")
            key_file = Path(directory) / ".marketplace-encryption.key"
            original = key_file.read_bytes()
            self.assertEqual(mp.cipher().decrypt(encrypted), b"PRIVATE_FAKE_TOKEN")
            self.assertEqual(key_file.read_bytes(), original)
            self.assertNotIn(b"PRIVATE_FAKE_TOKEN", original)
            key_file.write_bytes(b"invalid-key")
            with self.assertRaises(PromError):
                mp.cipher()
            self.assertEqual(key_file.read_bytes(), b"invalid-key")

    def test_production_example_session_secret_is_replaced_once_and_retained(self):
        with TemporaryDirectory() as directory:
            example = "change-me-to-a-long-random-secret"
            created = session_secret(example, directory, production=True)
            self.assertGreaterEqual(len(created), 40)
            self.assertNotEqual(created, example)
            self.assertEqual(session_secret(example, directory, production=True), created)
            self.assertEqual(session_secret("strong-existing-secret-at-least-32", directory, production=True),
                             "strong-existing-secret-at-least-32")
            self.assertEqual(session_secret(example, directory), example)

    def test_populated_orders_and_journal_render_with_escaped_product_names(self):
        row = self.raw()
        row["products"][0]["name"] = '<script>alert("not executable")</script>'
        self.process(row)
        self.login()
        for tab in ["overview", "orders", "journal"]:
            response = self.client.get("/admin/marketplaces?tab=" + tab)
            self.assertEqual(response.status_code, 200)
        rendered = self.client.get("/admin/marketplaces?tab=orders").text
        self.assertIn("&lt;script&gt;", rendered)
        self.assertNotIn('<script>alert("not executable")', rendered)

    def test_absolute_write_rejects_errors_and_distinguishes_real_noop_response(self):
        transport = Mock()
        response = Mock(status_code=200)
        response.json.return_value = {"processed_ids": [], "errors": {"1":"rejected"}}
        transport.request.return_value = response
        client = PromClient("FAKE_TOKEN_FOR_LOCAL_TESTS_123456", transport=transport)
        with self.assertRaises(PromError):
            client.stock(1, 0)
        response.json.return_value = {"processed_ids": [1], "errors": {}}
        client.stock(1, 0)
        payload = transport.request.call_args.kwargs["json"]
        self.assertEqual(payload, [{"id":1,"quantity_in_stock":0,"presence":"not_available"}])
        self.assertFalse(transport.request.call_args.kwargs["allow_redirects"])
        response.json.return_value = {"processed_ids": [], "errors": {}, "warnings": {}}
        self.assertFalse(client.stock(1, 0))
        response.json.return_value = {"processed_ids": [999], "errors": {}}
        with self.assertRaises(PromError):
            client.stock(1, 0)

    def test_unchanged_probe_checks_readback_without_claiming_a_real_change(self):
        with self.sessions() as db, patch.object(self.fake, "stock", return_value=False):
            self.assertEqual(mp.verify_stock_access(db, self.fake), 3)
            self.assertTrue(mp.setting(db, "prom_endpoint_verified"))
            self.assertFalse(mp.setting(db, "prom_write_verified"))
        with self.sessions() as db, patch.object(self.fake, "stock", return_value=False):
            original = self.fake.product
            reads = [original(self.remote['id']), {**original(self.remote['id']), 'quantity_in_stock':2}]
            with patch.object(self.fake, "product", side_effect=reads):
                with self.assertRaises(PromError):
                    mp.verify_stock_access(db, self.fake)

    def test_missing_prom_quantity_requires_explicit_site_reconciliation(self):
        self.fake.products[str(self.remote['id'])]['quantity_in_stock'] = None
        with self.sessions() as db:
            link = db.query(mp.MODELS.Link).one()
            link.remote_qty = None
            link.synced_qty = None
            link.stock_ready = False
            link.issue = 'Звірте початковий залишок'
            db.commit()
            self.assertEqual(mp.sync_stock(db, self.fake), 0)
            self.assertEqual(self.fake.writes, [])
            identifier = link.id
        with patch.object(mp, 'PromClient', return_value=self.fake), patch.object(mp, 'kick'):
            self.post('resolve_site', link_id=identifier)
        with self.sessions() as db:
            self.assertTrue(db.query(mp.MODELS.Link).one().stock_ready)
            self.assertEqual(mp.sync_stock(db, self.fake), 1)
            self.assertEqual(self.fake.product(self.remote['id'])['quantity_in_stock'], 3)
            self.assertEqual(db.get(site.Part, 1).qty, 3)

    def test_missing_prom_quantity_cannot_replace_site_stock_with_zero(self):
        self.fake.products[str(self.remote['id'])]['quantity_in_stock'] = None
        with self.sessions() as db:
            identifier = db.query(mp.MODELS.Link).one().id
        with patch.object(mp, 'PromClient', return_value=self.fake), patch.object(mp, 'kick') as kick:
            self.post('resolve_prom', link_id=identifier)
            kick.assert_not_called()
        with self.sessions() as db:
            self.assertEqual(db.get(site.Part, 1).qty, 3)

    def test_transport_never_leaks_credentials_or_follows_redirects(self):
        transport = Mock()
        transport.request.return_value = Mock(status_code=403)
        client = PromClient("FAKE_TOKEN_FOR_LOCAL_TESTS_123456", transport=transport)
        with self.assertRaises(PromError) as error:
            client.request("GET", "/orders/list")
        self.assertNotIn("FAKE_TOKEN", str(error.exception))
        with self.assertRaises(PromError):
            client.request("GET", "https://example.com")

    def test_pagination_reaches_more_than_one_hundred_without_duplicates(self):
        transport = Mock()
        first, second = Mock(status_code=200), Mock(status_code=200)
        first.json.return_value = {"orders":[{"id":i} for i in range(300,200,-1)]}
        second.json.return_value = {"orders":[{"id":200}]}
        transport.request.side_effect = [first, second]
        client = PromClient("FAKE_TOKEN_FOR_LOCAL_TESTS_123456", transport=transport)
        self.assertEqual(len(list(client.pages("orders", sort_dir="desc"))), 101)
        self.assertEqual(transport.request.call_args.kwargs["params"]["last_id"], 200)

    def test_complete_worker_persists_run_cursors_and_survives_restart(self):
        self.fake.orders = [self.raw()]
        with patch.object(mp, "PromClient", return_value=self.fake), patch.object(site, "engine", self.engine):
            self.assertTrue(mp.run_sync())
            self.assertTrue(mp.run_sync())
        self.assertEqual(self.part_qty(), 2)
        self.assertEqual(self.fake.writes, [(str(self.remote["id"]), 2)])
        with self.sessions() as db:
            self.assertTrue(mp.setting(db, "prom_orders_cursor"))
            self.assertEqual(db.query(mp.MODELS.Run).filter_by(status="success").count(), 2)

    def test_failed_worker_keeps_order_cursor_and_records_retry_time(self):
        self.fake.pages = Mock(side_effect=PromError("Ліміт запитів Prom"))
        with self.sessions.begin() as db:
            mp.put(db, "prom_orders_cursor", "2026-11-01T00:00:00")
        with patch.object(mp, "PromClient", return_value=self.fake), patch.object(site, "engine", self.engine):
            self.assertFalse(mp.run_sync())
        with self.sessions() as db:
            self.assertEqual(mp.setting(db, "prom_orders_cursor"), "2026-11-01T00:00:00")
            self.assertTrue(mp.setting(db, "prom_retry_after"))
            self.assertEqual(db.query(mp.MODELS.Run).one().status, "error")

    def test_permission_probe_preserves_quantity_and_reads_it_back(self):
        with self.sessions() as db:
            self.assertEqual(mp.verify_stock_access(db, self.fake), 3)
            self.assertTrue(mp.setting(db, "prom_write_verified"))
            self.assertFalse(mp.setting(db, "prom_zero_verified"))
        self.assertEqual(self.part_qty(), 3)
        self.assertEqual(self.fake.products[str(self.remote["id"])]["quantity_in_stock"], 3)


if __name__ == "__main__":
    unittest.main()
