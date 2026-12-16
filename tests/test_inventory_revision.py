"""Counted inventory workflows against a disposable DB and upload directory."""
import csv
import io
import json
import tempfile
import unittest
from urllib.parse import quote
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from PIL import Image
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

import app.app as site


class InventoryRevisionTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        site.Base.metadata.create_all(self.engine)
        self.sessions = sessionmaker(bind=self.engine)
        self.temp = tempfile.TemporaryDirectory()
        self.patches = [patch.object(site, "SessionLocal", self.sessions),
                        patch.object(site, "UPLOAD_DIR", Path(self.temp.name)),
                        patch.object(site, "track_daily_guest_visit")]
        for current in self.patches:
            current.start()
        site.app.config["TESTING"] = True
        self.client = site.app.test_client()
        with self.sessions.begin() as db:
            db.add_all([
                site.Warehouse(id=1, name="Головний склад"),
                site.Part(id=1, warehouse_id=1, part_number="06G-127-028H", name="Паливний насос",
                          brand="VAG", qty=40, in_stock=True, barcode="12345678", price_usd=20,
                          description="Опис оригіналу", photo_urls='["/uploads/original.png"]',
                          showcase_photo_urls='["https://example.test/gallery.jpg"]'),
                site.Part(id=2, warehouse_id=1, part_number="DELETED-123", name="Видалений", is_deleted=True),
                site.PartTemplate(id=1, part_number="TEMPLATE-123", name="Картка без складу", brand="BMW",
                                  cross_numbers_json='["CROSS-111"]'),
                site.PartTemplate(id=2, part_number="06G-127-028H", name="Паливний насос", brand="VAG",
                                  barcode="12345678", price_usd=20, storage_location="A-12",
                                  description="Опис оригіналу", photo_urls='["/uploads/original.png"]',
                                  showcase_photo_urls='["https://example.test/gallery.jpg"]'),
            ])
        Image.new("RGB", (4, 4), "blue").save(Path(self.temp.name) / "original.png")

    def tearDown(self):
        for current in reversed(self.patches):
            current.stop()
        self.engine.dispose()
        self.temp.cleanup()

    def login(self):
        with self.client.session_transaction() as state:
            state["admin_auth"] = True
            state["revision_token"] = "revision-test-token"

    def save(self, payload=None, **changes):
        data = {"action": "create", "request_id": str(uuid4()), "part_number": "REV-001", "name": "Перевірена деталь",
                "qty": "2", "price_usd": "12.50", "photo_urls": [], "producer_type": "OEM", "location": "A-12"}
        data.update(payload or {})
        data.update(changes)
        return self.client.post("/admin/revision/save", json=data, headers={"X-Revision-Token": "revision-test-token"})

    def snapshot_main(self):
        with self.sessions() as db:
            published = db.query(site.RevisionPublication.part_id)
            setting = db.query(site.ApiSetting).filter_by(setting_key="revision_public_warehouse_id").first()
            managed_warehouse = int(setting.setting_value) if setting else None
            return {model.__tablename__: [tuple(getattr(row, column.name) for column in model.__table__.columns)
                    for row in db.query(model).filter(
                        ~model.id.in_(published) if model is site.Part else
                        model.id != managed_warehouse if model is site.Warehouse and managed_warehouse else True
                    ).order_by(model.id)] for model in (site.Part, site.PartTemplate, site.Warehouse)}

    def test_authentication_and_csrf_for_every_entry_point(self):
        for url in ("/admin/revision", "/admin/revision/search?q=123", "/admin/revision/export",
                    "/admin/revision/export/avtopro"):
            self.assertEqual(self.client.get(url).status_code, 302)
        self.assertEqual(self.save().status_code, 302)
        self.assertEqual(self.client.post("/admin/revision/photos").status_code, 302)
        self.login()
        self.assertEqual(self.client.post("/admin/revision/save", json={}).status_code, 403)
        self.assertEqual(self.client.post("/admin/revision/photos").status_code, 403)
        with self.sessions() as db:
            self.assertEqual(db.query(site.RevisionPart).count(), 0)

    def test_revision_summary_values_available_stock_at_selling_prices(self):
        self.login()
        self.assertEqual(self.save().status_code, 200)  # 2 units at $12.50, also published to the site.
        with self.sessions.begin() as db:
            db.get(site.Warehouse, 1).markup_percent = 10
            db.add(site.Warehouse(id=3, name="Другий склад"))
            db.add_all([
                site.Part(warehouse_id=3, part_number="06G-127-028H", qty=1, in_stock=True, price_usd=10),
                site.Part(warehouse_id=3, part_number="NOT-AVAILABLE", qty=4, in_stock=False, price_usd=100),
                site.Part(warehouse_id=3, part_number="REMOVED", qty=3, in_stock=True, is_deleted=True, price_usd=100),
                site.Part(warehouse_id=3, part_number="ZERO-STOCK", qty=0, in_stock=True, price_usd=100),
            ])
        response = self.client.get("/admin/revision")
        self.assertEqual(response.status_code, 200)
        self.assertIn("<dd>$25.00</dd>", response.text)
        # $880 from the main warehouse, $10 from the other warehouse and $25 from revision stock.
        self.assertIn("<dd>$915.00</dd>", response.text)
        self.assertIn("37\u202f972.50 ₴", response.text)

    def test_products_editor_decrements_revision_stock_and_keeps_the_card_at_zero(self):
        self.login()
        created = self.save(qty="2").json["card"]
        page = self.client.get("/admin/parts?warehouse_id=all&q=REV-001&edit=REV-001")
        self.assertEqual(page.status_code, 200)
        self.assertIn(f'data-revision-edit="revision-{created["id"]}"', page.text)
        self.assertIn(f'data-revision-subtract="revision-{created["id"]}"', page.text)
        fields = {"action": "decrement", "target_id": created["id"]}
        self.assertEqual(self.save(fields, qty="3").status_code, 400)
        with patch.object(site, "queue_part_inventory_change") as notice:
            result = self.save(fields, qty="2")
            self.assertEqual(result.status_code, 200, result.text)
            self.assertEqual(result.json["card"]["qty"], 0)
            self.assertEqual(notice.call_args.args[2], 2)
        with self.sessions() as db:
            publication = db.get(site.RevisionPublication, created["id"])
            published = db.get(site.Part, publication.part_id)
            self.assertEqual(published.qty, 0)
            self.assertFalse(published.in_stock)
            self.assertFalse(published.is_deleted)

    def test_quality_tab_lists_incomplete_cards_and_both_prices_that_block_feed(self):
        self.login()
        complete = {"brand": "VAG", "description": "Стан перевірено", "photo_urls": ["https://example.test/test.jpg"]}
        self.assertEqual(self.save(complete, part_number="COMPLETE-1").status_code, 200)
        self.assertEqual(self.save(part_number="MISSING-1", brand="", price_usd="0").status_code, 200)
        self.assertEqual(self.save(complete, part_number="PHOTO-1", photo_urls=[]).status_code, 200)
        self.assertEqual(self.save(complete, part_number="CONFLICT-1").status_code, 200)
        duplicate = self.save(complete, part_number="CONFLICT-1", price_usd="20.00",
                              duplicate_action="new_card").json["card"]

        all_issues = self.client.get("/admin/revision?tab=issues").text
        self.assertIn("Товари з помилками", all_issues)
        self.assertIn("Не вказано виробника товару.", all_issues)
        self.assertIn("Ціна має бути більшою за 0 USD.", all_issues)
        self.assertIn("Немає фото.", all_issues)
        self.assertIn("Не заповнено опис.", all_issues)
        self.assertIn("PHOTO-1", all_issues)
        self.assertNotIn("COMPLETE-1", all_issues)

        blockers = "/admin/revision?tab=issues&filter=avtopro"
        page = self.client.get(blockers).text
        self.assertNotIn("PHOTO-1", page)
        self.assertEqual(page.count('class="badge danger">Блокує прайс Автопро'), 3)
        self.assertIn("$12.50", page)
        self.assertIn("$20.00", page)
        self.assertEqual(self.save(complete, action="update", target_id=duplicate["id"], version=duplicate["version"],
                                   part_number="CONFLICT-1").status_code, 200)
        self.assertNotIn("CONFLICT-1", self.client.get(blockers).text)

    def test_new_barcodes_are_unique_searchable_and_stable_on_retry_and_edit(self):
        self.login()
        before = self.snapshot_main()
        operation = {"request_id": str(uuid4())}
        first = self.save(operation).json["card"]
        barcode = first["barcode"]
        self.assertRegex(barcode, r"^[89][0-9]{7}$")
        self.assertEqual(barcode[-1], site.ean8_check_digit(barcode[:7]))
        self.assertEqual(self.save(operation).json["card"]["barcode"], barcode)
        second = self.save(part_number="REV-002").json["card"]
        self.assertNotEqual(second["barcode"], barcode)
        matches = self.client.get("/admin/revision/search", query_string={"q": barcode}).json["revision"]
        self.assertEqual([row["id"] for row in matches], [first["id"]])
        changed = self.save(action="update", target_id=first["id"], version=first["version"], barcode="").json["card"]
        self.assertEqual(changed["barcode"], barcode)
        increased = self.save(action="increment", target_id=first["id"]).json["card"]
        self.assertEqual(increased["barcode"], barcode)
        self.assertEqual(before, self.snapshot_main())

    def test_generated_barcode_skips_existing_catalog_and_revision_codes(self):
        self.login()
        with self.sessions.begin() as db:
            db.get(site.Part, 1).barcode = site.barcode_from_numeric_id(8_000_001)
            db.get(site.PartTemplate, 1).barcode = site.barcode_from_numeric_id(8_000_002)
        first = self.save().json["card"]
        second = self.save(part_number="REV-002").json["card"]
        self.assertEqual(first["barcode"], site.barcode_from_numeric_id(8_000_003))
        self.assertEqual(second["barcode"], site.barcode_from_numeric_id(8_000_004))
        supplied = self.save(part_number="EXISTING", barcode="12345678").json["card"]
        self.assertEqual(supplied["barcode"], "12345678")

    def test_print_labels_requires_login_token_and_a_bounded_integer_quantity(self):
        url = "/admin/revision/1/labels"
        self.assertEqual(self.client.post(url, data={"label_qty": "1"}).status_code, 302)
        self.login()
        saved = self.save().json["card"]
        url = f"/admin/revision/{saved['id']}/labels"
        self.assertEqual(self.client.get(url).status_code, 405)
        self.assertEqual(self.client.post(url, data={"label_qty": "1"}).status_code, 403)
        for qty in ("", "0", "-1", "1.5", "abc", "1e2", "1001", "999999999999"):
            with self.subTest(qty=qty):
                result = self.client.post(url, data={"revision_token": "revision-test-token", "label_qty": qty})
                self.assertEqual(result.status_code, 400)
        missing = self.client.post("/admin/revision/999999/labels", data={"revision_token": "revision-test-token", "label_qty": "1"})
        self.assertEqual(missing.status_code, 404)

    def test_print_labels_renders_requested_copies_and_preserves_inventory(self):
        self.login()
        before = self.snapshot_main()
        saved = self.save(name="Деталь <script>bad</script>", qty="2").json["card"]
        url = f"/admin/revision/{saved['id']}/labels"
        response = self.client.post(url, data={"revision_token": "revision-test-token", "label_qty": "3"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.text.count('<section class="label">'), 3)
        self.assertEqual(response.text.count('<svg '), 3)
        self.assertEqual(response.text.count(saved["barcode"]), 6)
        self.assertNotIn("<script>bad</script>", response.text)
        self.assertIn("size: 58mm 30mm", response.text)
        self.assertIn("window.print()", response.text)
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        with self.sessions() as db:
            row = db.get(site.RevisionPart, saved["id"])
            self.assertEqual((row.qty, row.barcode, row.version), (2, saved["barcode"], saved["version"]))
            self.assertEqual(db.query(site.RevisionOperation).count(), 1)
        self.assertEqual(before, self.snapshot_main())
        page = self.client.get("/admin/revision").text
        self.assertIn('class="revision-print-form"', page)
        self.assertIn('target="_blank"', page)

    def test_legacy_empty_barcode_is_assigned_once_when_printing_zero_stock(self):
        self.login()
        saved = self.save().json["card"]
        with self.sessions.begin() as db:
            row = db.get(site.RevisionPart, saved["id"])
            row.barcode, row.qty = "", 0
        url = f"/admin/revision/{saved['id']}/labels"
        data = {"revision_token": "revision-test-token", "label_qty": "1"}
        first = self.client.post(url, data=data)
        self.assertEqual(first.status_code, 200)
        with self.sessions() as db:
            row = db.get(site.RevisionPart, saved["id"])
            barcode = row.barcode
            self.assertTrue(barcode)
            self.assertEqual(row.qty, 0)
        self.assertEqual(self.client.post(url, data=data).text, first.text)
        self.assertIn(barcode, first.text)

    def test_page_starts_empty_without_importing_or_changing_main_inventory(self):
        self.login()
        before = self.snapshot_main()
        response = self.client.get("/admin/revision")
        self.assertEqual(response.status_code, 200)
        self.assertIn("База ревізії поки порожня", response.text)
        self.assertIn('href="/admin/revision"', response.text)
        self.assertEqual(before, self.snapshot_main())

    def test_search_starts_at_three_and_reads_parts_templates_and_revision_only(self):
        self.login()
        before = self.snapshot_main()
        self.assertEqual(self.client.get("/admin/revision/search?q=06").json["catalog"], [])
        source = self.client.get("/admin/revision/search?q=06g127").json["catalog"][0]
        self.assertEqual(source["part_number"], "06G-127-028H")
        self.assertEqual(source["qty"], 0)
        self.assertEqual(source["source"], "template")
        self.assertEqual(source["warehouse_name"], "")
        self.assertEqual(source["location"], "A-12")
        self.assertEqual(len(source["photo_urls"]), 2)
        self.assertEqual(self.client.get("/admin/revision/search?q=DELETED").json["catalog"], [])
        template = self.client.get("/admin/revision/search?q=template").json["catalog"][0]
        self.assertEqual(template["cross_numbers"], "CROSS-111")
        self.assertEqual(self.client.get("/admin/revision/search?q=%25%25%25").json["catalog"], [])
        self.assertEqual(before, self.snapshot_main())

    def test_copy_moves_matching_stock_and_keeps_independent_media_and_actual_count(self):
        self.login()
        source = self.client.get("/admin/revision/search?q=06g").json["catalog"][0]
        saved = self.save(source, qty="3").json["card"]
        self.assertEqual(saved["qty"], 3)
        self.assertEqual(saved["name"], source["name"])
        self.assertEqual(saved["label"], "Перевірена наявність")
        with self.sessions() as db:
            moved = db.get(site.Part, 1)
            self.assertEqual(moved.qty, 3)
            self.assertEqual(moved.warehouse.name, "Ревізія")
            self.assertEqual(moved.revision_publication.revision_id, saved["id"])
            self.assertEqual(db.get(site.PartTemplate, 2).name, source["name"])
        local_photo = next(url for url in saved["photo_urls"] if url.startswith("/uploads/"))
        self.assertTrue(local_photo.startswith("/uploads/revision_"))
        with self.sessions.begin() as db:
            db.delete(db.get(site.Warehouse, 1))
            db.delete(db.get(site.PartTemplate, 1))
            db.delete(db.get(site.PartTemplate, 2))
        (Path(self.temp.name) / "original.png").unlink()
        with self.sessions() as db:
            independent = db.get(site.RevisionPart, saved["id"])
            self.assertEqual(independent.qty, 3)
            self.assertEqual(independent.warehouse_name, "")
            self.assertEqual(independent.name, "Паливний насос")
        self.assertTrue((Path(self.temp.name) / Path(local_photo).name).is_file())
        self.assertEqual(self.client.get("/admin/revision").status_code, 200)

    def test_duplicate_requires_choice_then_can_increment_or_create_another_card(self):
        self.login()
        before = self.snapshot_main()
        first = self.save(part_number="AB-123").json["card"]
        conflict = self.save(part_number="ab 123")
        self.assertEqual(conflict.status_code, 409)
        self.assertEqual(conflict.json["code"], "duplicate")
        self.assertEqual(conflict.json["duplicates"][0]["id"], first["id"])
        increment = self.save(action="increment", target_id=first["id"], part_number="AB123", qty="4", name="Не переписувати")
        self.assertEqual(increment.json["card"]["qty"], 6)
        self.assertEqual(increment.json["card"]["name"], first["name"])
        second = self.save(part_number="AB.123", duplicate_action="new_card", qty="1").json["card"]
        self.assertNotEqual(first["id"], second["id"])
        self.save(action="increment", target_id=second["id"], part_number="AB123", qty="2")
        with self.sessions() as db:
            self.assertEqual([row.qty for row in db.query(site.RevisionPart).order_by(site.RevisionPart.id)], [6, 3])
        self.assertEqual(len(self.client.get("/admin/revision/search?q=ab123").json["revision"]), 2)
        self.assertEqual(before, self.snapshot_main())

    def test_increment_retries_are_idempotent_and_cannot_target_another_article(self):
        self.login()
        first = self.save().json["card"]
        operation = {"action": "increment", "request_id": str(uuid4()), "target_id": first["id"]}
        self.assertEqual(self.save(operation).json["card"]["qty"], 4)
        repeated = self.save(operation)
        self.assertTrue(repeated.json["replayed"])
        self.assertEqual(repeated.json["card"]["qty"], 4)
        self.assertEqual(self.save(operation, qty="3").status_code, 409)
        self.assertEqual(self.save(action="increment", target_id=first["id"], part_number="OTHER").status_code, 400)
        self.assertEqual(self.save(action="increment", target_id=999).status_code, 404)

    def test_edits_handle_zero_stale_versions_and_changed_number_duplicates(self):
        self.login()
        original = self.save().json["card"]
        updated = self.save(original, action="update", target_id=original["id"], qty="0", name="Уточнена назва")
        self.assertEqual(updated.status_code, 200)
        self.assertEqual(updated.json["card"]["qty"], 0)
        self.assertEqual(self.save(original, action="update", target_id=original["id"]).status_code, 409)
        second = self.save(part_number="OTHER").json["card"]
        self.assertEqual(self.save(second, action="update", target_id=second["id"], part_number="REV001").json["code"], "duplicate")
        accepted = self.save(second, action="update", target_id=second["id"], part_number="REV001", duplicate_action="new_card")
        self.assertEqual(accepted.status_code, 200)

    def test_invalid_counts_prices_and_payloads_cannot_write(self):
        self.login()
        for changes in ({"qty": "-1"}, {"qty": "0"}, {"qty": "1.5"}, {"qty": True}, {"qty": "2147483648"},
                        {"price_usd": "NaN"}, {"price_usd": "Infinity"}, {"price_usd": "-1"}, {"price_usd": "1.001"},
                        {"name": ""}, {"part_number": "---"}, {"part_number": "A" * 256}, {"name": ["bad"]},
                        {"photo_urls": "bad"}, {"photo_urls": [None]}, {"youtube_url": "javascript:alert(1)"}, {"location": " "}):
            with self.subTest(changes=changes):
                self.assertEqual(self.save(**changes).status_code, 400)
        with self.sessions() as db:
            self.assertEqual(db.query(site.RevisionPart).count(), 0)

    def test_csv_roundtrip_and_page_escaping_with_no_main_catalog_rows(self):
        self.login()
        self.save(name='<script>alert("x")</script>', description='=HYPERLINK("bad")')
        page = self.client.get("/admin/revision")
        self.assertEqual(page.status_code, 200)
        self.assertNotIn('<script>alert("x")</script>', page.text)
        self.assertIn("&lt;script&gt;", page.text)
        exported = self.client.get("/admin/revision/export")
        rows = list(csv.DictReader(io.StringIO(exported.data.decode("utf-8-sig")), delimiter=";"))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["part_number"], "REV-001")
        self.assertEqual(rows[0]["qty"], "2")
        self.assertTrue(rows[0]["description"].startswith("'="))
        self.assertEqual(rows[0]["label"], "Перевірена наявність")

    def test_uploads_require_real_images_and_remain_independent(self):
        self.login()
        headers = {"X-Revision-Token": "revision-test-token"}
        invalid = self.client.post("/admin/revision/photos", data={"photos": (io.BytesIO(b"<script>bad</script>"), "photo.png")}, headers=headers)
        self.assertEqual(invalid.status_code, 400)
        output = io.BytesIO()
        Image.new("RGB", (8, 8), "red").save(output, format="PNG")
        response = self.client.post("/admin/revision/photos", data={"photos": (io.BytesIO(output.getvalue()), "new.png")}, headers=headers)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json["urls"][0].startswith("/uploads/revision_"))
        saved = self.save(photo_urls=response.json["urls"]).json["card"]
        self.assertEqual(saved["photo_urls"], response.json["urls"])
        with self.client.get(saved["photo_urls"][0]) as response:
            self.assertEqual(response.status_code, 200)

    def test_website_author_is_assigned_by_server_and_cannot_be_overridden(self):
        self.login()
        result = self.save(created_by="Підміна", updated_by="Підміна", created_via="mobile")
        self.assertEqual(result.status_code, 200)
        saved = result.json["card"]
        self.assertEqual(saved["created_by"], "Сайт")
        self.assertEqual(saved["updated_by"], "Сайт")
        self.assertEqual(saved["created_via"], "website")

    def test_mobile_user_survives_reload_and_website_keeps_original_creator(self):
        self.login()
        page = self.client.get("/admin/revision?client=android", headers={"X-Revision-User": quote("Іван Петренко")})
        self.assertEqual(page.status_code, 200)
        self.assertIn("revision-mobile-client", page.text)
        first = self.save().json["card"]
        self.assertEqual(first["created_by"], "Іван Петренко")
        self.assertEqual(first["created_via"], "mobile")
        self.assertEqual(self.client.get("/admin/revision?client=android").status_code, 200)
        second = self.save(part_number="SECOND").json["card"]
        self.assertEqual(second["created_by"], "Іван Петренко")
        self.client.get("/admin/revision")
        changed = self.save(action="increment", target_id=first["id"]).json["card"]
        self.assertEqual(changed["created_by"], "Іван Петренко")
        self.assertEqual(changed["updated_by"], "Сайт")
        with self.sessions() as db:
            history = db.query(site.RevisionOperation).filter_by(part_id=first["id"]).order_by(site.RevisionOperation.created_at).all()
            self.assertEqual([operation.actor for operation in history], ["Іван Петренко", "Сайт"])
            self.assertEqual([operation.qty_delta for operation in history], [2, 2])
            self.assertEqual([operation.qty_after for operation in history], [2, 4])
        exported = self.client.get("/admin/revision/export")
        rows = list(csv.DictReader(io.StringIO(exported.data.decode("utf-8-sig")), delimiter=";"))
        self.assertEqual(rows[0]["created_by"], "Іван Петренко")
        self.assertEqual(rows[0]["updated_by"], "Сайт")

    def test_mobile_revision_requires_a_named_user(self):
        self.login()
        self.assertEqual(self.client.get("/admin/revision?client=android").status_code, 400)
        self.assertEqual(self.client.get("/admin/revision?client=android", headers={"X-Revision-User": quote("A" * 101)}).status_code, 400)

    def test_another_mobile_user_updates_quantity_without_replacing_creator(self):
        self.login()
        self.client.get("/admin/revision?client=android", headers={"X-Revision-User": quote("Іван")})
        original = self.save().json["card"]
        self.client.get("/admin/revision?client=android", headers={"X-Revision-User": quote("Олена")})
        updated = self.save(action="increment", target_id=original["id"]).json["card"]
        self.assertEqual(updated["created_by"], "Іван")
        self.assertEqual(updated["updated_by"], "Олена")


if __name__ == "__main__":
    unittest.main()
