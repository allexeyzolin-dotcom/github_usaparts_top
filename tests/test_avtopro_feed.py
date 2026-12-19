"""Exercise generated files and access controls against disposable inventory."""
import csv
import io
import unittest
from decimal import Decimal
from unittest.mock import patch
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from werkzeug.datastructures import FileStorage
import app.app as site


class AvtoproFeedTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite://')
        site.Base.metadata.create_all(self.engine)
        self.sessions = sessionmaker(bind=self.engine)
        self.db_patch = patch.object(site, 'SessionLocal', self.sessions)
        self.db_patch.start()
        self.client = site.app.test_client()
        with self.sessions.begin() as db:
            db.add_all([site.Warehouse(id=1, name='Склад & 1', markup_percent=30),
                        site.Warehouse(id=2, name='Інший склад'),
                        site.Part(id=1, warehouse_id=1, brand='VAG', part_number='00123',
                                  name='Трубка; "нова"', description='PRIVATE STOCK NOTE', qty=2,
                                  in_stock=True, price_usd=Decimal('12.35'), avtopro_flag_1='0',
                                  photo_urls='["https://example.com/a.jpg", "https://example.com/b.jpg"]'),
                        site.Part(id=2, warehouse_id=1, brand='VAG', part_number='00123',
                                  name='Трубка', qty=3, in_stock=True, price_usd=Decimal('12.35'),
                                  avtopro_flag_1='0'),
                        site.Part(id=3, warehouse_id=1, brand='BMW', part_number='USED', qty=1,
                                  in_stock=True, price_usd=Decimal('50.90'), avtopro_flag_1='1'),
                        site.Part(id=4, warehouse_id=1, brand='BMW', part_number='SOLD', qty=0,
                                  in_stock=False, price_usd=1),
                        site.Part(id=5, warehouse_id=1, brand='BMW', part_number='DELETED', qty=4,
                                  in_stock=True, is_deleted=True, price_usd=1),
                        site.Part(id=6, warehouse_id=2, brand='BMW', part_number='OTHER', qty=8,
                                  in_stock=True, price_usd=10),
                        site.Part(id=7, warehouse_id=1, brand='BMW', part_number='UNAVAILABLE', qty=4,
                                  in_stock=False, price_usd=1)])

    def tearDown(self):
        self.db_patch.stop()
        self.engine.dispose()

    def login(self):
        with self.client.session_transaction() as state:
            state['admin_auth'] = True

    def token(self, warehouse=1):
        with self.sessions() as db:
            record = db.query(site.ApiSetting).filter_by(setting_key=site.avtopro_feed_setting(warehouse)).one_or_none()
            return record.setting_value if record else ''

    def change(self, action='enable', warehouse=1, **values):
        self.login()
        self.assertEqual(self.client.get('/admin/avtopro-feeds').status_code, 200)
        with self.client.session_transaction() as state:
            csrf = state['avtopro_feed_form_token']
        return self.client.post('/admin/avtopro-feeds', data={'action': action, 'warehouse_id': warehouse, 'csrf_token': csrf, **values})

    def feed(self, warehouse=1, token=None):
        return self.client.get(f'/feeds/avtopro/{warehouse}/{token or self.token(warehouse)}/prices.csv')

    def test_anonymous_access_and_csrf_cannot_enable_feeds(self):
        self.assertEqual(self.client.get('/admin/avtopro-feeds').status_code, 302)
        self.assertEqual(self.client.post('/admin/avtopro-feeds', data={'warehouse_id': 1, 'action': 'enable'}).status_code, 302)
        self.login()
        self.assertEqual(self.client.post('/admin/avtopro-feeds', data={'warehouse_id': 1, 'action': 'enable'}).status_code, 403)
        self.assertEqual(self.token(), '')
        self.assertEqual(self.feed(token='wrong').status_code, 404)

    def test_pricelist_preserves_cents_codes_state_and_csv_escaping(self):
        self.change()
        response = self.feed()
        self.assertEqual(response.status_code, 200)
        rows = list(csv.reader(io.StringIO(response.data.decode('utf-8-sig')), delimiter=';'))
        self.assertEqual(len(rows), 2)
        new = next(row for row in rows if row[1] == '00123')
        self.assertEqual(new[:6], ['VAG', '00123', '12.35', '5', '', ''])
        self.assertEqual(new[6], 'Трубка; "нова"')
        self.assertEqual(new[7], 'https://example.com/a.jpg;https://example.com/b.jpg')
        self.assertEqual(next(row for row in rows if row[1] == 'USED')[4], '1')
        for private in ['PRIVATE STOCK NOTE', 'OTHER', 'DELETED', 'SOLD', 'UNAVAILABLE']:
            self.assertNotIn(private, response.data.decode('utf-8-sig'))
        self.assertEqual(response.headers['Cache-Control'], 'no-store')
        self.assertIn('noindex', response.headers['X-Robots-Tag'])
        self.assertIn('attachment', response.headers['Content-Disposition'])

    def test_warehouse_condition_edit_round_trips_in_avtopro_csv(self):
        self.login()
        response = self.client.post('/admin/part/3/update', data={'part_condition': 'NEW', 'storage_location': 'A-1'})
        self.assertEqual(response.status_code, 302)
        with self.sessions() as db:
            self.assertEqual(db.get(site.Part, 3).avtopro_flag_1, '0')
        response = self.client.get('/admin/export/1?format=avtopro')
        self.assertEqual(response.status_code, 200)
        rows = list(csv.DictReader(io.StringIO(response.data.decode('utf-8-sig')), delimiter=';'))
        self.assertIn('Б/В', rows[0])
        self.assertEqual({row['Код']: row['Б/В'] for row in rows}, {'00123': '', 'USED': ''})
        items = site.parse_avtopro_csv(FileStorage(stream=io.BytesIO(response.data), filename='warehouse.csv'))
        self.assertEqual({row['part_number']: row['avtopro_flag_1'] for row in items},
                         {'00123': '0', 'USED': '0'})
        self.assertEqual(self.client.post('/admin/part/3/update', data={'part_condition': 'USED', 'storage_location': 'A-1'}).status_code, 302)
        response = self.client.get('/admin/export/1?format=avtopro')
        rows = list(csv.DictReader(io.StringIO(response.data.decode('utf-8-sig')), delimiter=';'))
        self.assertEqual({row['Код']: row['Б/В'] for row in rows}, {'00123': '', 'USED': '+'})
        items = site.parse_avtopro_csv(FileStorage(stream=io.BytesIO(response.data), filename='warehouse.csv'))
        self.assertEqual({row['part_number']: row['avtopro_flag_1'] for row in items},
                         {'00123': '0', 'USED': '1'})

    def test_warehouse_token_is_scoped_and_can_be_revoked(self):
        self.change()
        token = self.token()
        self.assertGreaterEqual(len(token), 32)
        self.assertEqual(self.feed(2, token=token).status_code, 404)
        self.change()
        self.assertEqual(token, self.token())
        self.change('disable')
        self.assertEqual(self.feed(token=token).status_code, 404)
        self.change()
        self.assertNotEqual(token, self.token())

    def test_file_changes_with_inventory_and_never_mutates_it(self):
        self.change()
        first = self.feed()
        self.assertEqual(first.data, self.feed().data)
        with self.sessions.begin() as db:
            db.get(site.Part, 1).qty = 1
        second = self.feed()
        self.assertNotEqual(first.headers['ETag'], second.headers['ETag'])
        with self.sessions() as db:
            self.assertEqual(db.get(site.Part, 1).qty, 1)
            self.assertEqual(db.get(site.Part, 2).qty, 3)
        self.assertIn(b'12.35;4;', second.data)

    def test_invalid_price_and_conflicts_fail_entire_file(self):
        self.change()
        for price in [0, Decimal('15.40')]:
            with self.sessions.begin() as db:
                db.get(site.Part, 2).price_usd = price
            response = self.feed()
            self.assertEqual(response.status_code, 503)
            self.assertNotIn('text/csv', response.content_type)

    def test_empty_stock_fails_instead_of_publishing_empty_price_file(self):
        self.change()
        with self.sessions.begin() as db:
            for part in db.query(site.Part).filter_by(warehouse_id=1):
                part.qty = 0
        self.assertEqual(self.feed().status_code, 503)

    def test_admin_page_lists_scoped_urls_without_network_calls(self):
        self.change()
        response = self.client.get('/admin/avtopro-feeds')
        self.assertEqual(response.status_code, 200)
        self.assertIn('Склад &amp; 1', response.text)
        self.assertIn(self.token(), response.text)
        self.assertIn('Порожній прайс не видається', response.text)
        self.assertEqual(response.headers['Referrer-Policy'], 'no-referrer')

    def test_all_stock_merges_quantities_at_highest_price(self):
        with self.sessions.begin() as db:
            db.add(site.Part(id=8, warehouse_id=2, brand='vag', part_number='00123',
                             name='Інша назва', qty=7, in_stock=True, price_usd=Decimal('15.00'),
                             avtopro_flag_1='0'))
        self.change(warehouse=0)
        rows = list(csv.reader(io.StringIO(self.feed(0).data.decode('utf-8-sig')), delimiter=';'))
        self.assertEqual(len(rows), 3)
        merged = next(row for row in rows if row[1] == '00123')
        self.assertEqual(merged[2:4], ['15.00', '12'])
        self.assertEqual(next(row for row in rows if row[1] == 'OTHER')[3], '8')
        self.assertTrue(all('фото за запитом!' not in row[6].casefold() for row in rows))
        self.assertEqual(self.feed(1, token=self.token(0)).status_code, 404)
        self.change('preferences', warehouse=0, markup_percent='12.50', include_photos='1')
        marked_rows = list(csv.reader(io.StringIO(self.feed(0).data.decode('utf-8-sig')), delimiter=';'))
        self.assertEqual(next(row for row in marked_rows if row[1] == '00123')[2], '16.88')
        with self.sessions() as db:
            self.assertEqual(db.get(site.Part, 8).price_usd, Decimal('15.00'))
            self.assertEqual(db.get(site.Part, 8).qty, 7)

    def test_settings_persist_without_changing_token_or_other_feeds(self):
        self.change()
        self.change(warehouse=0)
        token = self.token()
        self.change('preferences', markup_percent='12,50', return_to='marketplaces')
        response = self.feed()
        rows = list(csv.reader(io.StringIO(response.data.decode('utf-8-sig')), delimiter=';'))
        self.assertEqual(next(row for row in rows if row[1] == '00123')[2], '13.89')
        self.assertTrue(all(row[7] == '' for row in rows))
        self.assertEqual(token, self.token())
        self.assertIn(b'12.35;5;', self.feed(0).data)
        self.change('preferences', markup_percent='0', include_photos='1')
        self.assertIn(b'https://example.com/a.jpg', self.feed().data)
        self.assertIn(b'12.35;5;', self.feed().data)
        page = self.client.get('/admin/marketplaces?tab=avtopro')
        self.assertEqual(page.status_code, 200)
        self.assertIn('Усі актуальні товари', page.text)
        self.assertIn('name="markup_percent"', page.text)
        self.assertIn('role="switch"', page.text)

    def test_start_price_is_warehouse_specific_and_compares_the_exported_price(self):
        with self.sessions.begin() as db:
            db.add(site.Part(warehouse_id=1, brand='VAG', part_number='BELOW',
                             name='Трубка', price_usd=Decimal('7.99'), qty=2, in_stock=True))
            db.add(site.Part(warehouse_id=1, brand='VAG', part_number='EQUAL',
                             name='Трубка', price_usd=Decimal('8.00'), qty=3, in_stock=True))
            db.add(site.Part(warehouse_id=1, brand='VAG', part_number='ABOVE',
                             name='Трубка', price_usd=Decimal('8.01'), qty=4, in_stock=True))
        self.change()
        self.change(warehouse=2)
        other = self.feed(2).data
        token = self.token()
        self.change('preferences', markup_percent='25', start_price_usd='10,00')

        def rows():
            response = self.feed()
            self.assertEqual(response.status_code, 200, response.text)
            return {row[1]: row[2:4] for row in csv.reader(io.StringIO(response.data.decode('utf-8-sig')), delimiter=';')}

        actual = rows()
        self.assertEqual(actual['BELOW'], ['9.99', '0'])
        self.assertEqual(actual['EQUAL'], ['10.00', '0'])
        self.assertEqual(actual['ABOVE'], ['10.01', '4'])
        self.assertEqual(other, self.feed(2).data)
        self.assertEqual(token, self.token())
        with self.sessions() as db:
            row = db.query(site.Part).filter_by(part_number='EQUAL').one()
            self.assertEqual((row.price_usd, row.qty, row.in_stock), (Decimal('8.00'), 3, True))
        self.change('preferences', markup_percent='25', start_price_usd='100')
        self.assertTrue(all(quantity == '0' for _, quantity in rows().values()))
        self.change('preferences', markup_percent='25', start_price_usd='0')
        self.assertEqual(rows()['EQUAL'], ['10.00', '3'])
        self.assertIn('Стартова ціна експорту', self.client.get('/admin/avtopro-feeds').text)
        self.assertIn('name="start_price_usd"', self.client.get('/admin/marketplaces?tab=avtopro').text)

    def test_invalid_start_price_leaves_saved_preferences_unchanged(self):
        self.change()
        self.change('preferences', markup_percent='0', start_price_usd='20')
        before = self.feed().data
        for invalid in ['-1', 'NaN', 'Infinity', '10.001']:
            self.change('preferences', markup_percent='30', start_price_usd=invalid)
            self.assertEqual(self.feed().data, before)

    def test_invalid_markup_and_csrf_leave_export_unchanged(self):
        self.change()
        before = self.feed().data
        for value in ['-1', 'NaN', 'Infinity', '1.001', '10001', '', 'bad']:
            self.change('preferences', markup_percent=value)
            self.assertEqual(self.feed().data, before)
        rejected = self.client.post('/admin/avtopro-feeds', data={
            'action': 'preferences', 'warehouse_id': 1, 'markup_percent': '30', 'csrf_token': 'невірний'})
        self.assertEqual(rejected.status_code, 403)
        self.assertEqual(self.feed().data, before)

    def test_removes_existing_description_suffix_in_both_avtopro_exports(self):
        name = 'Трубка — ФОТО ЗА ЗАПИТОМ!\nфото за запитом!'
        with self.sessions.begin() as db:
            db.get(site.Part, 1).name = name
        self.change()
        rows = list(csv.reader(io.StringIO(self.feed().data.decode('utf-8-sig')), delimiter=';'))
        self.assertEqual(next(row for row in rows if row[1] == '00123')[6], 'Трубка')
        download = self.client.get('/admin/export/1?format=avtopro')
        rows = list(csv.DictReader(io.StringIO(download.data.decode('utf-8-sig')), delimiter=';'))
        self.assertEqual(next(row for row in rows if row['Код'] == '00123')['Опис'], 'Трубка')
        with self.sessions() as db:
            self.assertEqual(db.get(site.Part, 1).name, name)


if __name__ == '__main__':
    unittest.main()
