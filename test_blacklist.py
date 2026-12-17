"""Offline regression tests: no real Douyin network or workers."""
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch, Mock
import server as s


class BlacklistTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.patchers = [
            patch.multiple(s, STATE_DIR=str(root), ROOMS_FILE=str(root/'rooms.json'),
                           BLACKLIST_FILE=str(root/'blacklist.json'), FAVORITES_FILE=str(root/'favorites.json'),
                           SCAN_FILE=str(root/'scan.json'), rooms={}, _blacklist=[], _favorites=[],
                           _author_ids={}, _web_rids={}, MONITOR_ENABLED=True,
                           SCAN_CFG={'max_viewers':100, 'limit':3, 'keyword':'',
                                     'enabled':False, 'interval_min':5, 'max_total':10},
                           SCAN_STATE={'running':False,'last':'','last_time':0},
                           RISK_UNTIL={'ts':0,'level':0,'last':0}),
            patch.object(s, 'is_idle', return_value=False),
            patch.object(s, 'risk_active', return_value=False),
            patch.object(s, 'log'),
            patch.object(s, 'broadcast_state'),
            patch.object(s.threading, 'Thread'),
        ]
        for item in self.patchers:
            item.start()
            self.addCleanup(item.stop)

    def add(self, rid='100000000000000001', aid='200000000000000001', **kw):
        return s.add_room(rid, author_id=aid, name='主播A', **kw)

    def test_manual_blacklist_stops_and_persists(self):
        rid, state = self.add(auto=True, web_rid='1234567')
        self.assertEqual(state, 'ok')
        st = s.rooms[rid]
        self.assertEqual(s.rooms_snapshot()[0]['author_id'], '200000000000000001')
        entry, removed = s.blacklist_room(rid)
        self.assertEqual(removed, [rid])
        self.assertTrue(st['stop'].is_set())
        self.assertNotIn(rid, s.rooms)
        self.assertEqual(json.loads(Path(s.ROOMS_FILE).read_text())['rooms'], [])
        s._blacklist.clear()
        s.load_blacklist()
        self.assertTrue(s.is_blacklisted('100000000000000099', entry['author_id']))
        self.assertTrue(s.is_blacklisted('1234567'))
        self.assertFalse(s.is_blacklisted('100000000000000099', '200000000000000009'))
        self.assertEqual(self.add(rid='100000000000000099', auto=True)[1], 'blocked')
        self.assertTrue(s.unblock_room(entry['id']))
        s._blacklist.clear()
        s.load_blacklist()
        self.assertEqual(self.add(rid='100000000000000099', auto=True)[1], 'ok')

    def test_failed_save_does_not_remove(self):
        rid, _=self.add()
        with patch.object(s.os, 'replace', side_effect=OSError('disk full')):
            with self.assertRaises(OSError): s.blacklist_room(rid)
        self.assertIn(rid, s.rooms)
        self.assertFalse(s.rooms[rid]['stop'].is_set())
        self.assertFalse(s.blacklist_snapshot())

    def test_missing_author_fallback_and_no_nickname_matching(self):
        rid, _=self.add(aid='')
        entry, _=s.blacklist_room(rid)
        self.assertEqual(entry['author_id'],'')
        self.assertTrue(s.is_blacklisted(rid))
        self.assertFalse(s.is_blacklisted('100000000000000002'))
        self.assertEqual(self.add(rid='100000000000000002')[1], 'ok')

    def test_known_blacklist_applies_when_manual_room_identity_is_resolved(self):
        rid, _=self.add()
        entry, _=s.blacklist_room(rid)
        next_rid, state=self.add(rid='100000000000000002', aid='')
        self.assertEqual(state,'ok')
        st=s.rooms[next_rid]
        s.remember_author(next_rid, st, entry['author_id'])
        self.assertTrue(st['stop'].is_set())
        self.assertNotIn(next_rid,s.rooms)
        self.assertEqual(len(s.blacklist_snapshot()),1)

    def test_clear_and_restore_respect_blacklist(self):
        rid, _=self.add(auto=True)
        s.blacklist_room(rid)
        # Simulate an old rooms file after a crash: it must not restore a known blocked room.
        Path(s.ROOMS_FILE).write_text(json.dumps({'rooms':[
            {'input':rid,'auto':True,'room_id':rid,'author_id':'200000000000000001'},
            {'input':'100000000000000002','auto':True,'room_id':'100000000000000002',
             'author_id':'200000000000000001'},
            {'input':'100000000000000003','auto':False,'room_id':'100000000000000003'}]}))
        s.load_rooms()
        self.assertEqual(set(s.rooms),{'100000000000000003'})
        self.assertEqual(len(s.blacklist_snapshot()),1)
        s.rooms.clear()
        s.save_rooms()
        s.load_blacklist()
        self.assertEqual(len(s.blacklist_snapshot()),1)

    def test_scan_skips_blocked_author_before_lottery_requests(self):
        old, _=self.add(auto=True)
        s.blacklist_room(old)
        blocked='100000000000000009'
        good='100000000000000010'
        def feed(rid, aid):
            return {'data':{'id_str':rid,'owner':{'id_str':aid,'nickname':'同名主播'},
                            'user_count':5,'title':'直播'}}
        data={'data':[feed(blocked,'200000000000000001'),feed(good,'200000000000000002')]}
        http=Mock()
        http.get.return_value=(json.dumps(data),None)
        info={'win_at':time.time()+300,'delay':300,'title':'礼品','kind':'luckybox'}
        with patch.object(s,'Http',return_value=http), patch.object(s,'fetch_lottery_info',return_value=(info,'')) as fetch, patch.object(s,'fetch_ecom_lottery') as ecom, patch.object(s.time,'sleep'):
            s.scan_rooms()
            self.assertEqual([call.args[1] for call in fetch.call_args_list],[good])
            ecom.assert_not_called()
        self.assertIn(good,s.rooms)
        self.assertNotIn(blocked,s.rooms)
        self.assertEqual(len(s.blacklist_snapshot()),1)
        self.assertIn('黑名单跳过 1 个',s.SCAN_STATE['last'])

    def test_scan_race_no_readd_if_blocked_during_request(self):
        candidate='100000000000000009'
        aid='200000000000000001'
        data={'data':[{'data':{'id_str':candidate,'owner':{'id_str':aid},'user_count':5}}]}
        http=Mock()
        http.get.return_value=(json.dumps(data),None)
        def in_flight(*args):
            rid, _=self.add()
            s.blacklist_room(rid)
            return {'win_at':time.time()+300,'delay':300,'title':'礼品'},''
        with patch.object(s,'Http',return_value=http), patch.object(s,'fetch_lottery_info',side_effect=in_flight), patch.object(s,'fetch_ecom_lottery') as ecom, patch.object(s.time,'sleep'):
            s.scan_rooms()
            ecom.assert_not_called()
        self.assertNotIn(candidate,s.rooms)
        self.assertIn('黑名单跳过 1 个',s.SCAN_STATE['last'])

    def test_stale_worker_cannot_overwrite_readded_identity(self):
        rid,_=self.add()
        old=s.rooms.pop(rid)
        old['stop'].set()
        self.add(aid='200000000000000007')
        s.remember_author(rid,old,'200000000000000001')
        self.assertEqual(s.rooms[rid]['author_id'],'200000000000000007')


if __name__=='__main__':
    unittest.main()
