"""Offline regression tests for capacity and favorites."""
import json
import time
from pathlib import Path
from unittest.mock import patch, Mock
import unittest
import server as s
import test_blacklist as fixture


class CombinedTests(unittest.TestCase):
    setUp = fixture.BlacklistTests.setUp
    add = fixture.BlacklistTests.add

    def test_default_cap_all_groups_and_refill(self):
        for i in range(10):
            rid=str(100000000000000100+i)
            _, state=self.add(rid=rid,aid=str(200000000000000100+i),auto=bool(i%2))
            self.assertEqual(state,'ok')
        self.assertEqual(s.monitor_limit(),10)
        self.assertEqual(len(s.rooms),10)
        with patch.object(s,'resolve_input') as resolve:
            self.assertEqual(s.add_room('https://v.douyin.com/example/')[1],'full')
            resolve.assert_not_called()
        with patch.object(s,'Http') as http:
            s.scan_rooms()
            http.assert_not_called()
        self.assertIn('未请求推荐流',s.SCAN_STATE['last'])
        k=next(iter(s.rooms));s.rooms.pop(k)['stop'].set()
        self.assertEqual(self.add(rid='100000000000000999',aid='200000000000000999')[1],'ok')
        self.assertEqual(len(s.rooms),10)

    def test_capacity_race_between_resolve_and_insert(self):
        s.SCAN_CFG['max_total']=1
        original=s.resolve_input
        def resolve(raw):
            with patch.object(s,'resolve_input',side_effect=original):
                self.add(rid='100000000000000002',aid='200000000000000002')
            return original(raw)
        with patch.object(s,'resolve_input',side_effect=resolve):
            self.assertEqual(self.add()[1],'full')
        self.assertEqual(len(s.rooms),1)

    def test_scan_stops_when_slot_filled_during_request(self):
        s.SCAN_CFG['max_total']=1
        candidate='100000000000000009'
        data={'data':[{'data':{'id_str':candidate,'owner':{'id_str':'200000000000000009'},'user_count':5}}]}
        http=Mock()
        http.get.return_value=(json.dumps(data),None)
        def in_flight(*args):
            self.add()
            return None,''
        with patch.object(s,'Http',return_value=http), patch.object(s,'fetch_lottery_info',side_effect=in_flight), patch.object(s,'fetch_ecom_lottery') as ecom:
            s.scan_rooms()
            ecom.assert_not_called()
        self.assertEqual(len(s.rooms),1)
        self.assertNotIn(candidate,s.rooms)

    def test_favorite_persistence_idempotence_and_remove(self):
        rid,_=self.add()
        result=s.set_favorite(rid,True)
        self.assertTrue(result['favorite'])
        self.assertTrue(s.rooms_snapshot()[0]['favorite'])
        s.set_favorite(rid,True)
        self.assertEqual(len(s.favorites_snapshot()),1)
        s._favorites.clear()
        s.load_favorites()
        self.assertTrue(s.is_favorite('100000000000000099',result['entry']['author_id']))
        self.assertTrue(s.remove_favorite(result['entry']['id']))
        s._favorites.clear()
        s.load_favorites()
        self.assertFalse(s.favorites_snapshot())

    def test_favorite_fallback_identity_enriched(self):
        rid,_=self.add(aid='')
        s.set_favorite(rid,True)
        self.assertEqual(s.favorites_snapshot()[0]['author_id'],'')
        s.remember_author(rid,s.rooms[rid],'200000000000000777')
        self.assertTrue(s.is_favorite('100000000000000099','200000000000000777'))
        self.assertEqual(json.loads(Path(s.FAVORITES_FILE).read_text())['entries'][0]['author_id'],'200000000000000777')

    def test_favorite_priority_but_blacklist_wins(self):
        s.SCAN_CFG['limit']=1
        favorite,_=self.add()
        s.set_favorite(favorite,True)
        s.rooms.pop(favorite)['stop'].set()
        blocked,_=self.add(rid='100000000000000003',aid='200000000000000003')
        s.set_favorite(blocked,True)
        s.blacklist_room(blocked)
        favorite_new='100000000000000011'
        ordinary='100000000000000012'
        blocked_new='100000000000000013'
        def feed(rid,aid,v):
            return {'data':{'id_str':rid,'owner':{'id_str':aid,'nickname':'主播'},'user_count':v}}
        data={'data':[feed(ordinary,'200000000000000002',5),
                      feed(favorite_new,'200000000000000001',70),
                      feed(blocked_new,'200000000000000003',1),
                      feed('100000000000000099','200000000000000001',500)]}
        http=Mock();http.get.return_value=(json.dumps(data),None)
        info={'win_at':time.time()+300,'delay':300,'title':'礼品','kind':'luckybox'}
        with patch.object(s,'Http',return_value=http),patch.object(s,'fetch_lottery_info',return_value=(info,'')) as fetch,patch.object(s.time,'sleep'):
            s.scan_rooms()
            self.assertEqual([c.args[1] for c in fetch.call_args_list],[favorite_new])
            self.assertEqual(http.get.call_count,4)
        self.assertIn(favorite_new,s.rooms)
        self.assertNotIn(blocked_new,s.rooms)
        self.assertTrue(next(e for e in s.favorites_snapshot() if e['room_ids']==[blocked])['blocked'])

    def test_restore_respects_cap_manual_first(self):
        items=[{'input':str(100000000000000100+i),'room_id':str(100000000000000100+i),
                'auto':i<10} for i in range(12)]
        Path(s.ROOMS_FILE).write_text(json.dumps({'rooms':items}))
        s.load_rooms()
        self.assertEqual(len(s.rooms),10)
        self.assertIn(str(100000000000000110),s.rooms)
        self.assertIn(str(100000000000000111),s.rooms)

    def test_config_default_migration_and_save(self):
        Path(s.SCAN_FILE).write_text(json.dumps({'limit':5,'enabled':True}))
        s.load_scan_cfg()
        self.assertEqual(s.monitor_limit(),10)
        self.assertEqual(s.SCAN_CFG['limit'],5)
        s.SCAN_CFG['max_total']=7
        s.save_scan_cfg()
        self.assertEqual(json.loads(Path(s.SCAN_FILE).read_text())['max_total'],7)

    def test_favorite_write_failure_is_atomic(self):
        rid,_=self.add()
        with patch.object(s.os,'replace',side_effect=OSError('disk')):
            with self.assertRaises(OSError):s.set_favorite(rid,True)
        self.assertFalse(s.favorites_snapshot())
        self.assertIn(rid,s.rooms)


if __name__=='__main__':
    unittest.main()
