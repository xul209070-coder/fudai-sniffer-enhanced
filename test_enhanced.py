import unittest, time
import server
class Tests(unittest.TestCase):
    def test_coupon(self):
        self.assertEqual(server.prize_metadata({'title':'低价购优惠券'}, {})['category'],'coupon')
    def test_unknown(self):
        self.assertEqual(server.prize_metadata({'title':'手机'}, {})['category'],'ecom_unknown')
    def test_price(self):
        self.assertEqual(server.prize_metadata({'coupon_price_text':'29元'}, {})['prices']['coupon_price_text'],'29元')
        self.assertEqual(server.prize_metadata({'coupon_price_text':29}, {})['prices'],{})
    def test_ecom(self):
        t=int(time.time())
        data=[{'title':'优惠券','lottery_info':{'open_time':t-100}}, {'title':'低价购','lottery_info':{'open_time':t+100}}]
        self.assertEqual(server._scan_ecom_lottery(data)['category'],'coupon')
    def test_risk(self):
        old=server.RISK_UNTIL.copy()
        try:
            with self.assertRaises(RuntimeError): server.inspect_response(429,{})
            self.assertTrue(server.risk_active())
        finally:
            server.RISK_UNTIL.clear();server.RISK_UNTIL.update(old)
if __name__=='__main__': unittest.main()
