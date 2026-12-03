from pipeline.quality import delivery_status

def test_delivered_order_is_delivered():
    assert delivery_status("delivered", "2017-10-10") == "delivered"


def test_canceled_order_is_not_fulfilled():
    assert delivery_status("canceled", None) == "not_fulfilled"


def test_shipping_order_is_in_progress():
    assert delivery_status("shipped", None) == "in_progress"