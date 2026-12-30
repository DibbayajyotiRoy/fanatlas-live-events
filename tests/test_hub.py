"""One slow listener must not cost the others anything."""

from app.hub import Hub


def test_overflowing_subscriber_is_dropped_while_others_still_receive():
    hub = Hub()
    slow, healthy = hub.subscribe("m"), hub.subscribe("m")

    for seq in range(slow.maxsize + 1):  # one more than the slow queue can hold
        hub.publish("m", {"seq": seq})
        assert healthy.get_nowait() == {"seq": seq}

    assert slow.get_nowait() is None  # end-of-stream marker
    hub.publish("m", {"seq": -1})
    assert slow.empty()  # no longer subscribed
    assert healthy.get_nowait() == {"seq": -1}


def test_dropping_a_slow_listener_is_logged(caplog):
    hub = Hub()
    slow = hub.subscribe("m")
    for seq in range(slow.maxsize + 1):
        hub.publish("m", {"seq": seq})
    assert caplog.messages == ["dropped slow listener match='m'"]
