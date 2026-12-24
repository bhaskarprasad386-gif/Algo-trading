def test_alert_contact_model_supports_multiple_channel_preferences(db_session):
    from app.models import AlertContact, User
    user = User(id=9101, email="contact-test@example.com", hashed_password="x")
    db_session.add(user)
    db_session.add_all([
        AlertContact(user_id=9101, label="Primary", mobile_number="919999999999", whatsapp_enabled=True, app_enabled=True),
        AlertContact(user_id=9101, label="Backup", mobile_number="918888888888", email_address="backup@example.com", sms_enabled=True, email_enabled=True, app_enabled=False),
    ])
    db_session.commit()
    rows = db_session.query(AlertContact).filter(AlertContact.user_id == 9101).order_by(AlertContact.id).all()
    assert len(rows) == 2
    assert rows[0].whatsapp_enabled is True
    assert rows[1].sms_enabled is True
    assert rows[1].email_enabled is True
    assert rows[1].email_address == "backup@example.com"
    assert rows[1].app_enabled is False



def test_alert_master_off_blocks_enabled_whatsapp_and_telegram_contacts(db_session, monkeypatch):
    from app.models import AlertContact, AlertRule, User
    from app.notifications.common import AlertEvent, AlertService
    from app.notifications.whatsapp import WhatsAppConfig, WhatsAppNotifier
    user = User(id=9103, email="master-contact@example.com", hashed_password="x", alerts_enabled=False)
    db_session.add(user)
    db_session.add(AlertRule(user_id=9103, strategy_id="iv-skew-flip", metric="gap", operator=">=", threshold=1, min_gross_profit=0, enabled=True))
    db_session.add(AlertContact(user_id=9103, label="WA", mobile_number="919333333333", whatsapp_enabled=True, telegram_enabled=True, telegram_chat_id="123456", enabled=True))
    db_session.commit()
    service = AlertService(WhatsAppNotifier(WhatsAppConfig(enabled=True, access_token="token", phone_number_id="id")))
    wa, tg = [], []
    monkeypatch.setattr(service._notifier, "send_text", lambda recipient, msg: wa.append(recipient) or True)
    monkeypatch.setattr(service._telegram, "send_text", lambda recipient, msg: tg.append(recipient) or True)
    event = AlertEvent("iv-skew-flip", "master-contact-off", "ABC", 1000, "blocked", metadata={"gap": 2, "gross_profit": 500})
    assert service.dispatch(db_session, event) == 0
    assert wa == [] and tg == []


def test_disabled_contact_does_not_block_other_enabled_contact(db_session, monkeypatch):
    from app.models import AlertContact, AlertRule, User
    from app.notifications.common import AlertEvent, AlertService
    from app.notifications.whatsapp import WhatsAppConfig, WhatsAppNotifier
    user = User(id=9104, email="contact-isolation@example.com", hashed_password="x", alerts_enabled=True)
    db_session.add(user)
    db_session.add(AlertRule(user_id=9104, strategy_id="iv-skew-flip", metric="gap", operator=">=", threshold=1, min_gross_profit=0, enabled=True))
    db_session.add_all([
        AlertContact(user_id=9104, label="OFF", mobile_number="919444444444", whatsapp_enabled=True, enabled=False),
        AlertContact(user_id=9104, label="ON", mobile_number="919555555555", whatsapp_enabled=True, enabled=True),
    ])
    db_session.commit()
    service = AlertService(WhatsAppNotifier(WhatsAppConfig(enabled=True, access_token="token", phone_number_id="id")))
    sent = []
    monkeypatch.setattr(service._notifier, "send_text", lambda recipient, msg: sent.append(recipient) or True)
    assert service.dispatch(db_session, AlertEvent("iv-skew-flip", "contact-isolation", "ABC", 2000, "alert", metadata={"gap": 2, "gross_profit": 500})) == 1
    assert sent == ["919555555555"]


def test_whatsapp_and_telegram_are_independent_per_contact(db_session, monkeypatch):
    from app.models import AlertContact, AlertRule, User
    from app.notifications.common import AlertEvent, AlertService
    from app.notifications.whatsapp import WhatsAppConfig, WhatsAppNotifier
    user = User(id=9105, email="channel-isolation@example.com", hashed_password="x", alerts_enabled=True)
    db_session.add(user)
    db_session.add(AlertRule(user_id=9105, strategy_id="iv-skew-flip", metric="gap", operator=">=", threshold=1, min_gross_profit=0, enabled=True))
    db_session.add(AlertContact(user_id=9105, label="TelegramOnly", mobile_number="", whatsapp_enabled=False, telegram_enabled=True, telegram_chat_id="987654", enabled=True))
    db_session.commit()
    service = AlertService(WhatsAppNotifier(WhatsAppConfig(enabled=True, access_token="token", phone_number_id="id")))
    wa, tg = [], []
    monkeypatch.setattr(service._notifier, "send_text", lambda recipient, msg: wa.append(recipient) or True)
    monkeypatch.setattr(service._telegram, "send_text", lambda recipient, msg: tg.append(recipient) or True)
    assert service.dispatch(db_session, AlertEvent("iv-skew-flip", "telegram-only", "ABC", 3000, "telegram", metadata={"gap": 2, "gross_profit": 500})) == 1
    assert wa == [] and tg == ["987654"]

def test_alert_dispatch_uses_enabled_whatsapp_contacts(db_session, monkeypatch):
    from app.models import AlertContact, AlertRule, User
    from app.notifications.common import AlertEvent, AlertService
    from app.notifications.whatsapp import WhatsAppConfig, WhatsAppNotifier
    user = User(id=9102, email="dispatch-contact@example.com", hashed_password="x", alerts_enabled=True)
    db_session.add(user)
    db_session.add(AlertRule(user_id=9102, strategy_id="iv-skew-flip", metric="gross_profit", operator=">=", threshold=100, min_gross_profit=0, mobile_number="919000000000", whatsapp_enabled=False, enabled=True))
    db_session.add(AlertContact(user_id=9102, label="WA", mobile_number="919111111111", whatsapp_enabled=True, enabled=True))
    db_session.add(AlertContact(user_id=9102, label="Off", mobile_number="922222222222", whatsapp_enabled=True, enabled=False))
    db_session.commit()
    service = AlertService(WhatsAppNotifier(WhatsAppConfig(enabled=True, access_token="token", phone_number_id="id")))
    sent = []
    monkeypatch.setattr(service._notifier, "send_text", lambda mobile, msg: sent.append(mobile) or True)
    count = service.dispatch(db_session, AlertEvent("iv-skew-flip", "contact-event", "ABC", 1000000000, "alert", metadata={"gross_profit": 500}))
    assert count == 1
    assert sent == ["919111111111"]


def test_alert_channel_preferences_are_user_scoped(db_session, monkeypatch):
    from app.models import User
    from app import alert_routes

    user = User(id=9110, email="channels@example.com", hashed_password="x", alert_email="channels@example.com")
    db_session.add(user)
    db_session.commit()
    monkeypatch.setattr(alert_routes, "current_user_id", lambda db: 9110)

    response = alert_routes.set_alert_channel(
        alert_routes.AlertChannelRequest(channel="whatsapp", enabled=False),
        db_session,
    )
    assert response["enabled"] is False
    assert user.whatsapp_alerts_enabled is False

def test_user_notification_channel_preferences_gate_dispatch(db_session, monkeypatch):
    from app.models import AlertContact, AlertRule, User
    from app.notifications.common import AlertEvent, AlertService
    from app.notifications.whatsapp import WhatsAppConfig, WhatsAppNotifier

    user = User(
        id=9111,
        email="channel-gate@example.com",
        hashed_password="x",
        alerts_enabled=True,
        whatsapp_alerts_enabled=False,
        telegram_alerts_enabled=False,
    )
    db_session.add(user)
    db_session.add(AlertRule(
        user_id=9111,
        strategy_id="iv-skew-flip",
        metric="gap",
        operator=">=",
        threshold=1,
        min_gross_profit=0,
        enabled=True,
    ))
    db_session.add(AlertContact(
        user_id=9111,
        label="Both",
        mobile_number="919666666666",
        whatsapp_enabled=True,
        telegram_enabled=True,
        telegram_chat_id="123456",
        enabled=True,
    ))
    db_session.commit()

    service = AlertService(
        WhatsAppNotifier(WhatsAppConfig(enabled=True, access_token="token", phone_number_id="id"))
    )
    wa, tg = [], []
    monkeypatch.setattr(service._notifier, "send_text", lambda recipient, msg: wa.append(recipient) or True)
    monkeypatch.setattr(service._telegram, "send_text", lambda recipient, msg: tg.append(recipient) or True)

    count = service.dispatch(
        db_session,
        AlertEvent("iv-skew-flip", "user-channel-gate", "ABC", 4000, "blocked", metadata={"gap": 2, "gross_profit": 500}),
    )
    assert count == 0
    assert wa == [] and tg == []


def test_email_alert_dispatch_uses_enabled_email_contact(db_session, monkeypatch):
    from app.models import AlertContact, AlertRule, User
    from app.notifications.common import AlertEvent, AlertService
    from app.notifications.email import EmailConfig, EmailNotifier
    user = User(
        id=9112,
        email="email-channel@example.com",
        hashed_password="x",
        alerts_enabled=True,
        email_alerts_enabled=True,
    )
    db_session.add(user)
    db_session.add(AlertRule(
        user_id=9112,
        strategy_id="iv-skew-flip",
        metric="gross_profit",
        operator=">=",
        threshold=100,
        min_gross_profit=0,
        enabled=True,
    ))
    db_session.add(AlertContact(
        user_id=9112,
        label="Email",
        mobile_number="",
        email_address="alerts@example.com",
        email_enabled=True,
        enabled=True,
    ))
    db_session.commit()

    email_notifier = EmailNotifier(EmailConfig(
        host="smtp.example.com",
        port=587,
        from_address="bot@example.com",
        enabled=True,
        use_starttls=True,
    ))
    service = AlertService(email_notifier=email_notifier)
    sent = []
    monkeypatch.setattr(
        service._email,
        "send_text",
        lambda recipient, subject, msg: sent.append((recipient, subject, msg)) or True,
    )

    count = service.dispatch(
        db_session,
        AlertEvent(
            "iv-skew-flip",
            "email-contact",
            "ABC",
            5000,
            "email alert",
            metadata={"gross_profit": 500},
        ),
    )
    assert count == 1
    assert sent and sent[0][0] == "alerts@example.com"
    assert "iv-skew-flip" in sent[0][1]
    assert sent[0][2] == "email alert"


def test_email_alert_preference_blocks_email_dispatch(db_session, monkeypatch):
    from app.models import AlertContact, AlertRule, User
    from app.notifications.common import AlertEvent, AlertService
    from app.notifications.email import EmailConfig, EmailNotifier
    user = User(
        id=9113,
        email="email-off@example.com",
        hashed_password="x",
        alerts_enabled=True,
        email_alerts_enabled=False,
    )
    db_session.add(user)
    db_session.add(AlertRule(
        user_id=9113,
        strategy_id="iv-skew-flip",
        metric="gap",
        operator=">=",
        threshold=1,
        min_gross_profit=0,
        enabled=True,
    ))
    db_session.add(AlertContact(
        user_id=9113,
        label="Email",
        mobile_number="",
        email_address="alerts@example.com",
        email_enabled=True,
        enabled=True,
    ))
    db_session.commit()

    service = AlertService(email_notifier=EmailNotifier(EmailConfig(
        host="smtp.example.com",
        port=587,
        from_address="bot@example.com",
        enabled=True,
    )))
    sent = []
    monkeypatch.setattr(service._email, "send_text", lambda *args: sent.append(args) or True)

    count = service.dispatch(
        db_session,
        AlertEvent("iv-skew-flip", "email-off", "ABC", 6000, "blocked", metadata={"gap": 2}),
    )
    assert count == 0
    assert sent == []


def test_alert_routes_missing_user_returns_404_and_config_flags_rules_supported(db_session, monkeypatch):
    from fastapi import HTTPException
    from app import alert_routes
    from app.models import User

    monkeypatch.setattr(alert_routes, "current_user_id", lambda _db: 999999)
    for call in (
        lambda: alert_routes.get_config(db_session),
        lambda: alert_routes.get_alert_status(db_session),
        lambda: alert_routes.add_alert_contact(
            alert_routes.AlertContactRequest(label="Test", mobile_number="9876543210"),
            db_session,
        ),
        lambda: alert_routes.update_alert_contact(
            1,
            alert_routes.AlertContactRequest(label="Test", mobile_number="9876543210"),
            db_session,
        ),
    ):
        try:
            call()
        except HTTPException as exc:
            assert exc.status_code == 404
        else:
            raise AssertionError("expected 404 HTTPException when user does not exist")

    user = User(id=9114, email="config-check@example.com", hashed_password="x", alerts_enabled=True)
    db_session.add(user)
    db_session.commit()
    monkeypatch.setattr(alert_routes, "current_user_id", lambda _db: 9114)
    cfg = alert_routes.get_config(db_session)
    status = alert_routes.get_alert_status(db_session)
    assert cfg["rules_supported"] is bool(alert_routes.STRATEGIES)
    assert status["rules_supported"] is bool(alert_routes.STRATEGIES)


def test_notification_only_dispatch_delivers_telegram_when_enabled(monkeypatch):
    from types import SimpleNamespace
    from app.notifications.common import AlertEvent, AlertService

    user = SimpleNamespace(
        id=9115,
        alerts_enabled=True,
        telegram_alerts_enabled=True,
        telegram_chat_id="555666777",
        whatsapp_alerts_enabled=False,
        email_alerts_enabled=False,
    )
    service = AlertService()
    sent = []
    monkeypatch.setattr(service._telegram, "send_text", lambda chat_id, msg: sent.append((chat_id, msg)) or True)
    delivered = service.dispatch_user(
        user,
        AlertEvent("iv-skew-flip", "direct-tg", "NIFTY", 7000, "hello telegram"),
    )
    assert delivered is True
    assert sent == [("555666777", "hello telegram")]
