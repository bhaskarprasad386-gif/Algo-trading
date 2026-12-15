import json
import pytest

from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
from app.scanner.early_impulse_publication_state import (
    export_lifecycle_state,restore_lifecycle_state,export_store_state,restore_store_state,
)
from tests.test_early_impulse_lifecycle import candidate,opposing,start
from tests.test_early_impulse_signal_store import _signal,_pair


def wire(value):
    return json.loads(json.dumps(value,allow_nan=False))


def run(h,action):
    name,args=action
    return getattr(h,name)(*args)


def actions():
    return [
        ("observe_spot",(100,)),("evaluate",(candidate(100),)),
        ("admit_warning",(candidate(100),)),("evaluate",(candidate(100),)),
        ("observe_spot",(101,)),("evaluate",(candidate(101),)),
        ("admitted_signal",(candidate(101),)),("observe_spot",(108,)),
        ("evaluate",(opposing(108),)),("observe_spot",(102,)),
        ("evaluate",(opposing(102),)),("evaluate",(opposing(102),)),
        ("observe_spot",(101,)),("evaluate",(opposing(101),)),
        ("observe_spot",(100,)),("evaluate",(opposing(100),)),
        ("observe_spot",(97,)),("evaluate",(candidate(97,"SELL"),)),
        ("observe_spot",(96,)),("evaluate",(candidate(96,"SELL"),)),
        ("admitted_signal",(candidate(96,"SELL"),)),("bind",("SPOT",)),
        ("observe_spot",(86,)),("observe_spot",(84,)),("observe_spot",(88,)),
        ("evaluate",(candidate(88,"BUY"),)),("observe_spot",(89,)),
        ("evaluate",(candidate(89,"BUY"),)),
    ]


@pytest.mark.parametrize("split",range(29))
def test_lifecycle_exact_continuation_at_every_boundary(split):
    rows=actions()
    h=ImpulseLifecycle()
    h.bind("SPOT")
    for action in rows[:split]:run(h,action)
    restored=restore_lifecycle_state(wire(export_lifecycle_state(h)),expected_identity="SPOT")
    assert wire(export_lifecycle_state(restored))==wire(export_lifecycle_state(h))
    for action in rows[split:]:
        assert run(restored,action)==run(h,action)
        assert wire(export_lifecycle_state(restored))==wire(export_lifecycle_state(h))


@pytest.mark.parametrize("fault",["identity","counter","geometry","ready","history","warning"])
def test_invalid_lifecycle_rejected(fault):
    h=start()
    saved=wire(export_lifecycle_state(h))
    bad=wire(saved)
    s=bad["state"]
    if fault=="identity":s["identity"]="OTHER"
    elif fault=="counter":s["admitted"]+=1
    elif fault=="geometry":s["active"]["risk"]=0
    elif fault=="ready":s["ready"]=True
    elif fault=="history":s["closed_history"]=[{}]
    else:s["warning_episode"]={"bounds":[100,99]}
    with pytest.raises(ValueError):
        restore_lifecycle_state(bad,expected_identity="SPOT")
    assert wire(export_lifecycle_state(h))==saved


def test_store_restores_evicted_and_expired_signal_cooldowns_without_publication():
    store=EarlyImpulseSignalStore(max_signals=1,cooldown_seconds=60,signal_ttl_seconds=10)
    old=_signal(feed_epoch=1,option_pair_selection=_pair("2026-12-15","old"),
                sync={"required_instruments":("spot","future"),"list":[1,2]})
    new=_signal(feed_epoch=1,option_pair_selection=_pair("2026-12-22","new"))
    assert store.publish(old,now=100)
    assert store.publish(new,now=101)
    assert store.snapshot(now=112)["signal_count"]==0
    saved=wire(export_store_state(store))
    restored=restore_store_state(saved,expected_epoch=1,max_signals=1,
                                 cooldown_seconds=60,signal_ttl_seconds=10)
    assert wire(export_store_state(restored))==saved
    for row,now in ((old,90),(old,112),(new,113),(old,160),(new,161)):
        assert restored.publish(row,now=now)==store.publish(row,now=now)
        assert restored.snapshot(now=now)==store.snapshot(now=now)
    assert restored.begin_epoch(2)==store.begin_epoch(2)
    assert not restored.publish(old,now=162)
    assert not store.publish(old,now=162)


def test_store_exact_payload_container_types_and_no_history_republish():
    store=EarlyImpulseSignalStore()
    row=_signal(feed_epoch=2,sync={"required_instruments":("spot","future"),"list":[1,2]})
    assert store.publish(row,now=10)
    saved=wire(export_store_state(store))
    restored=restore_store_state(saved,expected_epoch=2)
    assert restored.snapshot(now=10)==store.snapshot(now=10)
    assert type(restored.snapshot(now=10)["signals"][0]["sync"]["required_instruments"]) is tuple
    assert not restored.publish(row,now=11)


@pytest.mark.parametrize("fault",["epoch","duplicate","tag","capacity","timestamp","policy"])
def test_store_malformed_checkpoint_rejected(fault):
    store=EarlyImpulseSignalStore()
    assert store.publish(_signal(feed_epoch=1),now=1)
    saved=wire(export_store_state(store))
    bad=wire(saved)
    if fault=="epoch":bad["epoch"]=2
    elif fault=="duplicate":bad["cooldowns"]*=2
    elif fault=="tag":bad["items"][0][0]="object"
    elif fault=="capacity":bad["max_signals"]=301
    elif fault=="timestamp":bad["cooldowns"][0][1]=-1
    else:bad["cooldown_seconds"]=0
    with pytest.raises(ValueError):
        restore_store_state(bad,expected_epoch=1)
    assert wire(export_store_state(store))==saved
