import pytest

from scripts.verify_positioning_runtime import UNITS, checks


def fixture():
    services={unit: {"ActiveState":"active","MainPID":i+100,"ControlGroup":"/system.slice/"+unit}
              for i,unit in enumerate(UNITS)}
    services[UNITS[0]].update({"cpu.max":"15000 100000","memory.max":str(64*1024*1024),
                              "memory.current":str(20*1024*1024),"PrivateNetwork":"yes",
                              "RestrictAddressFamilies":"AF_UNIX","NoNewPrivileges":"yes",
                              "CPUAccounting":"yes","MemoryAccounting":"yes"})
    result={"strategy":"POSITIONING","scanner_only":True,"order_routing_enabled":False,
            "owns_broker_websocket":False,"time_freshness_gate":False,"input_status":"TRACKING",
            "symbols":[{"underlying":s,"status":"CALCULATED"} for s in ("NIFTY","BANKNIFTY")]}
    return services,result


def test_complete_snapshot():
    assert all(checks(*fixture()).values())


@pytest.mark.parametrize("key,value,check", [
    ("cpu.max","20000 100000","cpu_cap_at_most_15_percent"),
    ("memory.max",str(128*1024*1024),"memory_cap_at_most_64_mib"),
    ("ControlGroup","/system.slice/"+UNITS[1]+"/child","isolated_cgroups"),
    ("MainPID",101,"isolated_pids"),
    ("RestrictAddressFamilies","AF_UNIX AF_INET","network_isolated"),
    ("ActiveState","inactive","services_active"),
])
def test_bad_isolation(key,value,check):
    services,result=fixture()
    services[UNITS[0]][key]=value
    assert checks(services,result)[check] is False


def test_invalid_result():
    services,result=fixture()
    result["order_routing_enabled"]=True
    result["symbols"][0]["status"]="CALCULATION_ERROR"
    evidence=checks(services,result)
    assert evidence["scanner_only"] is False
    assert evidence["result_available"] is False
