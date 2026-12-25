"""Executed Java trace assertions and basic resource/failure checks; no external dependencies."""
import json
from pathlib import Path
import subprocess
import uuid

ROOT=Path(__file__).resolve().parents[2]
OUTPUT=ROOT/"verification-output/visualizer"/("resources-"+uuid.uuid4().hex[:8])
OUTPUT.mkdir(parents=True)
CP=str(ROOT/"verification-output/visualizer/server-classes")+":"+str(ROOT/"verification-output/visualizer/classes")


def execute(directory, args=None, properties=None, enabled=True):
    command=["java","-Dstomp.trace.enabled="+str(enabled).lower(),"-Dstomp.trace.dir="+str(directory)]
    command += ["-D"+key+"="+str(value) for key,value in (properties or {}).items()]
    command += ["-cp",CP,"bgu.spl.net.srv.TraceHarness"]+(args or [])
    result=subprocess.run(command,capture_output=True,text=True,timeout=15)
    assert result.returncode==0,(command,result.stdout,result.stderr)
    return result


def events(directory):
    paths=list(directory.glob("*.jsonl"));assert len(paths)==1
    result=[json.loads(line) for line in paths[0].read_text().splitlines()]
    assert [e["seq"] for e in result]==list(range(1,len(result)+1))
    assert len({e["runId"] for e in result})==1
    return result,paths[0]


checks=[]
normal=OUTPUT/"normal";execute(normal)
trace,_=events(normal)
reads=[e for e in trace if e["type"]=="socket.read_completed" and e["connectionId"]==41]
assert [e["details"]["bytes"] for e in reads]==[24,60,4,50]
assert len({e["readTaskId"] for e in reads})==4
assert len([e for e in trace if e["type"]=="stomp.frame_pending"])==2
checks.append("deterministic fragmented/coalesced/complete-plus-partial read boundaries")
queued=[e for e in trace if e["type"]=="delivery.queued"]
completed=[e for e in trace if e["type"]=="delivery.socket_write_completed"]
assert len(queued)==len(completed)==1 and queued[0]["deliveryId"]==completed[0]["deliveryId"]
progress=[e for e in trace if e["type"]=="delivery.write_progress"]
assert progress[0]["details"]["remainingBytes"]>0 and progress[-1]["details"]["remainingBytes"]==0
assert completed[0]["seq"]>progress[-1]["seq"]
checks.append("delivery metadata survives partial writes; completion follows final byte")
started=[e for e in trace if e["type"]=="task.started" and e["component"]=="ActorThreadPool" and e["details"]["kind"].startswith("test_")]
first=next(e for e in started if e["details"]["kind"]=="test_first")
second=next(e for e in started if e["details"]["kind"]=="test_second")
other=next(e for e in started if e["details"]["kind"]=="test_other")
finished=next(e for e in trace if e["type"]=="task.finished" and e["taskId"]==first["taskId"])
assert first["monotonicNs"]<=other["monotonicNs"]<=finished["monotonicNs"]<=second["monotonicNs"]
assert all(e["thread"].startswith("pool-") for e in started)
checks.append("actor FIFO, cross-connection overlap and actual worker identity")
overflow=OUTPUT/"overflow";execute(overflow,["overflow"],{"stomp.trace.capacity":1})
lost,_=events(overflow);assert lost[-1]["details"]["droppedTotal"]>0
assert any(e["type"]=="trace.dropped" for e in lost)
checks.append("bounded queue overflow is counted and application work completes")
limited=OUTPUT/"limited";execute(limited,["overflow"],{"stomp.trace.maxBytes":4096})
small,file=events(limited);assert file.stat().st_size<=4096
assert small[-1]["type"]=="trace.capture_stopped" and small[-1]["details"]["reason"]=="size_limit"
checks.append("size limit stops capture with a terminal record within its byte budget")
bad=OUTPUT/"not-a-directory";bad.write_text("preserve this unrelated fixture")
failure=execute(bad);assert "trace writer failed" in failure.stderr
assert bad.read_text()=="preserve this unrelated fixture"
checks.append("writer failure leaves transport/component behavior and existing data intact")
disabled=OUTPUT/"disabled";execute(disabled,enabled=False);assert not disabled.exists()
checks.append("disabled tracing creates no trace directory or files")
retention=OUTPUT/"retention"
for _ in range(6):execute(retention)
assert len(list(retention.glob("*.jsonl")))==5
(retention/"unrelated.jsonl").write_text("user data")
execute(retention);assert len(list(retention.glob("stomp-trace-*.jsonl")))==5
assert (retention/"unrelated.jsonl").read_text()=="user data"
checks.append("five-run retention preserves unrelated files")
(OUTPUT/"results.json").write_text(json.dumps({"checks":checks,"overflowDropped":lost[-1]["details"]["droppedTotal"]},indent=2))
for check in checks:print("PASS "+check,flush=True)
