#!/usr/bin/env python3
"""Run on Linux. All runtime data stays in verification-output."""
import importlib.util
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "verification-output" / "visualizer"
CLASSES = ROOT / "verification-output/visualizer/server-classes"


def wait(predicate, reason, timeout=10):
    end = time.monotonic()+timeout
    while time.monotonic()<end:
        if predicate(): return
        time.sleep(.025)
    raise AssertionError(reason)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return sock.getsockname()[1]


class Process:
    def __init__(self, command, cwd, log):
        self.command=command
        self.process=subprocess.Popen(command,cwd=cwd,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,bufsize=0)
        self.output=""
        self.log=log
        self.thread=threading.Thread(target=self.read,daemon=True);self.thread.start()

    def read(self):
        with self.log.open("wb") as out:
            while True:
                chunk=self.process.stdout.read(4096)
                if not chunk:return
                out.write(chunk);out.flush();self.output+=chunk.decode("utf-8","replace")

    def send(self,line):
        self.process.stdin.write((line+"\n").encode());self.process.stdin.flush()

    def expect(self,text,count=1):
        wait(lambda:self.output.count(text)>=count,"Missing %r in %s\n%s"%(text,self.command,self.output))

    def stop(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:self.process.wait(4)
            except subprocess.TimeoutExpired:self.process.kill();self.process.wait(2)
        self.thread.join(2)


class WireProxy:
    """Transparent capture only; it never changes application frames."""
    def __init__(self, server_port):
        self.server_port=server_port;self.records=[];self.connections=[]
        self.listener=socket.socket();self.listener.bind(("127.0.0.1",0));self.listener.listen()
        self.port=self.listener.getsockname()[1]
        self.thread=threading.Thread(target=self.accept,daemon=True);self.thread.start()

    def accept(self):
        while True:
            try:client,_=self.listener.accept()
            except OSError:return
            upstream=socket.create_connection(("127.0.0.1",self.server_port),timeout=3);upstream.settimeout(None)
            self.connections.extend([client,upstream]);connection=len(self.connections)//2
            for source,target,direction in [(client,upstream,"client"),(upstream,client,"server")]:
                threading.Thread(target=self.bridge,args=(source,target,direction,connection),daemon=True).start()

    def bridge(self, source,target,direction,connection):
        pending=b""
        try:
            while True:
                chunk=source.recv(65536)
                if not chunk:break
                pending+=chunk
                while b"\0" in pending:
                    frame,pending=pending.split(b"\0",1)
                    self.records.append((connection,direction,frame.decode("utf-8")))
                target.sendall(chunk)
        except OSError:pass
        finally:
            try:target.shutdown(socket.SHUT_WR)
            except OSError:pass

    def close(self):
        self.listener.close()
        for sock in self.connections:
            try:sock.close()
            except OSError:pass


def frame(value):
    header,body=value.replace("\r\n","\n").split("\n\n",1)
    lines=header.split("\n")
    return lines[0],dict(line.split(":",1) for line in lines[1:]),body


class RawClient:
    def __init__(self,port):
        self.sock=socket.create_connection(("127.0.0.1",port),timeout=3);self.sock.settimeout(3);self.pending=b""
    def send(self,value):self.sock.sendall(value.encode()+b"\0")
    def receive(self):
        while b"\0" not in self.pending:
            chunk=self.sock.recv(65536)
            if not chunk:raise AssertionError("EOF before complete frame")
            self.pending+=chunk
        value,self.pending=self.pending.split(b"\0",1)
        assert value,"extra empty frame"
        return frame(value.decode())
    def close(self):self.sock.close()


def login(raw,name,password="PublicFixturePass"):
    raw.send("CONNECT\nhost:stomp.cs.bgu.ac.il\naccept-version:1.2\nlogin:"+name+"\npasscode:"+password+"\n\n")
    assert raw.receive()[:2]==("CONNECTED",{"version":"1.2"})


def read_traces(directory):
    files=list(directory.glob("*.jsonl"))
    assert len(files)==1,(directory,files)
    return [json.loads(line) for line in files[0].read_text().splitlines()]


def golden_summary(game):
    data=json.loads((ROOT/"examples"/(game+".json")).read_text())
    general={};team_a={};team_b={}
    for event in data["events"]:
        for key,target in [("general game updates",general),("team a updates",team_a),("team b updates",team_b)]:
            target.update(event[key])
    def stats(values):return "".join(k+": "+str(v).lower()+"\n" for k,v in sorted(values.items()))
    result=data["team a"]+" vs "+data["team b"]+"\nGame stats:\nGeneral stats:\n"+stats(general)
    result+="\n"+data["team a"]+" stats:\n"+stats(team_a)+"\n"+data["team b"]+" stats:\n"+stats(team_b)+"\nGame event reports:\n"
    # The established event-body parser preserves its terminal blank description line.
    for event in data["events"]:result+=str(event["time"])+" - "+event["event name"]+":\n\n"+event["description"]+"\n\n\n"
    return result


def run(mode,tracing,trace_failure=False):
    directory=OUTPUT/(mode+("-on" if tracing else "-off")+"-"+uuid.uuid4().hex[:8]);directory.mkdir(parents=True)
    traces=directory/"traces";sql_port=free_port();stomp_port=free_port();processes=[];proxy=None
    database=directory/"users.db"
    if trace_failure:
        traces.write_text("existing fixture must survive")
    try:
        sql=Process(["python3","-u","-c","import sys;from pathlib import Path;sys.path.insert(0,'data');import sql_server as s;s.DB_PATH=Path(sys.argv[1]);s.start_server(port=int(sys.argv[2]))",str(database),str(sql_port)],ROOT,directory/"sql.log");processes.append(sql);sql.expect("Waiting for connections")
        command=["java","-Dstomp.sql.port="+str(sql_port),"-Dstomp.trace.enabled="+str(tracing).lower(),"-Dstomp.trace.dir="+str(traces),"-cp",str(CLASSES),"bgu.spl.net.impl.stomp.StompServer",str(stomp_port),mode]
        java_cwd=ROOT
        if os.environ.get("VISUALIZER_MAVEN"):
            command=["mvn","-q","-f",str(OUTPUT/"build-pom.xml"),"exec:java","-Dexec.mainClass=bgu.spl.net.impl.stomp.StompServer",
                     "-Dexec.args="+str(stomp_port)+" "+mode,"-Dstomp.sql.port="+str(sql_port),
                     "-Dstomp.trace.enabled="+str(tracing).lower(),"-Dstomp.trace.dir="+str(traces)]
            java_cwd=ROOT/"server"
        java=Process(command,java_cwd,directory/"java.log");processes.append(java);java.expect("Server started")
        proxy=WireProxy(stomp_port)
        clients=[]
        for user in ["alice","bob","charlie"]:
            client=Process([str(ROOT/"client/bin/StompWCIClient")],ROOT/"client",directory/(user+".log"));processes.append(client);clients.append(client)
            client.send("login 127.0.0.1:%s %s PublicDemoPass"%(proxy.port,user));client.expect("Login successful")
        alice,bob,charlie=clients
        for client,game in [(alice,"usa_mexico"),(bob,"usa_mexico"),(bob,"usa_canada"),(charlie,"usa_canada")]:
            client.send("join "+game);client.expect("Joined channel "+game)
        alice.send("report ../examples/usa_mexico.json");alice.expect("Received message from alice:",2);bob.expect("Received message from alice:",2)
        charlie.send("report ../examples/usa_canada.json");bob.expect("Received message from charlie:",2);charlie.expect("Received message from charlie:",2)
        assert "Received message from charlie:" not in alice.output
        assert "Received message from alice:" not in charlie.output
        summaries={}
        for client,user,game,reporter in [(alice,"alice","usa_mexico","alice"),(bob,"bob","usa_mexico","alice"),(bob,"bob","usa_canada","charlie"),(charlie,"charlie","usa_canada","charlie")]:
            path=directory/(user+"-"+game+".txt");summaries[user+"-"+game]=path
            client.send("summary %s %s %s"%(game,reporter,path));client.expect("Summary created successfully at "+str(path))
            assert path.read_text()==golden_summary(game),(path,path.read_text(),golden_summary(game))
        if os.environ.get("VISUALIZER_BROWSER"):
            (OUTPUT/"browser-ready.json").write_text(json.dumps({"directory":str(directory.relative_to(ROOT)),"traces":str(traces.relative_to(ROOT))}))
            wait(lambda:(directory/"browser-continue").exists(),"Browser did not release demo checkpoint",120)
        bob.send("exit usa_mexico");bob.expect("Exited channel usa_mexico")
        alice.send("report ../examples/usa_mexico.json");alice.expect("Received message from alice:",4)
        time.sleep(.1);assert bob.output.count("Received message from alice:")==2
        for client in clients:client.send("logout");client.expect("Logged out.")
        def completed_history():
            with sqlite3.connect(database) as db:return db.execute("SELECT count(*) FROM login_history WHERE logout_time IS NOT NULL").fetchone()[0]==3
        wait(completed_history,"SQL logout cleanup")
        # Persistence and required errors: saved password, receipt correlation, fatal state.
        wrong=RawClient(stomp_port);wrong.send("CONNECT\nhost:stomp.cs.bgu.ac.il\naccept-version:1.2\nlogin:alice\npasscode:WrongPassword\nreceipt:wrong\n\n")
        response=wrong.receive();assert response[0]=="ERROR" and response[1]["message"]=="Wrong password" and response[1]["receipt-id"]=="wrong";wrong.close()
        raw=RawClient(stomp_port);login(raw,"alice","PublicDemoPass")
        raw.send("SUBSCRIBE\nreceipt:sub\nid:17\ndestination:/usa_mexico\n\n");assert raw.receive()[:2]==("RECEIPT",{"receipt-id":"sub"})
        # Force a real incomplete-read processing task before supplying the rest.
        partial="SEND\ndestination:/usa_mexico\nreceipt:pub\n\nfirst\n\nmultiline"
        raw.sock.sendall(partial.encode());time.sleep(.15)
        raw.sock.sendall(b" body\0SEND\ndestination:/usa_mexico\n\nsecond\0SEND\ndestination:/usa_mexico\n\nthi")
        message=raw.receive();assert message[0]=="MESSAGE" and message[1]["subscription"]=="17" and message[2]=="first\n\nmultiline body"
        assert raw.receive()[:2]==("RECEIPT",{"receipt-id":"pub"})
        assert raw.receive()[2]=="second"
        time.sleep(.1);raw.sock.sendall(b"rd\0");assert raw.receive()[2]=="third"
        raw.send("UNSUBSCRIBE\nid:17\nreceipt:unsub\n\n");assert raw.receive()[1]["receipt-id"]=="unsub"
        raw.send("DISCONNECT\nreceipt:bye\n\n");assert raw.receive()[:2]==("RECEIPT",{"receipt-id":"bye"});assert raw.sock.recv(1)==b"";raw.close()
        # Unknown subscription IDs are fatal, with no success receipt.
        invalid=RawClient(stomp_port);login(invalid,"invalid");invalid.send("UNSUBSCRIBE\nid:unknown\nreceipt:bad-sub\n\n");error=invalid.receive();assert error[0]=="ERROR" and error[1]["receipt-id"]=="bad-sub";invalid.close()
        missing=RawClient(stomp_port);missing.send("CONNECT\naccept-version:1.2\nreceipt:missing\n\n");assert missing.receive()[1]["receipt-id"]=="missing";missing.close()
        unexpected=RawClient(stomp_port);login(unexpected,"eof_user");unexpected.close()
        def history_done():
            with sqlite3.connect(database) as db:return db.execute("SELECT count(*) FROM login_history WHERE logout_time IS NULL").fetchone()[0]==0
        wait(history_done,"EOF/error session cleanup")
        report=subprocess.run(["java","-Dstomp.sql.port="+str(sql_port),"-cp",str(CLASSES),"bgu.spl.net.impl.data.Database"],capture_output=True,text=True,timeout=10)
        assert report.returncode==0 and "User: alice" in report.stdout and "PublicDemoPass" not in report.stdout
        (directory/"sql-report.txt").write_text(report.stdout)
        with sqlite3.connect(database) as db:
            assert db.execute("SELECT count(*) FROM users WHERE username IN ('alice','bob','charlie')").fetchone()[0]==3
            assert db.execute("SELECT count(*) FROM login_history WHERE username='alice'").fetchone()[0]==2
            assert {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}=={"users","login_history"}
        for client in clients:
            client.process.stdin.close();client.process.wait(4)
        java.stop()
        records=list(proxy.records)
        assert all(value.strip() for _,_,value in records),"empty frame or duplicate NUL"
        messages=[(c,frame(v)) for c,d,v in records if d=="server" and v.startswith("MESSAGE\n")]
        assert len(messages)==10,len(messages)
        ids=[m[1][1]["message-id"] for m in messages];assert len(set(ids))==len(ids)
        assert all(not m[1][1]["subscription"].startswith(" ") for m in messages)
        sends=[frame(v) for _,d,v in records if d=="client" and v.startswith("SEND\n")];assert len(sends)==6
        assert all(m[1][2] in [s[2] for s in sends] for m in messages)
        assert all(frame(v)[1]["host"]=="stomp.cs.bgu.ac.il" for _,d,v in records if d=="client" and v.startswith("CONNECT\n"))
        (directory/"wire.json").write_text(json.dumps([{"connection":c,"direction":d,"frame":v.replace("PublicDemoPass","[PUBLIC DEMO PASSWORD]")} for c,d,v in records],indent=2))
        if tracing and not trace_failure:
            trace=read_traces(traces)
            assert [e["seq"] for e in trace]==list(range(1,len(trace)+1))
            assert trace[-1]["type"]=="trace.capture_stopped"
            encoded=json.dumps(trace);assert "PublicDemoPass" not in encoded and "WrongPassword" not in encoded and "multiline body" not in encoded and "passcode" not in encoded and "SELECT password" not in encoded
            auth={e["details"]["username"]:e["connectionId"] for e in trace if e["type"]=="auth.succeeded"}
            # First three connection IDs are the real C++ clients, before raw-socket checks.
            routes=[e for e in trace if e["type"]=="message.routed" and e["connectionId"]<=3]
            expected=[{1,2},{1,2},{2,3},{2,3},{1},{1}]
            assert [{r["connectionId"] for r in e["details"]["recipients"]} for e in routes]==expected
            for route in routes:
                deliveries=[e for e in trace if e["type"]=="delivery.queued" and e.get("commandId")==route["commandId"]]
                assert {e["connectionId"] for e in deliveries}=={r["connectionId"] for r in route["details"]["recipients"]}
                for delivery in deliveries:
                    completed=[e for e in trace if e["type"]=="delivery.socket_write_completed" and e.get("deliveryId")==delivery["deliveryId"]]
                    assert len(completed)==1
            assert any(e["type"]=="stomp.frame_pending" for e in trace)
            commands=[e for e in trace if e["type"]=="stomp.command_decoded"]
            read_tasks=[e for e in trace if e["type"]=="task.started" and e["details"].get("kind") in ("read","tpc_read")]
            assert any(not any(c.get("taskId")==t["taskId"] for c in commands) for t in read_tasks),"missing zero-command read task"
            for completed in [e for e in trace if e["type"]=="delivery.socket_write_completed"]:
                admission=next(e for e in trace if e["type"]=="delivery.queued" and e.get("deliveryId")==completed["deliveryId"])
                if mode=="tpc":assert admission["thread"]==completed["thread"]
                else:assert completed["thread"]==next(e["thread"] for e in trace if e["type"]=="socket.read_ready") and admission["thread"].startswith("pool-")
            for task in [e for e in trace if e["type"]=="task.started"]:
                if mode=="reactor":assert task["thread"].startswith("pool-")
            if mode=="tpc":assert not any(e["type"] in ("socket.read_ready","task.queued") for e in trace)
            else:assert any(e["type"]=="socket.read_ready" for e in trace)
            (directory/"trace-checks.json").write_text(json.dumps({"events":len(trace),"routes":len(routes),"routingRecipients":[sorted(x) for x in expected],"traceFile":str(next(traces.glob('*.jsonl')))},indent=2))
        elif trace_failure:
            assert traces.read_text()=="existing fixture must survive"
            assert "trace writer failed" in java.output
        else:assert not traces.exists(),"disabled tracing created files"
        print("PASS %s tracing=%s: 3 real clients, 6 SEND / 10 MESSAGE, 4 golden summaries, raw framing/errors, SQL history/report"%(mode,tracing),flush=True)
        return directory
    finally:
        for process in reversed(processes):process.stop()
        if proxy:proxy.close()


if __name__=="__main__":
    OUTPUT.mkdir(parents=True,exist_ok=True)
    if os.environ.get("VISUALIZER_BROWSER"):
        result=run("reactor",True)
        (OUTPUT/"browser-demo-result.json").write_text(json.dumps({"directory":str(result.relative_to(ROOT))}))
        sys.exit(0)
    if "--writer-failure" in sys.argv:
        run("reactor",True,trace_failure=True)
        sys.exit(0)
    if "--maven" in sys.argv:
        os.environ["VISUALIZER_MAVEN"]="1"
        run("reactor",True)
        run("tpc",True)
        sys.exit(0)
    results=[]
    for transport in ["reactor","tpc"]:
        for enabled in [False,True]:results.append(run(transport,enabled))
    for off,on in [(results[0],results[1]),(results[2],results[3])]:
        for path in off.glob("*.txt"):
            if path.name!="sql-report.txt":assert path.read_bytes()==(on/path.name).read_bytes()
    (OUTPUT/"system-results.json").write_text(json.dumps([str(p.relative_to(ROOT)) for p in results],indent=2))
    print("PASS tracing disabled/enabled summaries byte-identical in both modes",flush=True)
