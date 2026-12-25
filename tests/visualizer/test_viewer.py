import http.client
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from visualizer.trace_store import TraceStore
from visualizer.viewer import make_server

RUN = "stomp-trace-12345678-1234-1234-1234-123456789abc"


def event(seq, kind="test.observed", **extra):
    return dict(schemaVersion=1,runId=RUN,seq=seq,timestamp="2026-11-18T00:00:00Z",
                monotonicNs=seq*1000000,type=kind,mode="reactor",component="fixture",thread="fixture",**extra)


class ViewerTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.path=Path(self.temp.name)/(RUN+".jsonl")
        self.path.write_text(json.dumps(event(1,"trace.started",details={"producer":"stomp-visualizer-v1"}))+"\n")
        self.store=TraceStore(self.temp.name)

    def tearDown(self): self.temp.cleanup()

    def append(self, value):
        with self.path.open("a") as out:out.write(value)

    def test_incremental_and_partial(self):
        self.append(json.dumps(event(2))[:-2])
        self.assertEqual(len(self.store.load(RUN)),1)
        self.assertTrue(self.store.partial)
        self.append(json.dumps(event(2))[-2:]+"\n")
        self.assertEqual(len(self.store.load(RUN)),2)
        self.assertFalse(self.store.partial)
        self.assertEqual(len(self.store.load(RUN)),2)

    def test_malformed_and_schema(self):
        self.append("{bad\n"+json.dumps(dict(event(2),schemaVersion=99))+"\n"+json.dumps(event(3))+"\n")
        page=self.store.page(RUN)
        self.assertEqual([e["seq"] for e in page["events"]],[1,3])
        self.assertEqual(len(page["warnings"]),2)

    def test_pagination_filter_and_unicode(self):
        self.append(json.dumps(event(2,connectionId=5,channel="/日本",details={"text":"<script>alert(1)</script>"}))+"\n"+json.dumps(event(3))+"\n")
        self.assertEqual(self.store.page(RUN,0,1)["nextAfter"],1)
        self.assertEqual(self.store.page(RUN,1,1)["nextAfter"],2)
        self.assertEqual(self.store.page(RUN,0,20,{"channel":"/日本"})["events"][0]["connectionId"],5)
        self.append(json.dumps(event(4,"subscription.added",details={"channel":"/日本","subscriptionId":"17"}))+"\n")
        self.assertEqual(len(self.store.page(RUN,0,20,{"channel":"/日本"})["events"]),2)

    def test_lifecycle_unknown_and_end(self):
        self.assertEqual(self.store.metadata(RUN)["captureStatus"],"unknown")
        self.append(json.dumps(event(2,"trace.capture_stopped",details={"reason":"shutdown","droppedTotal":4}))+"\n")
        meta=self.store.metadata(RUN)
        self.assertEqual(meta["captureStatus"],"stopped")
        self.assertEqual(meta["droppedTotal"],4)

    def test_traversal_and_symlink(self):
        for value in ["../users",RUN+"/../users","", "stomp-trace-xxx"]:
            with self.assertRaises(ValueError):self.store.path(value)
        other="stomp-trace-22345678-1234-1234-1234-123456789abc"
        (Path(self.temp.name)/(other+".jsonl")).symlink_to(self.path)
        with self.assertRaises(ValueError):self.store.path(other)

    def test_truncation_reloads(self):
        self.append(json.dumps(event(2))+"\n")
        self.assertEqual(len(self.store.load(RUN)),2)
        self.path.write_text(json.dumps(event(1,"trace.started",details={"producer":"stomp-visualizer-v1"}))+"\n")
        self.assertEqual(len(self.store.load(RUN)),1)

    def test_unterminated_terminal_is_not_a_completed_record(self):
        self.append(json.dumps(event(2,"trace.capture_stopped",details={"reason":"test"})))
        self.assertEqual(self.store.metadata(RUN)["captureStatus"],"unknown")
        self.assertTrue(self.store.page(RUN)["partialFinalLine"])

    def test_bad_header_and_file_limit(self):
        self.path.write_text("[]\n")
        with self.assertRaises(ValueError):self.store.metadata(RUN)
        with self.path.open("wb") as out:out.truncate(50*1024*1024+1)
        with self.assertRaises(ValueError):self.store.path(RUN)

    def test_simultaneous_live_sse_consumers(self):
        server=make_server(self.temp.name,port=0)
        owner=threading.Thread(target=server.serve_forever,daemon=True);owner.start()
        ready=threading.Barrier(3)
        results=[]
        def browser():
            client=http.client.HTTPConnection("127.0.0.1",server.server_port,timeout=3)
            try:
                client.request("GET","/api/runs/"+RUN+"/stream?after=1")
                response=client.getresponse();ready.wait(2)
                results.append(response.read().decode())
            finally:client.close()
        browsers=[threading.Thread(target=browser) for _ in range(2)]
        try:
            for thread in browsers:thread.start()
            ready.wait(2)
            self.append(json.dumps(event(2))+"\n"+json.dumps(event(3,"trace.capture_stopped",details={"reason":"test"}))+"\n")
            for thread in browsers:thread.join(4)
            self.assertEqual(len(results),2)
            self.assertTrue(all("id: 2\n" in body and "event: end" in body for body in results))
        finally:
            server.shutdown();server.server_close();owner.join(2)

    def test_http_and_sse_resume(self):
        self.append(json.dumps(event(2))+"\n"+json.dumps(event(3,"trace.capture_stopped",details={"reason":"test"}))+"\n")
        server=make_server(self.temp.name,port=0)
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            client=http.client.HTTPConnection("127.0.0.1",server.server_port,timeout=3)
            client.request("GET","/api/runs");response=client.getresponse()
            self.assertEqual(json.loads(response.read())["runs"][0]["runId"],RUN)
            for endpoint in ["/", "/app.js", "/style.css", "/model.js"]:
                client.request("GET",endpoint);response=client.getresponse();self.assertEqual(response.status,200);response.read()
            client.request("GET","/api/runs/"+RUN+"/stream",headers={"Last-Event-ID":"1"})
            response=client.getresponse();body=response.read().decode()
            self.assertNotIn("id: 1\n",body);self.assertIn("id: 2\n",body);self.assertIn("event: end",body)
            client.close()
            # A second independent browser gets its own complete stream.
            client=http.client.HTTPConnection("127.0.0.1",server.server_port,timeout=3)
            client.request("GET","/api/runs/"+RUN+"/stream?after=0")
            self.assertIn("id: 1\n",client.getresponse().read().decode());client.close()
        finally:
            server.shutdown();server.server_close();thread.join(2)


if __name__=="__main__":unittest.main(verbosity=2)
